import json
import re
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import sha256
from os import chmod
from pathlib import Path
from time import time
from typing import Literal

from bridge.collab import Collaboration
from bridge.events import Incoming


@dataclass(frozen=True)
class Decision:
    kind: Literal["ignore", "queue", "run", "none", "choose"]
    root_ts: str | None = None
    allow_chatgpt_mention: bool = False
    choices: tuple[str, ...] = ()
    operation_id: str | None = None


class StateScopeError(ValueError):
    pass


def _operation_id(*identity: str | int) -> str:
    return sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()


class State:
    def __init__(self, path: Path, max_bot_turns: int, *, channel_id: str = ""):
        if type(max_bot_turns) is not int or max_bot_turns <= 0:
            raise ValueError("max_bot_turns must be a positive integer")
        self._path = path
        self._channel = channel_id
        self._max_bot_turns = max_bot_turns
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._restrict_database_files()
        with self._transaction(initialize=True) as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS claims (
                    claim_order INTEGER PRIMARY KEY,
                    event_key TEXT NOT NULL UNIQUE
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS threads (
                    root_ts TEXT NOT NULL PRIMARY KEY,
                    turns_spent INTEGER NOT NULL DEFAULT 0,
                    paused_at_claim INTEGER,
                    reset_generation INTEGER NOT NULL DEFAULT 0
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS scope (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    workspace_id TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    session_id TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS metadata (
                    key TEXT NOT NULL PRIMARY KEY,
                    value TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_sessions (
                    session INTEGER PRIMARY KEY AUTOINCREMENT,
                    root_ts TEXT NOT NULL,
                    state TEXT NOT NULL,
                    started_at REAL NOT NULL,
                    deadline REAL NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_requests (
                    session INTEGER NOT NULL,
                    correlation_id TEXT NOT NULL,
                    root_ts TEXT NOT NULL,
                    ask_ts TEXT NOT NULL,
                    deadline REAL NOT NULL,
                    state TEXT NOT NULL,
                    question TEXT NOT NULL,
                    answer_ts TEXT,
                    diagnostics TEXT NOT NULL DEFAULT '[]',
                    PRIMARY KEY (session, correlation_id)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_exchanges (
                    session INTEGER NOT NULL,
                    correlation_id TEXT NOT NULL,
                    ask_ts TEXT NOT NULL,
                    expiry REAL NOT NULL DEFAULT 1e18,
                    UNIQUE (session, correlation_id)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_dedup (
                    kind TEXT NOT NULL,
                    value TEXT NOT NULL,
                    PRIMARY KEY (kind, value)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_terminal (
                    session INTEGER NOT NULL,
                    correlation_id TEXT,
                    outcome TEXT NOT NULL,
                    at REAL NOT NULL,
                    UNIQUE (session, outcome)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_scope (
                    root_ts TEXT NOT NULL,
                    diagnostics TEXT NOT NULL,
                    excluded TEXT NOT NULL DEFAULT '[]',
                    PRIMARY KEY (root_ts)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_monitor (
                    event_key TEXT NOT NULL PRIMARY KEY,
                    payload TEXT
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_meta (
                    key TEXT NOT NULL PRIMARY KEY,
                    value TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_delivery (
                    key TEXT NOT NULL PRIMARY KEY,
                    channel TEXT NOT NULL,
                    thread_ts TEXT NOT NULL,
                    text TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_pending (
                    session INTEGER NOT NULL PRIMARY KEY,
                    correlation TEXT NOT NULL,
                    prompt TEXT NOT NULL,
                    reply_ts TEXT NOT NULL,
                    question TEXT NOT NULL DEFAULT '',
                    state TEXT NOT NULL DEFAULT 'queued'
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS collab_execution_sessions (
                    session INTEGER PRIMARY KEY REFERENCES collab_sessions(session),
                    opencode_session_id TEXT NOT NULL UNIQUE
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS autoresume (
                    root_ts TEXT NOT NULL PRIMARY KEY,
                    armed_at REAL NOT NULL,
                    armed_claim INTEGER
                )
            """)
            self._add_columns(db)

    _MIGRATIONS = (
        ("collab_requests", "diagnostics", "TEXT NOT NULL DEFAULT '[]'"),
        ("collab_exchanges", "expiry", "REAL NOT NULL DEFAULT 1e18"),
        ("collab_exchanges", "answer", "TEXT"),
        ("collab_sessions", "exchange_budget", "INTEGER"),
        ("collab_sessions", "exchange_seconds", "INTEGER"),
        ("collab_sessions", "init_ts", "TEXT"),
        ("collab_sessions", "execution_version", "INTEGER NOT NULL DEFAULT 0"),
        ("collab_sessions", "fixture", "INTEGER NOT NULL DEFAULT 0"),
        ("collab_pending", "state", "TEXT NOT NULL DEFAULT 'queued'"),
        ("collab_scope", "excluded", "TEXT NOT NULL DEFAULT '[]'"),
    )

    def _add_columns(self, db: sqlite3.Connection) -> None:
        added = set()
        for table, column, definition in self._MIGRATIONS:
            columns = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
            if column not in columns:
                db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
                added.add((table, column))
        if ("collab_pending", "state") in added:
            db.execute(
                "UPDATE collab_pending SET state = 'failed', "
                "question = CASE WHEN question = '' THEN 'migrated after restart' ELSE question END"
            )
        db.execute(
            "UPDATE collab_sessions SET init_ts = ("
            "SELECT MIN(r.ask_ts) FROM collab_requests r WHERE r.session = collab_sessions.session"
            ") WHERE init_ts IS NULL"
        )

    @contextmanager
    def _transaction(self, *, initialize: bool = False) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self._path, timeout=5.0, isolation_level=None)) as db:
            if initialize:
                db.execute("PRAGMA journal_mode = WAL").fetchone()
            db.execute("PRAGMA synchronous = FULL")
            self._restrict_database_files()
            with db:
                db.execute("BEGIN IMMEDIATE")
                yield db

    def _restrict_database_files(self) -> None:
        for suffix in ("", "-wal", "-shm"):
            candidate = self._path.with_name(self._path.name + suffix)
            if candidate.exists():
                chmod(candidate, 0o600)

    def bind(self, workspace_id: str, channel_id: str, session_id: str) -> None:
        expected = (workspace_id, channel_id, session_id)
        with self._transaction() as db:
            stored = db.execute("SELECT workspace_id, channel_id, session_id FROM scope").fetchone()
            if stored is None:
                db.execute("INSERT INTO scope VALUES (1, ?, ?, ?)", expected)
            elif stored != expected:
                raise StateScopeError("state belongs to a different workspace, channel, or session")

    def threaded_session(self, root_ts: str) -> bool:
        with self._transaction() as db:
            row = db.execute("SELECT 1 FROM metadata WHERE key = ?", (f"session_root:{root_ts}",)).fetchone()
            return row is not None

    def link_session(self, session_id: str, root_ts: str, message_id: str) -> None:
        if not root_ts or not session_id.startswith("ses_") or not message_id.startswith("msg_"):
            raise ValueError("invalid session link")
        with self._transaction() as db:
            root = db.execute("SELECT value FROM metadata WHERE key = ?", (f"slack_session:{session_id}",)).fetchone()
            owner = db.execute("SELECT value FROM metadata WHERE key = ?", (f"slack_link:{root_ts}",)).fetchone()
            if (root and root[0] != root_ts) or (owner and self._linked_owner(owner[0]) != session_id):
                raise ValueError("Slack thread binding cannot be changed")
            db.executemany(
                "INSERT OR IGNORE INTO metadata (key, value) VALUES (?, ?)",
                (
                    (f"slack_link:{root_ts}", json.dumps([session_id, message_id])),
                    (f"slack_session:{session_id}", root_ts),
                    (f"slack_forward:{session_id}:{message_id}", root_ts),
                ),
            )

    def session_thread(self, session_id: str) -> str | None:
        return self._relay_value(f"slack_session:{session_id}")

    def forwarded_thread(self, session_id: str, message_id: str) -> str | None:
        return self._relay_value(f"slack_forward:{session_id}:{message_id}")

    def codex_thread(self, session_id: str) -> str | None:
        return self.agent_thread("codex", session_id)

    def link_agent_session(self, provider: str, session_id: str, root_ts: str) -> None:
        if not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", provider) or not root_ts or not session_id:
            raise ValueError("invalid agent session link")
        with self._transaction() as db:
            root = db.execute(
                "SELECT value FROM metadata WHERE key = ?", (f"agent_slack_session:{provider}:{session_id}",)
            ).fetchone()
            owner = db.execute(
                "SELECT value FROM metadata WHERE key = ?", (f"agent_slack_link:{provider}:{root_ts}",)
            ).fetchone()
            if (root and root[0] != root_ts) or (owner and owner[0] != session_id):
                raise ValueError("agent Slack thread binding cannot be changed")
            db.executemany(
                "INSERT OR IGNORE INTO metadata (key, value) VALUES (?, ?)",
                (
                    (f"agent_slack_link:{provider}:{root_ts}", session_id),
                    (f"agent_slack_session:{provider}:{session_id}", root_ts),
                ),
            )

    def linked_agent_session(self, provider: str, root_ts: str) -> str | None:
        return self._relay_value(f"agent_slack_link:{provider}:{root_ts}")

    def agent_thread(self, provider: str, session_id: str) -> str | None:
        return self._relay_value(f"agent_slack_session:{provider}:{session_id}")

    def link_codex_session(self, session_id: str, root_ts: str) -> None:
        if not re.fullmatch(r"[0-9a-fA-F-]{36}", session_id):
            raise ValueError("invalid Codex session link")
        self.link_agent_session("codex", session_id, root_ts)

    def linked_codex_session(self, root_ts: str) -> str | None:
        return self.linked_agent_session("codex", root_ts)

    def _relay_value(self, key: str) -> str | None:
        with self._transaction() as db:
            row = db.execute("SELECT value FROM metadata WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def claim_relay(self, event_key: str) -> bool:
        with self._transaction() as db:
            return db.execute("INSERT OR IGNORE INTO claims (event_key) VALUES (?)", (event_key,)).rowcount == 1

    def claimed_relay(self, event_key: str) -> bool:
        with self._transaction() as db:
            return db.execute("SELECT 1 FROM claims WHERE event_key = ?", (event_key,)).fetchone() is not None

    def claim_agent_turn(self, provider: str, session_id: str, turn_id: str) -> bool:
        return self.claim_relay(f"agent-forward:{provider}:{session_id}:{turn_id}")

    def linked_session(self, root_ts: str) -> str | None:
        value = self._relay_value(f"slack_link:{root_ts}")
        return self._linked_owner(value) if value else None

    @staticmethod
    def _linked_owner(value: str) -> str | None:
        try:
            session_id, message_id = json.loads(value)
        except (TypeError, ValueError):
            return None
        if isinstance(session_id, str) and session_id.startswith("ses_") and isinstance(message_id, (str, type(None))):
            return session_id if message_id is None or message_id.startswith("msg_") else None
        return None

    def mark_threaded_session(self, root_ts: str) -> None:
        with self._transaction() as db:
            self._mark(db, root_ts)

    def _mark(self, db: sqlite3.Connection, root_ts: str) -> None:
        db.execute(
            "INSERT INTO metadata (key, value) VALUES (?, ?) ON CONFLICT (key) DO NOTHING",
            (f"session_root:{root_ts}", "1"),
        )

    def claim(self, event: Incoming, *, collab: bool = False) -> Decision:
        root = event.root_ts
        with self._transaction() as db:
            claim = db.execute(
                "INSERT INTO claims (event_key) VALUES (?) ON CONFLICT (event_key) DO NOTHING",
                (event.key,),
            )
            if claim.rowcount == 0:
                return Decision("ignore", root)

            operation_id = _operation_id("event", event.key)
            if event.actor == "owner":
                self._stop_autoresume(db, root)
                if event.intent == "wake":
                    self._reset(db, root)
                    return Decision("run", root, True, operation_id=operation_id)
                if event.intent == "continue":
                    return self._continue(db, root if event.in_thread else None, operation_id)
                if not event.in_thread:
                    return Decision("run", root, True, operation_id=operation_id)
            elif event.intent == "continue":
                return Decision("queue", root, operation_id=operation_id)
            elif event.intent == "wake" and not collab:
                spent, paused_at = db.execute(
                    "SELECT turns_spent, paused_at_claim FROM threads WHERE root_ts = ?", (root,)
                ).fetchone() or (0, None)
                if paused_at is None:
                    can_run = spent < self._max_bot_turns
                    spent += can_run
                    allow_mention = spent < self._max_bot_turns
                    db.execute(
                        """
                        INSERT INTO threads (root_ts, turns_spent, paused_at_claim) VALUES (?, ?, ?)
                        ON CONFLICT (root_ts) DO UPDATE SET
                            turns_spent = excluded.turns_spent, paused_at_claim = excluded.paused_at_claim
                        """,
                        (root, spent, None if allow_mention else claim.lastrowid),
                    )
                    if can_run:
                        decision = Decision("run", root, allow_mention, operation_id=operation_id)
                    else:
                        decision = Decision("queue", root, operation_id=operation_id)
                    if not allow_mention:
                        self._arm_autoresume(db, root)
                    return decision
            return Decision("queue", root, operation_id=operation_id)

    def _arm_autoresume(self, db: sqlite3.Connection, root_ts: str) -> None:
        db.execute(
            "INSERT INTO autoresume (root_ts, armed_at, armed_claim) "
            "SELECT ?, ?, paused_at_claim FROM threads WHERE root_ts = ?",
            (root_ts, time(), root_ts),
        )

    def _stop_autoresume(self, db: sqlite3.Connection, root_ts: str) -> None:
        db.execute("DELETE FROM autoresume WHERE root_ts = ?", (root_ts,))

    def continue_thread(self, root_ts: str | None, *, authorized: bool = True) -> Decision:
        if not authorized:
            return Decision("none", root_ts)
        with self._transaction() as db:
            return self._continue(db, root_ts)

    def _continue(self, db: sqlite3.Connection, root_ts: str | None, event_operation_id: str | None = None) -> Decision:
        if root_ts is None:
            choices = tuple(
                root
                for (root,) in db.execute(
                    "SELECT root_ts FROM threads WHERE paused_at_claim IS NOT NULL ORDER BY paused_at_claim DESC"
                )
            )
            if not choices:
                return Decision("none", operation_id=event_operation_id)
            if len(choices) > 1:
                return Decision("choose", choices=choices, operation_id=event_operation_id)
            root_ts = choices[0]

        paused = db.execute("SELECT 1 FROM threads WHERE root_ts = ? AND paused_at_claim IS NOT NULL", (root_ts,)).fetchone()
        if paused is None:
            return Decision("none", root_ts, operation_id=event_operation_id)
        generation = self._reset(db, root_ts)
        return Decision("run", root_ts, True, operation_id=_operation_id("continue", root_ts, generation))

    def autoresume_due(self, root_ts: str, *, delay: float) -> bool:
        with self._transaction() as db:
            row = db.execute("SELECT armed_at FROM autoresume WHERE root_ts = ?", (root_ts,)).fetchone()
            if row is None:
                return False
            if time() - row[0] < delay:
                return False
            if (
                db.execute("SELECT 1 FROM threads WHERE root_ts = ? AND paused_at_claim IS NOT NULL", (root_ts,)).fetchone()
                is None
            ):
                db.execute("DELETE FROM autoresume WHERE root_ts = ?", (root_ts,))
                return False
            return True

    def next_due_root(self, *, limit: int = 100) -> str | None:
        with self._transaction() as db:
            rows = db.execute(
                "SELECT a.root_ts FROM autoresume a JOIN threads t ON t.root_ts = a.root_ts "
                "WHERE t.paused_at_claim IS NOT NULL ORDER BY a.armed_at LIMIT ?",
                (limit,),
            ).fetchall()
            return None if not rows else rows[0][0]

    def collaboration(self, *, enabled: bool, fixture_only: bool = False) -> Collaboration:
        return Collaboration(self._path, enabled=enabled, fixture_only=fixture_only)

    def _reset(self, db: sqlite3.Connection, root_ts: str) -> int:
        db.execute("DELETE FROM autoresume WHERE root_ts = ?", (root_ts,))
        return db.execute(
            """
            INSERT INTO threads (root_ts, reset_generation) VALUES (?, 1)
            ON CONFLICT (root_ts) DO UPDATE SET
                turns_spent = 0, paused_at_claim = NULL, reset_generation = reset_generation + 1
            RETURNING reset_generation
            """,
            (root_ts,),
        ).fetchone()[0]

    def mark_pending(self, session: int, correlation: str, prompt: str, reply_ts: str, question: str = "") -> None:
        with self._transaction() as db:
            db.execute(
                "INSERT INTO collab_pending (session, correlation, prompt, reply_ts, question, state) "
                "VALUES (?, ?, ?, ?, ?, 'queued') "
                "ON CONFLICT (session) DO UPDATE SET correlation = excluded.correlation, prompt = excluded.prompt, "
                "reply_ts = excluded.reply_ts, question = excluded.question, state = 'queued'",
                (session, correlation, prompt, reply_ts, question),
            )

    def pending_sessions(self) -> list[tuple[int, dict]]:
        with self._transaction() as db:
            rows = db.execute(
                "SELECT session, correlation, prompt, reply_ts, question FROM collab_pending "
                "WHERE state = 'queued' AND session IN "
                "(SELECT session FROM collab_sessions "
                "WHERE execution_version = 1 AND NOT fixture AND state = 'open' AND deadline > ?) "
                "ORDER BY session",
                (time(),),
            ).fetchall()
        return [
            (
                row[0],
                {"correlation": row[1], "prompt": row[2], "reply_ts": row[3], "question": row[4]},
            )
            for row in rows
        ]

    def claim_pending(self, session: int) -> dict | None:
        with self._transaction() as db:
            row = db.execute(
                "UPDATE collab_pending SET state = 'running' WHERE session = ? AND state = 'queued' "
                "AND session IN (SELECT session FROM collab_sessions "
                "WHERE execution_version = 1 AND state = 'open' AND deadline > ?) "
                "RETURNING correlation, prompt, reply_ts, question",
                (session, time()),
            ).fetchone()
        if row is None:
            return None
        return {"correlation": row[0], "prompt": row[1], "reply_ts": row[2], "question": row[3]}

    def execution_session(self, session: int) -> str | None:
        with self._transaction() as db:
            row = db.execute(
                "SELECT opencode_session_id FROM collab_execution_sessions WHERE session = ?", (session,)
            ).fetchone()
        return None if row is None else row[0]

    def bind_execution_session(self, session: int, opencode_session_id: str) -> bool:
        with self._transaction() as db:
            reserved = db.execute("SELECT session_id FROM scope").fetchone()
            if not opencode_session_id or (reserved is not None and opencode_session_id == reserved[0]):
                raise StateScopeError("collaboration requires a dedicated OpenCode session")
            return (
                db.execute(
                    "INSERT INTO collab_execution_sessions (session, opencode_session_id) "
                    "SELECT session, ? FROM collab_sessions "
                    "WHERE session = ? AND execution_version = 1 AND state = 'open' AND deadline > ? "
                    "ON CONFLICT DO NOTHING",
                    (opencode_session_id, session, time()),
                ).rowcount
                == 1
            )

    def execution_authorization(self, session: int) -> tuple[tuple[str, ...], float] | None:
        with self._transaction() as db:
            row = db.execute(
                "SELECT r.diagnostics, MIN(s.deadline, r.deadline) FROM collab_sessions s "
                "JOIN collab_pending p ON p.session = s.session "
                "JOIN collab_requests r ON r.session = p.session AND r.correlation_id = p.correlation "
                "WHERE s.session = ? AND s.execution_version = 1 AND s.state = 'open' AND p.state = 'running' "
                "AND s.deadline > ? AND r.deadline > ?",
                (session, time(), time()),
            ).fetchone()
        return None if row is None else (tuple(json.loads(row[0])), row[1])

    def fail_pending(self, session: int, error: str) -> None:
        with self._transaction() as db:
            db.execute("UPDATE collab_pending SET state = 'failed', question = ? WHERE session = ?", (error, session))

    def answer_pending(self, session: int, reply: str) -> tuple[int, str] | None:
        with self.collaboration(enabled=True) as collab:
            result = collab.complete_pending(session, reply)
        return None if result is None else (session, result[1])

    def stage_deliveries(
        self, deliveries: list[tuple[str, str, dict]], *, fallback_thread: str, consume: tuple[str, ...] = ()
    ) -> None:
        self.stage_collaboration(deliveries, fallback_thread=fallback_thread, consume=consume)

    def stage_collaboration(
        self, deliveries: list[tuple[str, str, dict]], *, fallback_thread: str, consume: tuple[str, ...] = ()
    ) -> None:
        with self._transaction() as db:
            for key, text, payload in deliveries:
                thread_ts = payload.get("thread_ts") or fallback_thread
                cursor = db.execute(
                    "INSERT INTO collab_dedup (kind, value) VALUES ('delivery', ?) ON CONFLICT DO NOTHING", (key,)
                )
                if cursor.rowcount == 1 and thread_ts:
                    db.execute(
                        "INSERT INTO collab_delivery (key, channel, thread_ts, text) VALUES (?, ?, ?, ?) "
                        "ON CONFLICT (key) DO UPDATE SET text = excluded.text",
                        (key, self._channel, thread_ts, text),
                    )
                if payload.get("session") is not None and key.startswith("terminal:"):
                    db.execute("DELETE FROM collab_pending WHERE session = ?", (payload["session"],))
            for key in consume:
                db.execute("DELETE FROM collab_monitor WHERE event_key = ?", (key,))

    def outbox(self, *, fixture_only: bool = False) -> list[tuple[str, str, str, str]]:
        with self._transaction() as db:
            return [
                tuple(row)
                for row in db.execute(
                    "SELECT key, channel, thread_ts, text FROM collab_delivery d WHERE NOT ? OR EXISTS ("
                    "SELECT 1 FROM collab_sessions s WHERE s.fixture AND s.root_ts = d.thread_ts"
                    ") ORDER BY d.rowid",
                    (fixture_only,),
                )
            ]

    def posted(self, key: str) -> None:
        with self._transaction() as db:
            db.execute("DELETE FROM collab_delivery WHERE key = ?", (key,))
