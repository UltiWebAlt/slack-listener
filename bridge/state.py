import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import sha256
from os import chmod
from pathlib import Path
from typing import Literal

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
    def __init__(self, path: Path, max_bot_turns: int):
        if type(max_bot_turns) is not int or max_bot_turns <= 0:
            raise ValueError("max_bot_turns must be a positive integer")
        self._path = path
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

    def mark_threaded_session(self, root_ts: str) -> None:
        with self._transaction() as db:
            self._mark(db, root_ts)

    def _mark(self, db: sqlite3.Connection, root_ts: str) -> None:
        db.execute(
            "INSERT INTO metadata (key, value) VALUES (?, ?) ON CONFLICT (key) DO NOTHING",
            (f"session_root:{root_ts}", "1"),
        )

    def claim(self, event: Incoming) -> Decision:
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
                if event.intent == "wake":
                    self._reset(db, root)
                    return Decision("run", root, True, operation_id=operation_id)
                if event.intent == "continue":
                    return self._continue(db, root if event.in_thread else None, operation_id)
                if not event.in_thread:
                    return Decision("run", root, True, operation_id=operation_id)
            elif event.intent == "continue":
                return Decision("queue", root, operation_id=operation_id)
            elif event.intent == "wake":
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
                        return Decision("run", root, allow_mention, operation_id=operation_id)
            return Decision("queue", root, operation_id=operation_id)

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

    def _reset(self, db: sqlite3.Connection, root_ts: str) -> int:
        return db.execute(
            """
            INSERT INTO threads (root_ts, reset_generation) VALUES (?, 1)
            ON CONFLICT (root_ts) DO UPDATE SET
                turns_spent = 0, paused_at_claim = NULL, reset_generation = reset_generation + 1
            RETURNING reset_generation
            """,
            (root_ts,),
        ).fetchone()[0]
