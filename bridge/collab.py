import json
import logging
import re
import sqlite3
import threading
from collections.abc import Callable
from dataclasses import dataclass
from hashlib import sha256
from time import time
from typing import Literal, Self

from bridge.collab_commands import parse_response, parse_start
from bridge.collab_format import CollabMessage, structured
from bridge.events import Incoming
from bridge.history import SlackMessage, format_slack_ts, parse_slack_ts

logger = logging.getLogger(__name__)

EXCHANGE_BUDGET = 5
EXCHANGE_SECONDS = 300
REJECT_REASONS = frozenset({"out_of_scope", "sessions_disabled", "no_session", "session_closed", "expired", "unexpected"})
_DIAGNOSTICS = (
    (re.compile(r"\blens\b", re.IGNORECASE), "lens"),
    (re.compile(r"\blitellm\b", re.IGNORECASE), "litellm"),
    (re.compile(r"\bswitchyard\b", re.IGNORECASE), "switchyard"),
)
_EXCLUDE = re.compile(r"\bexcept\b\s*(.+)$", re.IGNORECASE)
_QUOTE_SPLIT = re.compile(r"`[^`]*`|\"[^\"]*\"|'[^']*'|<[^>]*>")
_TERMINATE = re.compile(r"^\s*(?:<@[UW][A-Z0-9]+>\s*)*collab\s+terminate\b", re.IGNORECASE)


@dataclass(frozen=True)
class Diagnostics:
    covering: tuple[str, ...]
    excluded: tuple[str, ...]


@dataclass(frozen=True)
class Scope:
    exchange_budget: int = EXCHANGE_BUDGET
    exchange_seconds: int = EXCHANGE_SECONDS


DEFAULT_SCOPE = Scope()

OutcomeKind = Literal["run", "queue", "reject", "ignore"]


def _findings_body(text: str) -> str:
    findings = text.strip()
    if not findings:
        return "Investigation produced no findings."
    return f"Findings:\n{findings}\n\nAnalysis: is this sufficient, or what additional read-only evidence do you need?"


def _investigation_prompt(scope: tuple[str, ...], excluded: tuple[str, ...]) -> str:
    covered = ", ".join(scope)
    blocked = f" Exclude: {', '.join(excluded)}." if excluded else ""
    return (
        f"Read-only diagnostic investigation. Retrieve actual evidence for the following scope: {covered}.{blocked} "
        "Consult the local Lens API, LiteLLM REST read endpoints, installed Switchyard/LiteLLM source, "
        "application and container logs, and effective configuration (redact credentials). "
        "Return concrete findings (metrics, trace IDs, timestamps, error lines), not a plan."
    )


def diagnostics(text: str) -> Diagnostics | None:
    plain = _QUOTE_SPLIT.sub(" ", text)
    split = _EXCLUDE.search(plain)
    positive, negative = (plain[: split.start()], split.group(1)) if split else (plain, "")
    covering = [name for pattern, name in _DIAGNOSTICS if pattern.search(positive)]
    excluded = [name for pattern, name in _DIAGNOSTICS if pattern.search(negative) and name not in covering]
    if not covering:
        return None
    return Diagnostics(tuple(covering), tuple(excluded))


def _cap(value: int, ceiling: int) -> int:
    return max(1, min(int(value), ceiling))


def correlation_hash(session: int, kind: str, ts: str) -> str:
    return sha256(f"{session}:{kind}:{ts}".encode()).hexdigest()[:16]


def _digest(value: str) -> str:
    return sha256(value.encode()).hexdigest()[:24]


def _ts(value) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


@dataclass(frozen=True)
class Request:
    session: int
    correlation_id: str
    root_ts: str
    ask_ts: str
    deadline: float
    question: str = ""
    covered: tuple[str, ...] = ()
    excluded: tuple[str, ...] = ()

    @property
    def diagnostics(self) -> tuple[str, ...]:
        return self.covered


@dataclass(frozen=True)
class Outcome:
    kind: OutcomeKind
    correlation_id: str | None = None
    thread_ts: str | None = None
    session: int | None = None
    reason: str = ""


@dataclass(frozen=True)
class PollTarget:
    checkpoint: float
    roots: tuple[str, ...]
    paused: bool


@dataclass(frozen=True)
class Delivery:
    key: str
    text: str | None
    channel: str
    thread_ts: str
    payload: dict


@dataclass(frozen=True)
class Active:
    session: int
    root_ts: str
    deadline: float
    budget: int
    spent: int
    seconds: float


class Collaboration:
    """Bounded, human-authorized collaboration state machine.

    The SQLite connection belongs to the thread that opened it: the bridge keeps one
    long-lived instance on its polling thread and uses short-lived instances elsewhere.
    """

    def __init__(self, path, clock=time, *, enabled: bool, scope: Scope = DEFAULT_SCOPE):
        self._db = sqlite3.connect(path, timeout=5.0, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA synchronous = FULL")
        self._now = clock
        self._enabled = enabled
        self._scope = scope

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def _active(self, root_ts: str) -> Active | None:
        row = self._db.execute(
            "SELECT s.session, s.deadline, s.exchange_budget, s.exchange_seconds FROM collab_sessions s "
            "WHERE s.root_ts = ? AND s.state = 'open' AND s.deadline > ? ORDER BY s.session DESC LIMIT 1",
            (root_ts, self._now()),
        ).fetchone()
        if row is None:
            return None
        budget = (
            self._scope.exchange_budget if row["exchange_budget"] is None else _cap(row["exchange_budget"], EXCHANGE_BUDGET)
        )
        seconds = (
            self._scope.exchange_seconds
            if row["exchange_seconds"] is None
            else _cap(row["exchange_seconds"], EXCHANGE_SECONDS)
        )
        return Active(row["session"], root_ts, row["deadline"], budget, self._spent(row["session"]), seconds)

    def _deadline(self, active: Active) -> float:
        return self._now() + active.seconds

    def _spent(self, session: int) -> int:
        return self._db.execute("SELECT COUNT(*) FROM collab_exchanges WHERE session = ?", (session,)).fetchone()[0]

    def _dedup(self, kind: str, value: str) -> bool:
        cursor = self._db.execute(
            "INSERT INTO collab_dedup (kind, value) VALUES (?, ?) ON CONFLICT DO NOTHING", (kind, value)
        )
        return cursor.rowcount == 1

    def _outstanding(self, session: int) -> Request | None:
        row = self._db.execute(
            "SELECT correlation_id, root_ts, ask_ts, deadline, question FROM collab_requests "
            "WHERE session = ? AND state = 'outstanding'",
            (session,),
        ).fetchone()
        if row is None:
            return None
        return Request(session, *row, *self._scope_for(row["root_ts"]))

    def _scope_for(self, root_ts: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
        row = self._db.execute("SELECT diagnostics, excluded FROM collab_scope WHERE root_ts = ?", (root_ts,)).fetchone()
        if row is None:
            return (), ()
        return tuple(json.loads(row[0])), tuple(json.loads(row[1]))

    def _flag(self, name: str) -> bool:
        row = self._db.execute("SELECT value FROM collab_meta WHERE key = ?", (name,)).fetchone()
        return row is not None and row[0] == "1"

    def _set_flag(self, name: str, value: bool) -> None:
        self._db.execute(
            "INSERT INTO collab_meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            (name, "1" if value else "0"),
        )

    def known_scope(self, root_ts: str) -> bool:
        return self._db.execute("SELECT 1 FROM collab_scope WHERE root_ts = ?", (root_ts,)).fetchone() is not None

    def _queue(self, key: str, text: str, *, channel: str = "", thread_ts: str, payload: dict | None = None) -> None:
        record = {"text": text, "channel": channel, "thread_ts": thread_ts, "payload": payload or {}}
        self._db.execute(
            "INSERT INTO collab_monitor (event_key, payload) VALUES (?, ?) ON CONFLICT DO NOTHING",
            (key, json.dumps(record)),
        )

    def _envelope(self, request: Request, active: Active, body: str) -> None:
        message = CollabMessage(
            "request",
            request.correlation_id,
            min(active.spent + 1, active.budget),
            active.budget,
            request.deadline,
            request.covered,
            body,
        )
        self._queue(
            f"envelope:{request.session}:{request.correlation_id}",
            structured(message),
            thread_ts=request.root_ts,
            payload={"session": request.session, "correlation": request.correlation_id},
        )

    def _close(self, active: Active, outcome: str, *, correlation: str | None = None) -> None:
        self._db.execute(
            "INSERT INTO collab_terminal (session, correlation_id, outcome, at) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
            (active.session, correlation, outcome, self._now()),
        )
        self._db.execute("UPDATE collab_sessions SET state = 'closed' WHERE session = ?", (active.session,))
        self._db.execute(
            "UPDATE collab_requests SET state = 'closed' WHERE session = ? AND state = 'outstanding'",
            (active.session,),
        )
        message = CollabMessage(
            "terminate",
            correlation or "",
            min(active.spent, active.budget),
            active.budget,
            self._now(),
            self._scope_for(active.root_ts)[0],
            f"reason: {outcome}",
        )
        self._queue(
            f"terminal:{active.session}",
            structured(message),
            thread_ts=active.root_ts,
            payload={"session": active.session, "outcome": outcome},
        )

    def _new_request(self, active: Active, ask_ts: str, text: str, correlation_id: str | None = None) -> Request:
        covered, excluded = self._scope_for(active.root_ts)
        request = Request(
            active.session,
            correlation_id or correlation_hash(active.session, "request", f"{ask_ts}:{active.spent}"),
            active.root_ts,
            ask_ts,
            self._deadline(active),
            text,
            covered,
            excluded,
        )
        self._db.execute(
            "INSERT INTO collab_requests (session, correlation_id, root_ts, ask_ts, deadline, state, question) "
            "VALUES (?, ?, ?, ?, ?, 'outstanding', ?)",
            (request.session, request.correlation_id, request.root_ts, request.ask_ts, request.deadline, request.question),
        )
        return request

    def _rows(self, sql: str, params: tuple = ()) -> list[dict]:
        return [dict(row) for row in self._db.execute(sql, params).fetchall()]

    def start(self, event: Incoming) -> Request | None:
        if not self._enabled or event.actor != "owner" or event.source != "event" or event.in_thread:
            return None
        start = parse_start(event.text)
        if start is None:
            return None
        if not self._dedup("start", event.key) or self._active(event.root_ts) is not None:
            return None
        blocked = self._db.execute(
            "SELECT 1 FROM collab_terminal t JOIN collab_sessions s ON s.session = t.session "
            "WHERE t.outcome = 'budget exhausted' AND s.deadline > ?",
            (self._now(),),
        ).fetchone()
        if blocked is not None:
            return None
        seconds = min(start.minutes * 60, EXCHANGE_SECONDS)
        budget = _cap(start.exchanges, EXCHANGE_BUDGET)
        self._db.execute(
            "INSERT INTO collab_scope (root_ts, diagnostics, excluded) VALUES (?, ?, ?) "
            "ON CONFLICT (root_ts) DO UPDATE SET diagnostics = excluded.diagnostics, excluded = excluded.excluded",
            (event.root_ts, json.dumps(list(start.scope)), json.dumps(list(start.excluded))),
        )
        session = self._db.execute(
            "INSERT INTO collab_sessions (root_ts, state, started_at, deadline, exchange_budget, exchange_seconds, init_ts) "
            "VALUES (?, 'open', ?, ?, ?, ?, ?) RETURNING session",
            (event.root_ts, self._now(), self._now() + seconds, budget, seconds, event.key_ts),
        ).fetchone()[0]
        active = Active(session, event.root_ts, self._now() + seconds, budget, 0, seconds)
        request = self._new_request(active, event.key_ts, event.text)
        self._set_flag("awaiting_agent", True)
        self._enqueue_investigation(
            session,
            request.correlation_id,
            event.root_ts,
            start.scope,
            start.excluded,
        )
        return request

    def _enqueue_investigation(
        self,
        session: int,
        correlation: str,
        root_ts: str,
        scope: tuple[str, ...],
        excluded: tuple[str, ...],
    ) -> None:
        self._db.execute(
            "INSERT INTO collab_pending (session, correlation, prompt, reply_ts, question) "
            "VALUES (?, ?, ?, ?, ?) ON CONFLICT (session) DO UPDATE SET correlation = excluded.correlation, "
            "prompt = excluded.prompt, reply_ts = excluded.reply_ts, question = excluded.question",
            (
                session,
                correlation,
                _investigation_prompt(scope, excluded),
                root_ts,
                "",
            ),
        )

    def terminate(self, event: Incoming) -> bool:
        if not self._enabled or event.actor != "owner" or not _TERMINATE.match(event.text):
            return False
        active = self._active(event.root_ts)
        if active is None or not self._dedup("terminate", event.key):
            return False
        self._close(active, "terminated by owner")
        return True

    def receive(self, event: Incoming) -> Outcome:
        key = _digest(event.key)
        if event.actor != "chatgpt":
            return Outcome("ignore", key)
        if not self._dedup("message", event.key_ts):
            return Outcome("ignore", key)
        if not self._enabled:
            return Outcome("reject", key, event.root_ts, reason="sessions_disabled")
        active = self._active(event.root_ts)
        if active is None:
            return Outcome("reject", key, event.root_ts, reason="no_session")
        outstanding = self._outstanding(active.session)
        if outstanding is None:
            return Outcome("reject", key, event.root_ts, active.session, reason="unexpected")

        response = parse_response(event.text)
        answer = diagnostics(event.text)
        if answer is not None and any(name in outstanding.excluded for name in answer.covering):
            return Outcome("reject", key, event.root_ts, active.session, reason="out_of_scope")
        if response is None or answer is None or set(answer.covering) - set(outstanding.covered):
            self._close(active, "out_of_scope", correlation=outstanding.correlation_id)
            return Outcome("reject", key, event.root_ts, active.session, reason="out_of_scope")
        if response.intent == "terminate":
            self._close(active, "terminated by agent", correlation=outstanding.correlation_id)
            return Outcome("terminate", key, event.root_ts, active.session)
        self._db.execute(
            "INSERT INTO collab_exchanges (session, correlation_id, ask_ts) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
            (active.session, outstanding.correlation_id, outstanding.ask_ts),
        )
        self._db.execute(
            "UPDATE collab_requests SET state = 'answered' WHERE session = ? AND correlation_id = ?",
            (active.session, outstanding.correlation_id),
        )
        self._set_flag("awaiting_agent", False)
        return Outcome("run", key, event.root_ts, active.session)

    def record_reply(self, session: int, thread_ts: str, text: str, *, correlation: str) -> Request | None:
        self._db.execute(
            "UPDATE collab_requests SET answer_ts = ?, state = 'answered' WHERE session = ? AND correlation_id = ?",
            (thread_ts, session, correlation),
        )
        row = self._db.execute(
            "SELECT s.root_ts, s.deadline, s.exchange_budget, s.exchange_seconds FROM collab_sessions s WHERE s.session = ?",
            (session,),
        ).fetchone()
        if row is None:
            return None
        active = self._active(row["root_ts"])
        if active is None:
            return None
        if active.spent > active.budget:
            self._close(active, "budget exhausted", correlation=correlation)
            return None
        covered = diagnostics(text)
        if covered is None:
            self._close(active, "out_of_scope", correlation=correlation)
            return None
        request = self._new_request(
            active, thread_ts, text, correlation_id=correlation_hash(session, "reply", f"{thread_ts}:{active.spent}")
        )
        self._db.execute("UPDATE collab_sessions SET deadline = ? WHERE session = ?", (request.deadline, session))
        self._envelope(request, active, _findings_body(text))
        self._set_flag("awaiting_agent", True)
        if self._spent(session) >= active.budget:
            self._close(active, "budget exhausted", correlation=request.correlation_id)
        return None if self._spent(session) >= active.budget else request

    def terminal(self, session: int) -> str | None:
        row = self._db.execute("SELECT outcome FROM collab_terminal WHERE session = ?", (session,)).fetchone()
        return None if row is None else row[0]

    def expire(self) -> list[int]:
        current = self._now()
        due = self._db.execute(
            "SELECT s.session, s.root_ts, s.deadline, s.exchange_budget, s.exchange_seconds FROM collab_sessions s "
            "WHERE s.state = 'open' AND s.deadline <= ?",
            (current,),
        ).fetchall()
        expired = []
        for row in due:
            budget = (
                self._scope.exchange_budget
                if row["exchange_budget"] is None
                else _cap(row["exchange_budget"], EXCHANGE_BUDGET)
            )
            seconds = (
                self._scope.exchange_seconds
                if row["exchange_seconds"] is None
                else _cap(row["exchange_seconds"], EXCHANGE_SECONDS)
            )
            active = Active(row["session"], row["root_ts"], row["deadline"], budget, self._spent(row["session"]), seconds)
            correlation = self._db.execute(
                "SELECT correlation_id FROM collab_requests WHERE session = ? AND state = 'outstanding'", (row["session"],)
            ).fetchone()
            self._db.execute("UPDATE collab_requests SET state = 'expired' WHERE session = ?", (row["session"],))
            self._close(active, "expired", correlation=None if correlation is None else correlation[0])
            expired.append(row["session"])
        return expired

    def monitor_target(self) -> PollTarget:
        if not self._enabled:
            return PollTarget(0.0, (), False)
        row = self._db.execute(
            "SELECT s.root_ts, s.session, MIN(r.ask_ts) FROM collab_sessions s "
            "LEFT JOIN collab_requests r ON r.session = s.session "
            "WHERE s.state = 'open' AND s.deadline > ? GROUP BY s.session ORDER BY s.session DESC LIMIT 1",
            (self._now(),),
        ).fetchone()
        if row is None:
            return PollTarget(0.0, (), False)
        root_ts, _session, ask_ts = row
        paused = self._flag("awaiting_agent")
        return PollTarget(_ts(ask_ts), (root_ts,), paused)

    def checkpoint(self) -> str | None:
        row = self._db.execute("SELECT value FROM collab_meta WHERE key = 'checkpoint'").fetchone()
        if row is not None:
            return row[0]
        fallback = self._db.execute(
            "SELECT init_ts FROM collab_sessions WHERE init_ts IS NOT NULL ORDER BY session DESC LIMIT 1"
        ).fetchone()
        return None if fallback is None else fallback[0]

    def record_checkpoint(self, value: str) -> None:
        current = self._db.execute("SELECT value FROM collab_meta WHERE key = 'checkpoint'").fetchone()
        if current is not None and parse_slack_ts(value) <= parse_slack_ts(current[0]):
            return
        if not isinstance(value, str):
            value = format_slack_ts(round(float(value) * 1_000_000))
        self._db.execute(
            "INSERT INTO collab_meta (key, value) VALUES ('checkpoint', ?) "
            "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            (value,),
        )

    def acquisition_floor(self, checkpoint: str | None) -> str | None:
        ceiling = self._consumed_ceiling()
        if ceiling is None or checkpoint is None:
            return checkpoint
        return min(checkpoint, ceiling, key=parse_slack_ts)

    def _consumed_ceiling(self) -> str | None:
        row = self._db.execute("SELECT MIN(ask_ts) FROM collab_requests WHERE state = 'outstanding'").fetchone()
        return None if row is None or row[0] is None else row[0]

    def filter(self, messages) -> tuple:
        target = self.monitor_target()
        if not target.roots:
            return ()
        floor = target.checkpoint
        floor_ts = _ts(floor)
        outstanding = self._outstanding_at(floor)
        kept = []
        for message in messages:
            if message.thread_ts not in target.roots or message.text == "continue":
                continue
            message_ts = _ts(message.ts)
            if message_ts < floor_ts or (message_ts == floor_ts and not outstanding):
                continue
            if not self._dedup("message", f"{message.channel}:{message.ts}"):
                continue
            kept.append(message)
        return tuple(kept)

    def _outstanding_at(self, ask_ts: float) -> bool:
        row = self._db.execute(
            "SELECT 1 FROM collab_requests WHERE state = 'outstanding' AND ask_ts = ?",
            (format_slack_ts(round(ask_ts * 1_000_000)),),
        ).fetchone()
        return row is not None

    def drain(self) -> list[Delivery]:
        return self.peek()

    def peek(self) -> list[Delivery]:
        items = self._db.execute("SELECT event_key, payload FROM collab_monitor ORDER BY rowid").fetchall()
        deliveries = []
        for key, payload in items:
            data = json.loads(payload)
            deliveries.append(
                Delivery(key, data.get("text"), data.get("channel", ""), data.get("thread_ts", ""), data.get("payload", {}))
            )
        return deliveries


class CollaborationMonitor:
    """Polls Slack history only while an authorized session is active.

    Polling and every collaboration transition run on this single thread so the
    process-wide dedup and checkpoint order stay deterministic.
    """

    def __init__(
        self,
        state,
        channel: str,
        poller,
        *,
        classify: Callable[[SlackMessage], Incoming | None],
        interval: float,
        enabled: bool = True,
    ):
        self._state = state
        self._channel = channel
        self._poller = poller
        self._classify = classify
        self._interval = interval
        self._enabled = enabled
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._collab: Collaboration | None = None

    def collaboration(self) -> Collaboration:
        if self._collab is None:
            self._collab = self._state.collaboration(enabled=self._enabled)
        return self._collab

    def run_once(self) -> list[Delivery]:
        collab = self.collaboration()
        collab.expire()
        if collab.monitor_target().roots:
            checkpoint = collab.checkpoint()
            messages, advanced = self._poller.poll(
                self._channel, roots=(), checkpoint=max(checkpoint or 0.0, self._last_stop())
            )
            if messages:
                collab.record_checkpoint(advanced)
            for message in collab.filter(messages):
                self.handle(collab, message)
        return collab.drain()

    def _last_stop(self) -> float:
        row = self._state.last_stop()
        return 0.0 if row is None else row

    def handle(self, collab: Collaboration, message: SlackMessage) -> None:
        event = self._classify(message)
        if event is None or event.actor != "chatgpt":
            return
        outcome = collab.receive(event)
        if outcome.kind == "reject":
            logger.warning("collaboration reply rejected for %s: %s", event.key, outcome.reason)
        elif outcome.kind == "run" and outcome.session is not None:
            self._state.mark_pending(outcome.session, message.ts, event.text)

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            try:
                for delivery in self.run_once():
                    self._state.deliver(delivery)
            except Exception:
                logger.warning("collaboration polling cycle failed", exc_info=True)
        if self._collab is not None:
            self._collab.close()

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="slack-bridge-collab", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        self._stop.set()
        self._thread.join(timeout=5.0)
        self._thread = None
