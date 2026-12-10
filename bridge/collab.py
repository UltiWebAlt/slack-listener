import json
import logging
import re
import sqlite3
import threading
from collections.abc import Callable
from dataclasses import dataclass, replace
from hashlib import sha256
from time import time
from typing import Literal, Self

from bridge.collab_commands import TEST_COMMAND, TEST_QUESTION, TEST_SCOPE, Start, parse_response, parse_start
from bridge.collab_format import CollabMessage, structured
from bridge.events import Incoming
from bridge.history import SlackMessage, format_slack_ts, parse_slack_ts

logger = logging.getLogger(__name__)

EXCHANGE_BUDGET = 5
EXCHANGE_SECONDS = 300
REJECT_REASONS = frozenset(
    {
        "out_of_scope",
        "sessions_disabled",
        "no_session",
        "session_closed",
        "expired",
        "unexpected",
        "invalid collaboration response",
    }
)
_DIAGNOSTICS = (
    (re.compile(r"\blens\b", re.IGNORECASE), "lens"),
    (re.compile(r"\blitellm\b", re.IGNORECASE), "litellm"),
    (re.compile(r"\bswitchyard\b", re.IGNORECASE), "switchyard"),
)
_EXCLUDE = re.compile(r"\bexcept\b\s*(.+)$", re.IGNORECASE)
_QUOTE_SPLIT = re.compile(r"`[^`]*`|\"[^\"]*\"|'[^']*'|<[^>]*>")


@dataclass(frozen=True)
class Diagnostics:
    covering: tuple[str, ...]
    excluded: tuple[str, ...]


@dataclass(frozen=True)
class Scope:
    exchange_budget: int = EXCHANGE_BUDGET
    exchange_seconds: int = EXCHANGE_SECONDS


DEFAULT_SCOPE = Scope()

OutcomeKind = Literal["run", "queue", "reject", "ignore", "terminate"]


def diagnostics(text: str) -> Diagnostics | None:
    plain = _QUOTE_SPLIT.sub(" ", text)
    split = _EXCLUDE.search(plain)
    positive, negative = (plain[: split.start()], split.group(1)) if split else (plain, "")
    covering = [name for pattern, name in _DIAGNOSTICS if pattern.search(positive)]
    excluded = [name for pattern, name in _DIAGNOSTICS if pattern.search(negative) and name not in covering]
    if not covering:
        return None
    return Diagnostics(tuple(covering), tuple(excluded))


def _diagnostic_request_body(text: str, request: "Request") -> str:
    lens = re.fullmatch(r"Lens trace ID ([0-9a-f]{32}), span count ([0-9]+)\.", text)
    models = re.fullmatch(r"LiteLLM visible model count ([0-9]+)\.", text)
    if lens is not None:
        trace_id, span_count = lens.groups()
        question = (
            f"Confirm that the reported trace ID is {trace_id} and the span count is {span_count}. "
            "Explain what can be established from these findings and identify their limitations."
        )
        answer_hint = "an answer about the Lens trace"
    elif models is not None:
        (model_count,) = models.groups()
        question = (
            f"Confirm the reported LiteLLM visible model count of {model_count}. Explain what this establishes "
            "about the models endpoint and identify what it cannot establish about model availability, "
            "configuration, or successful inference."
        )
        answer_hint = "an answer about LiteLLM models"
    elif text.startswith("LiteLLM coding-router, "):
        question = "Compare the judge Sol rate and routing-path mix. Do not infer causation or answer quality."
        answer_hint = "LiteLLM routing analysis"
    else:
        question = "Explain what can be established from these findings and identify their limitations."
        answer_hint = "an answer about the authorized diagnostics"

    return (
        f"Findings:\n{text}\n\nQuestion: {question}\n"
        "Use only the validated findings above. This is read-only; do not call tools, execute code, "
        "access additional APIs, or modify state.\n"
        "Reply in this Slack thread using exactly these lines:\n"
        "collab answer\n"
        f"session: {request.session}\n"
        f"correlation: {request.correlation_id}\n"
        f"body:\n<{answer_hint}>"
    )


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
    body: str = ""


@dataclass(frozen=True)
class PollTarget:
    checkpoint: str | None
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
    execution_version: int
    fixture: bool


class Collaboration:
    """Bounded, human-authorized collaboration state machine.

    The SQLite connection belongs to the thread that opened it: the bridge keeps one
    long-lived instance on its polling thread and uses short-lived instances elsewhere.
    """

    def __init__(self, path, clock=time, *, enabled: bool, scope: Scope = DEFAULT_SCOPE, fixture_only: bool = False):
        self._db = sqlite3.connect(path, timeout=5.0, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA synchronous = FULL")
        self._now = clock
        self._enabled = enabled
        self._scope = scope
        self._fixture_only = fixture_only

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def _active(self, root_ts: str) -> Active | None:
        row = self._db.execute(
            "SELECT session, deadline, exchange_budget, exchange_seconds, execution_version, fixture "
            "FROM collab_sessions WHERE root_ts = ? AND state = 'open' AND deadline > ? "
            "AND (NOT ? OR fixture) ORDER BY session DESC LIMIT 1",
            (root_ts, self._now(), self._fixture_only),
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
        return Active(
            row["session"],
            root_ts,
            row["deadline"],
            budget,
            self._spent(row["session"]),
            seconds,
            row["execution_version"],
            bool(row["fixture"]),
        )

    def _deadline(self, active: Active) -> float:
        return min(active.deadline, self._now() + active.seconds)

    def _spent(self, session: int) -> int:
        return self._db.execute("SELECT COUNT(*) FROM collab_exchanges WHERE session = ?", (session,)).fetchone()[0]

    def _dedup(self, kind: str, value: str) -> bool:
        cursor = self._db.execute(
            "INSERT INTO collab_dedup (kind, value) VALUES (?, ?) ON CONFLICT DO NOTHING", (kind, value)
        )
        return cursor.rowcount == 1

    def _outstanding(self, session: int) -> Request | None:
        rows = self._db.execute(
            "SELECT correlation_id, root_ts, ask_ts, deadline, question FROM collab_requests "
            "WHERE session = ? AND state = 'outstanding'",
            (session,),
        ).fetchall()
        if len(rows) != 1:
            return None
        row = rows[0]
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

    def fixture_thread(self, root_ts: str) -> bool:
        return (
            self._db.execute("SELECT 1 FROM collab_sessions WHERE root_ts = ? AND fixture", (root_ts,)).fetchone()
            is not None
        )

    def _queue(self, key: str, text: str, *, channel: str = "", thread_ts: str, payload: dict | None = None) -> None:
        record = {"text": text, "channel": channel, "thread_ts": thread_ts, "payload": payload or {}}
        self._db.execute(
            "INSERT INTO collab_monitor (event_key, payload) VALUES (?, ?) ON CONFLICT DO NOTHING",
            (key, json.dumps(record)),
        )

    def _envelope(self, request: Request, active: Active, body: str) -> None:
        message = CollabMessage(
            "request",
            request.session,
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
            active.session,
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
            "INSERT INTO collab_requests (session, correlation_id, root_ts, ask_ts, deadline, state, question, diagnostics) "
            "VALUES (?, ?, ?, ?, ?, 'outstanding', ?, ?)",
            (
                request.session,
                request.correlation_id,
                request.root_ts,
                request.ask_ts,
                request.deadline,
                request.question,
                json.dumps(list(request.covered)),
            ),
        )
        return request

    def _rows(self, sql: str, params: tuple = ()) -> list[dict]:
        return [dict(row) for row in self._db.execute(sql, params).fetchall()]

    def start(self, event: Incoming) -> Request | None:
        if not self._enabled or event.actor != "owner" or event.source != "event" or event.in_thread:
            return None
        fixture = event.text == TEST_COMMAND
        start = Start((), (TEST_SCOPE,), (), 1, 5) if fixture else parse_start(event.text)
        if self._fixture_only and not fixture:
            return None
        if start is None:
            return None
        self._db.execute("BEGIN IMMEDIATE")
        with self._db:
            return self._start_locked(event, start, fixture=fixture)

    def _start_locked(self, event: Incoming, start: Start, *, fixture: bool) -> Request | None:
        if not self._dedup("start", event.key) or self._active(event.root_ts) is not None:
            return None
        blocked = self._db.execute(
            "SELECT 1 FROM collab_terminal t JOIN collab_sessions s ON s.session = t.session "
            "WHERE t.outcome = 'budget exhausted' AND s.deadline > ? AND NOT s.fixture",
            (self._now(),),
        ).fetchone()
        if blocked is not None and not fixture:
            return None
        seconds = min(start.minutes * 60, EXCHANGE_SECONDS)
        budget = _cap(start.exchanges, EXCHANGE_BUDGET)
        self._db.execute(
            "INSERT INTO collab_scope (root_ts, diagnostics, excluded) VALUES (?, ?, ?) "
            "ON CONFLICT (root_ts) DO UPDATE SET diagnostics = excluded.diagnostics, excluded = excluded.excluded",
            (event.root_ts, json.dumps(list(start.scope)), json.dumps(list(start.excluded))),
        )
        started = self._now()
        session = self._db.execute(
            "INSERT INTO collab_sessions "
            "(root_ts, state, started_at, deadline, exchange_budget, exchange_seconds, init_ts, execution_version, fixture) "
            "VALUES (?, 'open', ?, ?, ?, ?, ?, 1, ?) RETURNING session",
            (event.root_ts, started, started + seconds, budget, seconds, event.key_ts, fixture),
        ).fetchone()[0]
        active = Active(session, event.root_ts, started + seconds, budget, 0, seconds, 1, fixture)
        self._set_flag("awaiting_agent", True)
        if fixture:
            request = self._new_request(active, event.key_ts, TEST_QUESTION)
            self._envelope(request, active, TEST_QUESTION)
        else:
            request = self._new_request(active, event.key_ts, event.text)
            self._enqueue_run(session, request.correlation_id, event.text, event.key_ts)
        return request

    def _enqueue_run(self, session: int, correlation: str, prompt: str, reply_ts: str, question: str = "") -> None:
        self._db.execute(
            "INSERT INTO collab_pending (session, correlation, prompt, reply_ts, question) "
            "VALUES (?, ?, ?, ?, ?) ON CONFLICT (session) DO UPDATE SET correlation = excluded.correlation, "
            "prompt = excluded.prompt, reply_ts = excluded.reply_ts, question = excluded.question, state = 'queued'",
            (session, correlation, prompt, reply_ts, question),
        )

    def terminate(self, event: Incoming) -> bool:
        if (
            not self._enabled
            or event.actor != "owner"
            or not re.match(r"^\s*(?:<@[UW][A-Z0-9]+>\s*)*collab\s+terminate\b", event.text, re.IGNORECASE)
        ):
            return False
        self._db.execute("BEGIN IMMEDIATE")
        with self._db:
            active = self._active(event.root_ts)
            if active is None or not self._dedup("terminate", event.key):
                return False
            outstanding = self._outstanding(active.session) if active.fixture else None
            self._close(active, "terminated by owner", correlation=outstanding.correlation_id if outstanding else None)
            return True

    def receive(self, event: Incoming) -> Outcome:
        key = _digest(event.key)
        if event.actor != "chatgpt":
            return Outcome("ignore", key)
        if not self._enabled:
            return Outcome("reject", key, event.root_ts, reason="sessions_disabled")
        self._db.execute("BEGIN IMMEDIATE")
        try:
            if event.source != "poll" and self.fixture_thread(event.root_ts):
                self._db.execute("ROLLBACK")
                return Outcome("ignore", key)
            if not self._dedup("message", event.key_ts):
                self._db.execute("ROLLBACK")
                return Outcome("ignore", key)
            outcome = self._receive_locked(event, key)
            self._db.execute("COMMIT")
            return outcome
        except Exception:
            self._db.execute("ROLLBACK")
            raise

    def _receive_locked(self, event: Incoming, key: str) -> Outcome:
        active = self._active(event.root_ts)
        if active is None:
            return Outcome("reject", key, event.root_ts, reason="no_session")
        if active.execution_version != 1:
            return Outcome("reject", key, event.root_ts, active.session, reason="sessions_disabled")
        outstanding = self._outstanding(active.session)
        if outstanding is None:
            return Outcome("reject", key, event.root_ts, active.session, reason="unexpected")

        response = parse_response(event.text)
        if response is None:
            return Outcome("reject", key, event.root_ts, active.session, reason="invalid collaboration response")
        if (
            response.session != active.session
            or response.correlation != outstanding.correlation_id
            or not event.in_thread
            or event.root_ts != outstanding.root_ts
            or outstanding.deadline <= self._now()
            or active.spent >= active.budget
            or not self._newer_timestamp(event.key_ts, outstanding.ask_ts)
        ):
            return Outcome("reject", key, event.root_ts, active.session, reason="unexpected")
        pending = self._db.execute("SELECT 1 FROM collab_pending WHERE session = ?", (active.session,)).fetchone()
        if pending is not None:
            return Outcome("reject", key, event.root_ts, active.session, reason="unexpected")
        if response.intent == "terminate":
            self._close(active, "terminated by agent", correlation=outstanding.correlation_id)
            return Outcome(
                "terminate",
                thread_ts=event.root_ts,
                session=active.session,
                correlation_id=outstanding.correlation_id,
            )

        answer = diagnostics(response.body)
        if answer is not None and any(name in outstanding.excluded for name in answer.covering):
            return Outcome("reject", key, event.root_ts, active.session, reason="out_of_scope")
        covered = ("lens",) if active.fixture else outstanding.covered
        if answer is None or set(answer.covering) - set(covered):
            return Outcome("reject", key, event.root_ts, active.session, reason="out_of_scope")
        cursor = self._db.execute(
            "INSERT INTO collab_exchanges (session, correlation_id, ask_ts, expiry, answer) VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT DO NOTHING",
            (active.session, outstanding.correlation_id, outstanding.ask_ts, outstanding.deadline, response.body),
        )
        if cursor.rowcount != 1:
            return Outcome("reject", key, event.root_ts, active.session, reason="unexpected")
        updated = self._db.execute(
            "UPDATE collab_requests SET state = 'answered', answer_ts = ? "
            "WHERE session = ? AND correlation_id = ? AND state = 'outstanding'",
            (event.key_ts, active.session, outstanding.correlation_id),
        )
        if updated.rowcount != 1:
            raise RuntimeError("Collaboration request changed while recording its response")
        self._set_flag("awaiting_agent", False)
        if active.fixture:
            self._close(replace(active, spent=active.spent + 1), "transport test passed", correlation=response.correlation)
            return Outcome("terminate", response.correlation, event.root_ts, active.session)
        self._close(
            replace(active, spent=active.spent + 1),
            "diagnostic collaboration completed",
            correlation=outstanding.correlation_id,
        )
        return Outcome(
            "terminate",
            correlation_id=outstanding.correlation_id,
            thread_ts=event.root_ts,
            session=active.session,
        )

    def record_reply(self, session: int, thread_ts: str, text: str, *, correlation: str) -> Request | None:
        self._db.execute("BEGIN IMMEDIATE")
        try:
            request = self._record_reply_locked(session, thread_ts, text, correlation=correlation)
            self._db.execute("COMMIT")
            return request
        except Exception:
            self._db.execute("ROLLBACK")
            raise

    def complete_pending(self, session: int, reply: str) -> tuple[str, str] | None:
        self._db.execute("BEGIN IMMEDIATE")
        try:
            row = self._db.execute(
                "SELECT correlation, reply_ts, question FROM collab_pending WHERE session = ? AND state = 'running'",
                (session,),
            ).fetchone()
            if row is None:
                self._db.execute("ROLLBACK")
                return None
            self._record_reply_locked(session, row["reply_ts"], reply, correlation=row["correlation"])
            accepted = self._db.execute(
                "SELECT 1 FROM collab_requests WHERE session = ? AND correlation_id = ? "
                "AND state = 'answered' AND answer_ts = ?",
                (session, row["correlation"], row["reply_ts"]),
            ).fetchone()
            self._db.execute("DELETE FROM collab_pending WHERE session = ?", (session,))
            self._db.execute("COMMIT")
            return (row["reply_ts"], row["question"]) if accepted else None
        except Exception:
            self._db.execute("ROLLBACK")
            raise

    def close_failed_read(
        self,
        session: int,
        correlation: str,
        reason: Literal["diagnostic command denied", "diagnostic API read failed"],
    ) -> None:
        if reason not in ("diagnostic command denied", "diagnostic API read failed"):
            raise ValueError("invalid diagnostic failure reason")
        self._db.execute("BEGIN IMMEDIATE")
        with self._db:
            row = self._db.execute(
                "SELECT s.root_ts FROM collab_sessions s JOIN collab_pending p USING (session) "
                "WHERE s.session = ? AND NOT s.fixture AND p.correlation = ? AND p.state = 'running'",
                (session, correlation),
            ).fetchone()
            active = self._active(row["root_ts"]) if row else None
            if active is None or active.session != session:
                return
            self._close(active, reason, correlation=correlation)
            self._db.execute("DELETE FROM collab_pending WHERE session = ?", (session,))

    def _record_reply_locked(self, session: int, thread_ts: str, text: str, *, correlation: str) -> Request | None:
        row = self._db.execute(
            "SELECT s.root_ts, s.deadline, s.exchange_budget, s.exchange_seconds, s.execution_version "
            "FROM collab_sessions s WHERE s.session = ?",
            (session,),
        ).fetchone()
        if row is None:
            return None
        active = self._active(row["root_ts"])
        if active is None:
            return None
        updated = self._db.execute(
            "UPDATE collab_requests SET answer_ts = ?, state = 'answered' "
            "WHERE session = ? AND correlation_id = ? AND state = 'outstanding'",
            (thread_ts, session, correlation),
        )
        if updated.rowcount != 1:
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
        self._envelope(request, active, _diagnostic_request_body(text, request))
        self._set_flag("awaiting_agent", True)
        if self._spent(session) >= active.budget:
            self._close(active, "budget exhausted", correlation=request.correlation_id)
        return None if self._spent(session) >= active.budget else request

    def terminal(self, session: int) -> str | None:
        row = self._db.execute("SELECT outcome FROM collab_terminal WHERE session = ?", (session,)).fetchone()
        return None if row is None else row[0]

    def expire(self) -> list[int]:
        self._db.execute("BEGIN IMMEDIATE")
        with self._db:
            return self._expire_locked()

    def _expire_locked(self) -> list[int]:
        current = self._now()
        due = self._db.execute(
            "SELECT s.session, s.root_ts, s.deadline, s.exchange_budget, s.exchange_seconds, s.execution_version, s.fixture "
            "FROM collab_sessions s "
            "WHERE s.state = 'open' AND s.deadline <= ? AND (NOT ? OR s.fixture)",
            (current, self._fixture_only),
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
            active = Active(
                row["session"],
                row["root_ts"],
                row["deadline"],
                budget,
                self._spent(row["session"]),
                seconds,
                row["execution_version"],
                bool(row["fixture"]),
            )
            correlation = self._db.execute(
                "SELECT correlation_id FROM collab_requests WHERE session = ? AND state = 'outstanding'", (row["session"],)
            ).fetchone()
            self._db.execute(
                "UPDATE collab_requests SET state = 'expired' WHERE session = ? AND state = 'outstanding'",
                (row["session"],),
            )
            self._close(active, "expired", correlation=None if correlation is None else correlation[0])
            expired.append(row["session"])
        return expired

    def monitor_target(self) -> PollTarget:
        if not self._enabled:
            return PollTarget(None, (), False)
        rows = self._db.execute(
            "SELECT s.root_ts, MIN(r.ask_ts) FROM collab_sessions s "
            "LEFT JOIN collab_requests r ON r.session = s.session "
            "WHERE s.state = 'open' AND s.execution_version = 1 AND s.deadline > ? AND (NOT ? OR s.fixture) "
            "GROUP BY s.root_ts",
            (self._now(), self._fixture_only),
        ).fetchall()
        if not rows:
            return PollTarget(None, (), False)
        ask_timestamps = [row[1] for row in rows if row[1] is not None]
        checkpoint = min(ask_timestamps, key=parse_slack_ts) if ask_timestamps else None
        paused = self._flag("awaiting_agent")
        return PollTarget(checkpoint, tuple(row[0] for row in rows), paused)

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
        if not target.roots or target.checkpoint is None:
            return ()
        floor = target.checkpoint
        floor_ts = parse_slack_ts(floor)
        outstanding = self._outstanding_at(floor)
        kept = []
        page_keys = set()
        for message in messages:
            if message.thread_ts not in target.roots or message.text == "continue":
                continue
            try:
                message_ts = parse_slack_ts(message.ts)
            except ValueError:
                continue
            if message_ts < floor_ts or (message_ts == floor_ts and not outstanding):
                continue
            event_key = f"{message.channel}:{message.ts}"
            if event_key in page_keys:
                continue
            page_keys.add(event_key)
            kept.append(message)
        return tuple(kept)

    def _outstanding_at(self, ask_ts: float) -> bool:
        target = parse_slack_ts(ask_ts) if isinstance(ask_ts, str) else round(ask_ts * 1_000_000)
        rows = self._db.execute("SELECT ask_ts FROM collab_requests WHERE state = 'outstanding'").fetchall()
        return any(parse_slack_ts(row[0]) == target for row in rows)

    @staticmethod
    def _newer_timestamp(current: str, previous: str) -> bool:
        try:
            return parse_slack_ts(current) > parse_slack_ts(previous)
        except ValueError:
            return False

    def drain(self) -> list[Delivery]:
        return self.peek()

    def peek(self) -> list[Delivery]:
        items = self._db.execute(
            "SELECT event_key, payload FROM collab_monitor m WHERE NOT ? OR EXISTS ("
            "SELECT 1 FROM collab_sessions s WHERE s.fixture AND s.session = json_extract(m.payload, '$.payload.session')"
            ") ORDER BY m.rowid",
            (self._fixture_only,),
        ).fetchall()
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
