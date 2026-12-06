# Slack Bridge Checkpoint & Pending-Request Repair Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make history polling start from the session's real Slack timestamp and never lose or double-execute a pending diagnostic request.

**Architecture:** Persist the initialization Slack `ts` as an exact decimal string on `collab_sessions` at session start (same transaction that creates the request and pending row). Derive polling `oldest` from that string (never wall-clock, never `"0.000000"`), and advance a persisted string checkpoint only after messages are durably handled. Give each pending request an explicit `collab_pending.state` lifecycle (`queued` → `running` → `answered`/`failed`/`expired`) so a crash mid-execution is diagnosable and is never silently re-run.

**Tech Stack:** Python 3.13, sqlite3 (raw), slack_sdk 3.49, unittest, ruff.

**Spec:** This plan (user-approved spec quoted in the task brief of the conversation).

## Global Constraints

- Slack timestamps are `"<seconds>.<fraction>"`. Store/pass as **str**; parse to int microseconds via a helper. Never `float()` a Slack ts, never `repr(float(...))`.
- Never call Slack with `oldest="0.000000"` or any value lacking a `.` (use `"0.000001"` floor only as last resort, never `0`).
- Preserve ALL existing auth/authorization/dedup/read-only/expiry/budget logic; do not add automatic retries or duplicate execution.
- Do NOT delete or reset `slack-listener/.bridge/state.db`; schema changes are additive/backfill-only.
- Repo rules (`slack-listener/AGENTS.md`): snake_case files, **no code comments**, run `ruff check .` and `ruff format --check .`.
- Tests run via `.venv/bin/python -m unittest discover -s tests`.

## File Structure

- `bridge/collab.py` — checkpoint helpers, session-start persistence, pending lifecycle transitions. (modify)
- `bridge/state.py` — schema: `collab_sessions.init_ts`, `collab_pending.state`; `answer_pending` rewrite; additive migration. (modify)
- `bridge/service.py` — `_answer_pending` failure handling + exact checkpoint plumbing. (modify)
- `bridge/history.py` — accept `str` checkpoint; expose `newest_ts`. (modify)
- `tests/test_checkpoint.py`, `tests/test_pending_lifecycle.py`, `tests/test_history.py` (extend), `tests/test_polling_resilience.py` (extend). (create/modify)

## Review Focus

- A ChatGPT reply whose `ts` equals the initialization `ts` (same second) must not be dropped by `>`-only comparison → filter uses strict `>` against carried checkpoint but first poll uses `oldest = init_ts` with `inclusive=True`, so the init message itself is included for the agent, not treated as a reply.
- Clock skew: Slack `ts` may be ahead of host clock; never compare Slack ts to `time()`.
- Restart between "message durably handled" and "checkpoint advanced" must re-fetch but `filter()` dedup prevents re-execution.
- `run()` returning `None` (OpenCode empty) must mark `failed`, not delete the request.
- Budget/expiry still enforced after lifecycle change.

---

### Task 1: Exact-timestamp checkpoint primitives

**Files:** Modify `bridge/history.py`; Test `tests/test_checkpoint.py`

**Interfaces:**
- Produces: `parse_slack_ts(value: str) -> int` (microseconds). Raises `ValueError` on missing `.` or non-numeric.
- Produces: `format_slack_ts(us: int) -> str` (`f"{us // 1_000_000}.{us % 1_000_000:06d}"`).
- Produces: `SlackHistory` protocol `oldest` type becomes `str | None`; `HistoryPoller.poll(..., checkpoint: str | None)` returns `(messages, advanced_str)` where `advanced_str` is a non-decreasing decimal string.

- [ ] **Step 1: Write failing tests** in `tests/test_checkpoint.py`:

```python
class TimestampTests(unittest.TestCase):
    def test_parse_and_format_roundtrip(self):
        self.assertEqual(parse_slack_ts("1796589471.922339"), 1796589471922339)
        self.assertEqual(format_slack_ts(1796589471922339), "1796589471.922339")

    def test_rejects_missing_fraction(self):
        with self.assertRaises(ValueError):
            parse_slack_ts("1796589471")

    def test_format_pads_fraction(self):
        self.assertEqual(format_slack_ts(1796589471000100), "1796589471.000100")

    def test_never_emits_zero_oldest(self):
        self.assertNotEqual(format_slack_ts(1), "0.000001")
        self.assertNotEqual(format_slack_ts(1), "0.000000")
```
```python
class PollerStringCheckpointTests(unittest.TestCase):
    def test_oldest_passed_as_exact_string(self):
        client = SignatureStrictClient([{"messages": [], "response_metadata": {}}])
        poller = HistoryPoller(WebApiHistory(client), sleep=lambda _: None)
        poller.poll("C1", roots=(), checkpoint="1796589471.922339")
        self.assertEqual(client.calls[0]["params"]["oldest"], "1796589471.922339")

    def test_no_checkpoint_falls_back_to_floor_not_zero(self):
        client = SignatureStrictClient([{"messages": [], "response_metadata": {}}])
        poller = HistoryPoller(WebApiHistory(client), sleep=lambda _: None)
        poller.poll("C1", roots=(), checkpoint=None)
        self.assertNotEqual(client.calls[0]["params"].get("oldest"), "0.000000")
        self.assertEqual(client.calls[0]["params"].get("oldest"), "0.000001")
```

- [ ] **Step 2: Run — expect ImportError** `cannot import name 'parse_slack_ts'`.

Run: `.venv/bin/python -m unittest tests.test_checkpoint -v`

- [ ] **Step 3: Implement in `bridge/history.py`** — add `parse_slack_ts`/`format_slack_ts`; change `HistoryPoller.poll` signature to `checkpoint: str | None`, compute `oldest = checkpoint if checkpoint else "0.000001"`, pass to `history(...)`/`replies(...)` as `oldest: str`; compute `advanced` by comparing with `parse_slack_ts`; return `format_slack_ts(max(current_us, newest_us))` (or original string if no newer). Update `SlackMessage`-building unaffected. Remove `_ts` float usage for checkpoint (keep for ordering only).

- [ ] **Step 4: Run — expect PASS.**

- [ ] **Step 5: Commit** `refactor: exact string Slack timestamps for history checkpoints`.

---

### Task 2: Persist init_ts and seed checkpoint at session start

**Files:** Modify `bridge/state.py` (schema + migration), `bridge/collab.py` (`start`, `checkpoint`, `record_checkpoint`); Test `tests/test_checkpoint.py`.

**Interfaces:**
- Consumes: `parse_slack_ts`, `format_slack_ts`.
- `collab_sessions` gains column `init_ts TEXT`. Migration in `State.__init__`: `PRAGMA table_info(collab_sessions)`; if `init_ts` absent, `ALTER TABLE collab_sessions ADD COLUMN init_ts TEXT`, then `UPDATE collab_sessions SET init_ts = (SELECT MIN(r.ask_ts) FROM collab_requests r WHERE r.session = collab_sessions.session) WHERE init_ts IS NULL`.
- `Collaboration.start(...)` inserts `init_ts = event.key_ts` in the same INSERT that creates the session row.
- `Collaboration.checkpoint() -> str | None`: read `collab_meta.checkpoint`; if absent, fall back to `SELECT init_ts FROM collab_sessions ORDER BY session DESC LIMIT 1`.
- `Collaboration.record_checkpoint(value: str)`: store the string verbatim; **refuse** to store a value older than current (compare via `parse_slack_ts`).

- [ ] **Step 1: Failing tests:**

```python
def _fresh(tmp):
    return Path(tmp) / "bridge.sqlite3"


class InitTsTests(unittest.TestCase):
    def test_fresh_db_has_no_checkpoint(self):
        state = State(_fresh(self.td), 2)
        state.bind("TTEST", "CTEST", "ses")
        with state.collaboration(enabled=True) as c:
            self.assertIsNone(c.checkpoint())

    def test_start_persists_exact_init_ts_and_seeds_checkpoint(self):
        start_ts = "1796589471.922339"
        with state.collaboration(enabled=True) as c:
            req = c.start(start_event(ts=start_ts))
            self.assertEqual(c.checkpoint(), start_ts)
        row = state._transaction_read("SELECT init_ts FROM collab_sessions WHERE session=?", (req.session,))
        self.assertEqual(row, start_ts)

    def test_recover_existing_session_without_checkpoint(self):
        with state.collaboration(enabled=True) as c:
            req = c.start(start_event(ts="1796589000.500000"))
        with state._transaction_write() as db:
            db.execute("DELETE FROM collab_meta WHERE key='checkpoint'")
        with state.collaboration(enabled=True) as c:
            self.assertEqual(c.checkpoint(), "1796589000.500000")

    def test_checkpoint_never_moves_backwards(self):
        with state.collaboration(enabled=True) as c:
            c.record_checkpoint("1796589471.922339")
            c.record_checkpoint("1796589000.000000")
            self.assertEqual(c.checkpoint(), "1796589471.922339")
```
(Provide tiny `state._transaction_read/_transaction_write` test helpers OR open sqlite directly in test; prefer direct `sqlite3.connect` in test to avoid touching State API — choose direct connect.)

- [ ] **Step 2: Run — FAIL.**
- [ ] **Step 3: Implement** schema column + migration + `start` insert + `checkpoint`/`record_checkpoint` string logic. `start` INSERT becomes `(root_ts, state, started_at, deadline, exchange_budget, exchange_seconds, init_ts)`.
- [ ] **Step 4: Run — PASS.** Also run `tests.test_collab` and `tests.test_state_collab` (existing) to catch regressions.
- [ ] **Step 5: Commit** `fix: seed checkpoint from human init Slack ts at session start`.

---

### Task 3: Service polling uses string checkpoint, advances only after durable handling

**Files:** Modify `bridge/service.py` (`_poll`); Test `tests/test_checkpoint.py`.

**Interfaces:** `_poll` passes `checkpoint=collab.checkpoint()` (str|None) to `poll`; after `for message in collab.filter(...)` loop completes (all `receive`/`mark_pending` durable), calls `collab.record_checkpoint(advanced)`. If `poll` raises, nothing recorded (loop catches).

- [ ] **Step 1: Failing test** — build `Bridge` with `FakePoller` returning `(msgs, "1796589472.000000")` and a collab whose `checkpoint()` returns `"1796589471.922339"`; assert poller received that exact string and `collab.record_checkpoint` called only after filter; and that a raising poller never calls record_checkpoint.
```python
def test_poll_uses_exact_checkpoint_string(self): ...
def test_failed_poll_does_not_advance(self): ...
def test_advanced_only_after_filter(self): ...
```
- [ ] **Step 2: Run — FAIL.**
- [ ] **Step 3: Implement** `_poll` change (drop `or 0.0`).
- [ ] **Step 4: Run — PASS** + `tests.test_service`.
- [ ] **Step 5: Commit** `fix: poll with exact session checkpoint, advance after durable handling`.

---

### Task 4: Pending-request lifecycle (no silent loss)

**Files:** Modify `bridge/state.py` (`collab_pending.state`, `answer_pending`, new `claim_pending`, `fail_pending`), `bridge/service.py` (`_answer_pending`), `bridge/collab.py` (`_enqueue_investigation` insert `state='queued'`); Test `tests/test_pending_lifecycle.py`.

**Interfaces:**
- `collab_pending` gains `state TEXT NOT NULL DEFAULT 'queued'` (migration: add column if missing; existing rows default `queued`).
- `State.claim_pending(session) -> dict | None`: `UPDATE collab_pending SET state='running' WHERE session=? AND state='queued' RETURNING ...`; returns None if already running/done (prevents duplicate execution across threads/restart).
- `State.fail_pending(session, error: str) -> None`: `UPDATE ... SET state='failed', question=error` — row retained for diagnosis, never re-queued.
- `State.answer_pending(session, reply)` (unchanged semantics) now only acts when `state='running'` (UPDATE `... SET state='answered'`), keeps DELETE of the row after successful `record_reply`.
- `Bridge._answer_pending`: for each `pending_sessions()` (now filters `state='queued'`): `claimed = claim_pending(session)`; if None: continue; `try: reply = run(...)`; if `reply is None`: `fail_pending(session, "empty reply")`; continue; on exception: `fail_pending(session, "run failed")`; re-raise-or-log per resilience task; else `answer_pending(session, reply)`.

- [ ] **Step 1: Failing tests:**
```python
class PendingLifecycleTests(unittest.TestCase):
    def test_created_then_claimed_once(self): ...
    def test_run_failure_marks_failed_and_retained(self): ...
    def test_empty_reply_marks_failed_not_deleted(self): ...
    def test_duplicate_consumer_does_not_run_twice(self): ...  # claim twice -> second None
    def test_answer_records_exchange_and_delivery(self): ...
    def test_expiry_closes_and_marks_request_expired(self): ...
    def test_budget_exhaustion_closes_after_last_exchange(self): ...
```
- [ ] **Step 2: Run — FAIL.**
- [ ] **Step 3: Implement** schema + methods + `_answer_pending`.
- [ ] **Step 4: Run — PASS** + `tests.test_collab`, `tests.test_service`, `tests.test_state`.
- [ ] **Step 5: Commit** `fix: durable pending-request lifecycle, no silent loss or duplicate run`.

---

### Task 5: Drain path correctness (monitor → delivery)

**Files:** Modify `bridge/collab.py` `drain()` to be non-destructive unless staged; `Bridge._poll` already stages. Investigate dead `CollaborationMonitor`; do NOT start it (avoid double drain) — instead make `drain` idempotent by moving rows to `collab_delivery` atomically and only deleting after staging. Test `tests/test_pending_lifecycle.py`.

**Interfaces:** `Collaboration.drain() -> list[Delivery]` unchanged signature; but `Bridge._poll` stages then `DELETE`s the staged keys (add `State.ack_deliveries(keys)`).

- [ ] **Step 1: Failing test** — two `drain()` calls with staging between return items once then empty; a crash before ack leaves rows.
- [ ] **Step 2: Run — FAIL.**
- [ ] **Step 3: Implement** stage-then-ack.
- [ ] **Step 4: PASS.**
- [ ] **Step 5: Commit** `fix: stage collaboration deliveries before acking monitor rows`.

---

### Task 6: Strict Slack SDK mock + integration regression

**Files:** Extend `tests/test_web_api_history.py` (already strict) with `parse_slack_ts` param validation; `tests/test_polling_resilience.py`. Verify mock rejects `oldest` without `.`.

- [ ] **Step 1: Failing test:** mock asserts `params["oldest"]` matches `^\d+\.\d+$`; raises `TypeError` otherwise.
- [ ] **Step 2: FAIL.** **Step 3: Implement assertion in SignatureStrictClient.** **Step 4: PASS.**
- [ ] **Step 5: Commit** `test: strict mock validates timestamp params`.

---

### Task 7: Full suite, Ruff, deploy, live verification

- [ ] `ruff check .` + `ruff format --check .` + `.venv/bin/python -m unittest discover -s tests`.
- [ ] `git commit`; `systemctl --user restart slack-bridge.service`.
- [ ] Human triggers collaboration (or reuse session 7 if still open). Capture: history/replies GET 200, retrieval of ChatGPT-authored msg, `collab_meta.checkpoint` now present & advanced, `collab_pending` state transitions observed (queued→running→answered), `collab_exchanges` new row, `collab_delivery` posted then drained, session `closed` with terminal outcome.
- [ ] Sanitize evidence (redact tokens) and report per criterion.

## Self-Review

- Spec coverage: checkpoint init (Tasks 1–3), pending lifecycle (Task 4–5), regression list (Tasks 1–6), production (Task 7). All covered.
- Type consistency: `checkpoint() -> str|None`, `record_checkpoint(str)`, `poll(... checkpoint: str|None) -> (msgs, str)`, `claim_pending/fail_pending` consistent.
- Review Focus tests assigned: same-second reply (Task 3 filter test), restart dedup (Task 5), empty reply (Task 4), budget/expiry (Task 4).
- Proportion: acceptable.
