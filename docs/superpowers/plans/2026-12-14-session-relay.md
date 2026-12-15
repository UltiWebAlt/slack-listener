# Session Relay — Portable Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Relay every top-level OpenCode session's output into Slack from the bridge itself, over the OpenCode HTTP API, with no plugin and no `opencode.jsonc` edit, and make the bridge installable and runnable without systemd.

**Architecture:** The bridge already holds an `OpenCodeClient` bound to `config.session_id` and a worker loop that runs `_cycle()` every `polling_interval_seconds`. Add two reads — `sessions()` (`GET /api/session`) and `last_assistant_message()` — and a `_relay_sessions()` step in `_cycle()` that lists top-level sessions, reads the last completed assistant message of any session whose `time.updated` advanced, and posts it into a per-session Slack thread tracked in existing `state` metadata (`slack_session:` / `slack_link:` / `slack_forward:`). Delete `opencode_server/`, the `thread_relay` flag, `post_forward`/`forward`/`_post_relay_answer`/`_claim_transcript`, the control-socket forward request, and the plugin entry in `~/.config/opencode/opencode.jsonc`. Add a `[project.scripts]` entry so `pip install .` yields a `slack-bridge` command, and document login-agnostic running (foreground, `nohup`, launchd, Windows) alongside the existing systemd unit.

**Tech Stack:** Python 3.11+, `unittest`, SQLite (`bridge/state.py`), OpenCode HTTP API (`GET /api/session`, `GET /api/session/{id}/context`), Slack Bolt, setuptools.

**Spec:** This plan is the spec; the design was agreed in conversation (relay all top-level sessions over HTTP, reuse the existing poll interval, delete the plugin, make it installable and portable).

## Global Constraints

- Relay logic must use only the OpenCode HTTP API and the service-discovery file; no plugin, no Unix socket, no shared working directory, no `opencode.jsonc` dependency.
- Relay every top-level session (`parentID is None`) except the bridge's own `config.session_id`.
- Use the existing `polling_interval_seconds`; add no new config key for relay.
- Each OpenCode message is posted at most once; dedupe by `(session_id, message_id)`.
- Relay every completed assistant reply, regardless of length; there is no minimum size.
- Each session maps to one long-lived Slack thread root, reused for every later reply of that session; the first relayed reply creates the root labeled `OpenCode: <title> [<last 8 of session id>]`. No idle-gap logic and no new thread on resume.
- Escape Slack markup with `_escape_slack_markup`; split with `split_slack_text`.
- An owner reply inside a relayed thread goes back to that thread's session only.
- A session whose last message is not `idle` with `outcome == "succeeded"` is skipped silently.
- No absolute `/home/...` or machine-specific paths in tracked files.
- No printing or logging of credentials from `service.json`.
- Repo style: snake_case files, no code comments, `unittest`.

## Review Focus

- A brand-new session with no assistant message yet: skipped, no Slack thread created.
- A session that errors (`outcome != "succeeded"`): its failed output is not posted.
- A short assistant reply (well under any length threshold): still relayed, since there is no minimum size.
- The same message read across two cycles: exactly one Slack post.
- The bridge's own session: never relayed, so `@OpenCode` replies are not double-posted.
- Long text over the Slack limit: split on newlines, nothing truncated.
- `pip install .` on a clean checkout: `slack-bridge` command exists and starts the app with `BRIDGE_CONFIG` set.

---

### Task 1: Read sessions from OpenCode

**Files:**
- Modify: `bridge/opencode.py`
- Test: `tests/test_opencode.py`

**Interfaces:**
- Consumes: `OpenCodeClient._read_json(path, error)` (returns `object`, validates the JSON envelope).
- Produces: `OpenCodeClient.sessions() -> list[dict]` returning the `data` list from `GET /api/session`; raises `OpenCodeError` on a non-list or non-dict element.

- [ ] **Step 1: Write the failing test**

Add to `tests/test_opencode.py`: a transport returning `{"data": [{"id": "ses_x"}]}` for `GET /api/session` yields `[{"id": "ses_x"}]`; `{"data": {}}` raises `OpenCodeError`; `{"data": [1]}` raises `OpenCodeError`.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m unittest tests.test_opencode -v`
Expected: FAIL — `OpenCodeClient` has no `sessions`.

- [ ] **Step 3: Implement `sessions()` in `bridge/opencode.py`**

```python
def sessions(self) -> list[dict]:
    data = self._read_json(self._sessions, "Invalid OpenCode session list response")
    if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
        raise OpenCodeError("Invalid OpenCode session list response")
    return data
```

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m unittest tests.test_opencode -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add bridge/opencode.py tests/test_opencode.py
git commit -m "feat(opencode): list sessions for relay"
```

---

### Task 2: Extract the last completed assistant message

**Files:**
- Modify: `bridge/service.py`
- Test: `tests/test_thread_relay.py`

**Interfaces:**
- Consumes: `OpenCodeClient.context(session_id) -> list[dict]`; messages have `type`, optional `id`, `outcome`, and `content` (list of parts with `type`/`text`).
- Produces: module-level `last_assistant_message(context: list[dict]) -> tuple[str, str] | None` returning `(message_id, text)`, or `None` when the last message is not `idle`/`succeeded` or there is no non-empty assistant text.

- [ ] **Step 1: Write the failing test**

Add cases to `tests/test_thread_relay.py`: context ending `{"type": "idle", "outcome": "succeeded"}` after an assistant message with text → `(id, text)`; ending `{"type": "idle", "outcome": "failed"}` → `None`; no assistant text → `None`; two assistant messages → the most recent.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m unittest tests.test_thread_relay -v`
Expected: FAIL — `last_assistant_message` undefined.

- [ ] **Step 3: Implement `last_assistant_message` in `bridge/service.py`**

Return `None` unless `context[-1]` has `type == "idle"` and `outcome == "succeeded"`; walk `context[-2::-1]` for the first `type == "assistant"` with a non-empty join of its `text` parts, joining text parts with `"\n"`.

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m unittest tests.test_thread_relay -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add bridge/service.py tests/test_thread_relay.py
git commit -m "feat(bridge): read the last completed assistant message"
```

---

### Task 3: Relay sessions in the worker cycle

**Files:**
- Modify: `bridge/service.py`
- Test: `tests/test_thread_relay.py`

**Interfaces:**
- Consumes: `OpenCodeClient.sessions()`, `OpenCodeClient.context()`, `last_assistant_message`, `State.session_thread`, `State.claim_relay`, `State.link_session`, `_post(channel, thread_ts, text)`, `split_slack_text`.
- Produces: `Bridge._relay_sessions() -> None` (first step of `_cycle()`); `Bridge._relay_one(session: dict) -> None`.

- [ ] **Step 1: Write the failing test**

Add to `tests/test_thread_relay.py` with a fake client whose `sessions()` returns two top-level sessions plus the bridge's own and a subagent: a new top-level session posts a root `OpenCode: <title> [<suffix>]` then the text and links it; a **short** reply (e.g. `"ok"`) is still relayed; a repeat cycle posts nothing; the bridge's own `session_id` and any `parentID` are never relayed; a failed-outcome session posts nothing; a second reply from the same session posts under the **same** root; a second changed session posts under its own root.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m unittest tests.test_thread_relay -v`
Expected: FAIL — no relay.

- [ ] **Step 3: Implement relay in `bridge/service.py`**

`_relay_sessions` reads `self._client.sessions()`, skips `session.get("parentID")` and `session.get("id") == self._config.session_id`, and calls `_relay_one`. `_relay_one` reads `context`, gets `last_assistant_message`, returns on `None` or when the `slack_forward:{id}:{msg}` key exists, uses the existing `session_thread(id)` root or posts a new labeled root, posts the split text under the root, then `link_session`. There is no length check: short replies are posted like any other. Catch `OpenCodeError` around the listing and log without raising. Call `self._relay_sessions()` at the top of `_cycle()`.

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m unittest tests.test_thread_relay -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add bridge/service.py tests/test_thread_relay.py
git commit -m "feat(bridge): relay every session's replies into Slack"
```

---

### Task 4: Owner replies in a relayed thread reach that session

**Files:**
- Modify: `bridge/service.py`
- Test: `tests/test_thread_relay.py`

**Interfaces:**
- Consumes: `State.linked_session(root_ts)`, `OpenCodeClient.reply(session_id, text, operation_id, metadata)`.
- Produces: `Bridge._reply_in_linked_thread(event: Incoming) -> bool` driven purely by state written in Task 3.

- [ ] **Step 1: Write the failing test**

Add: an owner message in a linked thread calls `client.reply` with that session, not the bridge session; a non-owner or non-event message is ignored (`True`, no reply call); an unlinked thread returns `False`.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m unittest tests.test_thread_relay -v`
Expected: FAIL — the current `_reply_in_linked_thread` returns `False` when `post_forward` is `None`.

- [ ] **Step 3: Implement**

Remove the `self._post_forward is None` early return so `_reply_in_linked_thread` is driven only by `self._state.linked_session`. Keep `_ingest` calling it before the main lock.

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m unittest tests.test_thread_relay -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add bridge/service.py tests/test_thread_relay.py
git commit -m "feat(bridge): relay owner replies back to their session"
```

---

### Task 5: Delete the plugin, flag, socket forward, and its OpenCode config entry

**Files:**
- Delete: `opencode_server/`
- Modify: `bridge/config.py`, `bridge/service.py`, `bridge/control.py`, `app.py`, `bridge.toml.example`, `README.md`, `~/.config/opencode/opencode.jsonc`
- Test: `tests/test_thread_relay.py`, `tests/test_cli.mjs` (only if it imports `opencode_server`)

**Interfaces:**
- Produces: `Bridge` no longer takes `post_forward`; `BridgeConfig` has no `thread_relay`; `control.py` accepts only `{"thread_ts"}`; `opencode.jsonc` has no `slack-listener/opencode_server` plugin entry.

**Risk:** `opencode_server` is loaded by the live config (`~/.config/opencode/opencode.jsonc`, the `plugins` array entry with `"package": ".../slack-listener/opencode_server"` and its preceding comment). Deleting the directory without removing that entry breaks OpenCode startup. Remove the entry in the same commit.

- [ ] **Step 1: Write the failing test**

Replace `RelayConfigTests` with `test_config_has_no_thread_relay`, asserting `load_config` succeeds and `BridgeConfig` has no `thread_relay` attribute.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m unittest tests.test_thread_relay -v`
Expected: FAIL — `thread_relay` still exists.

- [ ] **Step 3: Implement**

Remove `thread_relay` from `BridgeConfig` and `load_config`; remove `post_forward`, `forward`, `_post_relay_answer`, `thread_forward`, `_forward_lock`; remove the `Forward` dataclass and the `text`/`session_id`/`message_id` branch in `control.py`; remove `thread_relay` from `bridge.toml.example`; delete `opencode_server/`; rewrite the README relay sections for the automatic poller; delete the `opencode_server` object and its comment from `plugins` in `~/.config/opencode/opencode.jsonc`.

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m unittest discover -s tests && node --test tests/test_cli.mjs`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "refactor: drop the relay plugin, flag, and socket forward path"
```

---

### Task 6: Make the bridge installable

**Files:**
- Modify: `pyproject.toml`, `app.py` (confirm `main` is importable), `README.md`
- Test: `tests/test_packaging.py` (new)

**Interfaces:**
- Produces: a `slack-bridge` console script pointing at `app:main`.

- [ ] **Step 1: Write the failing test**

Add `tests/test_packaging.py` that reads `pyproject.toml`, asserts `[project.scripts]` has `slack-bridge = "app:main"`, and asserts `.venv/bin/slack-bridge` (or the console-script module resolution) resolves to `app.main` without importing the app's runtime dependencies at collection time.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m unittest tests.test_packaging -v`
Expected: FAIL — no `[project.scripts]`.

- [ ] **Step 3: Implement**

Add to `pyproject.toml`:

```toml
[project.scripts]
slack-bridge = "app:main"
```

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m unittest tests.test_packaging -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add pyproject.toml tests/test_packaging.py
git commit -m "feat(packaging): add the slack-bridge console script"
```

---

### Task 7: Document portable, non-systemd running

**Files:**
- Modify: `README.md`, `deploy/README.md`
- Create: `deploy/launchd.plist.example`

**Interfaces:** none (documentation and an example plist).

- [ ] **Step 1: Write the docs**

In `README.md`, add a "Running the bridge" section that states the bridge is a long-lived process and shows: `pip install .` then `BRIDGE_CONFIG=/path/to/bridge.toml slack-bridge`; a `nohup`/tmux foreground fallback; a pointer to `deploy/` for systemd (Linux) and launchd (macOS, `deploy/launchd.plist.example`) and a Windows Task Scheduler note. Replace absolute `/home/...` paths in `deploy/` with `~` or placeholders.

- [ ] **Step 2: Verify the docs are portable**

Run: `rg -n '/home/[a-z]' README.md deploy/ || echo "no absolute home paths"`
Expected: `no absolute home paths`

- [ ] **Step 3: Commit**

```bash
git add README.md deploy/
git commit -m "docs: document portable and non-systemd running"
```

---

### Task 8: Full verification and live restart

**Files:** none

- [ ] **Step 1: Run the suite and checks**

Run: `.venv/bin/python -m unittest discover -s tests && node --test tests/test_cli.mjs && ruff check . && ruff format --check .`
Expected: all pass.

- [ ] **Step 2: Rebuild the environment so the console script exists**

Run: `.venv/bin/pip install -e . && command -v slack-bridge || ls .venv/bin/slack-bridge`
Expected: the console script is present.

- [ ] **Step 3: Restart the service and confirm a clean start**

Run: `systemctl --user restart slack-bridge.service && sleep 3 && journalctl --user -u slack-bridge.service --since "-15s" --no-pager -o cat`
Expected: `Bolt app is running!`, no traceback, no `thread_relay` or plugin references.

- [ ] **Step 4: Commit any formatting fixes**

```bash
git add -A && git commit -m "chore: formatting after relay simplification"
```
