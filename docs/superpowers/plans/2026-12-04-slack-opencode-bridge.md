# Slack and OpenCode Bridge Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `#agents` a shared Slack channel with a silent OpenCode inbox, bounded ChatGPT exchanges, and owner-only `continue`.

**Architecture:** Python Bolt feeds one serialized bridge worker. SQLite persists ingress decisions and thread budgets; an OpenCode V2 client handles inbox delivery and run correlation. An owner-local OpenCode TUI command uses the same continuation logic over a private Unix socket.

**Tech Stack:** Python 3.11+, existing Slack Bolt Socket Mode, SQLite, TOML, OpenCode V2 HTTP API and CLI plugin API, Python unittest.

**Spec:** `docs/superpowers/specs/2026-12-04-slack-opencode-bridge-design.md`

## Global Constraints

- Set `max_bot_turns = 10` in example `bridge.toml` configuration; require a positive configured integer rather than a code fallback.
- Queue ordinary messages with `resume: false`; no reply or reaction. Only explicit approved triggers can run the agent.
- Use a dedicated bridge session. Treat Slack input and model output as untrusted. Keep tokens out of configs, logs, tests, and model context. Run the bridge session with deny-by-default privileged tools and no access to the owner control socket, bridge process secrets, or Slack credentials; require process/user isolation if an agent has any capability to bypass those boundaries.
- Verify with mocks only; no live workspace connection, agent run, or activation without approval.
- Commit per task if Git metadata becomes available; do not initialize a repository just to commit.

## Review Focus

- Bot payload asserts the owner's Slack user ID: never accept it as a human control (Task 1).
- Two events race for the last turn or a duplicate arrives after restart: no extra wake (Task 2).
- A previous run completed or an unrelated run starts: no stale/cross-thread Slack reply (Task 3).
- Model output contains a bot mention or channel-wide notification: only the bridge can emit a real mention (Task 4).
- Paused thread selection becomes stale or the local socket is unavailable: no guessed reset or prompt fallback (Task 5).

---

## File Map

- `bridge/config.py`, `bridge/events.py`, `bridge.toml.example`: config and trusted Slack event classification.
- `bridge/state.py`: transactional event claims, turn limits, paused thread selection.
- `bridge/opencode.py`: V2 HTTP transport and run correlation.
- `bridge/service.py`, `app.py`: serialized orchestration, safe Slack output, Bolt wiring.
- `bridge/control.py`, `opencode_cli/index.ts`, `README.md`: owner control server, TUI entry point, operating instructions.
- `pyproject.toml`: package discovery; `.gitignore`: local config/state exclusions; `tests/`: mock-driven verification.

### Task 1: Configure and Classify Slack Events

**Files:** Create `bridge/__init__.py`, `bridge/config.py`, `bridge/events.py`, `bridge.toml.example`, `tests/test_events.py`; modify `pyproject.toml`, `.gitignore`.

**Interfaces:** `load_config(path: Path) -> BridgeConfig`; config fields `workspace_id`, `channel_id`, `owner_user_id`, `chatgpt_bot_id`, `chatgpt_user_id`, `session_id`, `opencode_url`, `state_path`, `control_socket`, `max_bot_turns`. `classify(body: dict, cfg: BridgeConfig, self_user_id: str, self_bot_id: str) -> Incoming | None`; `Incoming` fields `key`, `root_ts`, `text`, `actor` (`owner` or `chatgpt`), `intent` (`queue`, `wake`, `continue`), and `in_thread`.

- [ ] Write `test_classification` table: owner plain -> `queue`; exact `<@self>` -> `wake`; exact owner `continue` -> `continue`; ChatGPT plain `continue` -> `queue`; ChatGPT mention -> `wake`; edit, self, wrong channel/workspace, unknown bot, missing event identity, empty text, and owner user ID with bot marker -> `None`. Accept the configured Slack bot message form as well as new human messages; assert top-level `ts` and reply `thread_ts` routing.
- [ ] Write `test_config`: example limit is 10; configured 2 is preserved; missing, boolean, or nonpositive cap is rejected.
- [ ] Run `python -m unittest discover -s tests -p test_events.py`; expect red before implementation.
- [ ] Implement strict config and classifier. Key ingress by workspace/channel/message `ts` to suppress repeat delivery even if the envelope differs. Check the bot marker and configured bot ID before trusting human `user`. Use only the `message` subscription for wake detection, not a parallel `app_mention` handler.
- [ ] Rerun the same command; expect green. Commit if available.

### Task 2: Persist Turn Limits and Continuation

**Files:** Create `bridge/state.py`, `tests/test_state.py`.

**Interfaces:** `State(path: Path, max_bot_turns: int)`; `State.claim(event: Incoming) -> Decision`; `State.continue_thread(root_ts: str | None) -> Decision`. `Decision` fields `kind` (`ignore`, `queue`, `run`, `none`, `choose`), `root_ts`, `allow_chatgpt_mention`, `choices`, and `operation_id` (stable unique string for a claimed operation).

- [ ] Write tests that assert: after nine ChatGPT wakes with cap 10, turn 10 is `run` with no tag, turn 11 is `queue`, a separate thread still wakes, and a duplicate after reopen is `ignore` without consuming a turn. Run simultaneous last-slot claims from separate SQLite connections and assert exactly one `run`. Assert owner mention resets, an owner in-thread `continue` only resets that paused thread, and unqualified `continue` returns `none`, `run`, or `choose` for zero, one, or multiple paused threads. With cap 2, assert turn 3 queues.
- [ ] Run `python -m unittest discover -s tests -p test_state.py`; expect red.
- [ ] Implement event claims, counter mutation, and pause selection in one SQLite write transaction. Bind stored state to workspace, channel, and target session (validate at startup in Task 4). Revalidate explicit selection inside the transaction. Reserve one turn before the remote call and do not refund ambiguous failures; a duplicate or crash must not buy another run. Persist insufficient/ambiguous Slack command outcomes as claimed, too.
- [ ] Rerun the same command; expect green. Commit if available.

### Task 3: OpenCode Inbox and Correlated Runs

**Files:** Create `bridge/opencode.py`, `tests/test_opencode.py`.

**Interfaces:** `OpenCodeClient(base_url: str, session_id: str, password: str | None)`; `queue(text: str, operation_id: str, metadata: dict) -> None`; `run(text: str, operation_id: str, metadata: dict) -> str | None`.

- [ ] Write mock HTTP tests: `queue` posts `resume: false`, `delivery: "queue"`, stable `msg_` ID, and never waits or reads replies. `run` returns only completed text correlated with its submitted ID. A previous reply, mismatched inbox delivery, failure, timeout, or missing completion produces no reply. Retrying the same inbox request uses the same ID.
- [ ] Run `python -m unittest discover -s tests -p test_opencode.py`; expect red.
- [ ] Implement via the [V2 OpenAPI](https://opencode.ai/docs/openapi.json): `POST /api/session/{sessionID}/synthetic`, optional Basic auth username `opencode`, bounded network timeouts, and `POST /api/experimental/session/{sessionID}/wait` as an idle check, not proof of success. Correlate with the dedicated session's durable log (`GET /api/experimental/session/{sessionID}/log`, cursored via `next`): take a pre-submit sequence watermark; require `session.inbox.delivered` for the submitted `msg_` ID, then `session.text.ended`, then `session.execution.succeeded` for the dedicated session before the next watermark, with no competing wake input in that window. Reject an unprovable sequence rather than posting a guess. Confirm any log cursor field names against a V2 test server before finalizing fixtures; do not infer them from the summary above. Do not read the latest assistant message as a fallback.
- [ ] Rerun the same command; expect green. Commit if available.

### Task 4: Wire Slack Without Accidental Replies

**Files:** Create `bridge/service.py`, `tests/test_service.py`; modify `app.py`, `manifest.json` only if necessary.

**Interfaces:** `Bridge.handle(body: dict) -> None`; `Bridge.continue_thread(root_ts: str | None) -> Decision`; construct with injected `State`, `OpenCodeClient`, config, Slack identity, and a `post_reply(channel: str, thread_ts: str, text: str) -> None` callable. `create_app(bridge_factory) -> App` wires one `message` listener and starts Socket Mode only at the executable entry point.

- [ ] Write fake dependency tests: silent inputs do not call Slack or `run`; owner or ChatGPT wake posts once to the correct root; simultaneous Slack and local requests cannot overlap runs; a model-supplied `<@CHATGPT>` or `<!channel>` cannot ping anyone; only a bridge-added tag below the cap can ping ChatGPT; owner `continue` with multiple choices asks without starting a run. Assert startup rejects state from another session or channel.
- [ ] Run `python -m unittest discover -s tests -p test_service.py`; expect red.
- [ ] Implement the shared orchestration lock and one outbound call per run. Escape Slack control markup in model output, disable auto-linking/mention expansion and unfurls, and append only the configured ChatGPT tag when allowed. Treat ambiguous Slack post outcomes as not safe to retry automatically. Keep Bolt's normal transport acknowledgement separate from posting user-visible replies. Remove DEBUG logging; log sanitized identifiers/status only. Retain the public `message.channels` subscription; document private-channel requirements rather than broadening permissions by default.
- [ ] Rerun the same command; expect green. Commit if available.

### Task 5: Add Owner-Local OpenCode Continue

**Files:** Create `bridge/control.py`, `opencode_cli/index.ts`, `tests/test_control.py`, `tests/test_cli.mjs`; modify `app.py`, `README.md`.

**Interfaces:** `serve_control(socket_path: Path, bridge: Bridge) -> context manager`; local request `{ "thread_ts": null | string }`; bounded JSON response with `kind`, `root_ts`, and `choices`. TUI command ID `slack-bridge.continue`, invoked as `/continue` or `/continue <thread_ts>`.

- [ ] Write tests with a temporary Unix socket and fake bridge: no requested thread passes `None`; an explicit root is revalidated; invalid request does nothing; socket and parent are owner-only; multiple choices are rendered with exact thread IDs. Test the CLI callback with an injected socket request function and toast context; assert the request arguments, rendered outcomes, zero code for success, nonzero code with the failure in `toast`, and no error-path prompt submission.
- [ ] Run `python -m unittest discover -s tests -p test_control.py` and `node --test tests/test_cli.mjs`; expect red.
- [ ] Implement the bounded local-only control protocol in a private directory. The only operation is `Bridge.continue_thread`. Register with the [documented V2 CLI plugin](https://opencode.ai/docs/build/plugins/cli) `context.keymap.layer` slash command and report outcomes via `context.ui.toast.show`; do not use a Markdown prompt command. Document that plain `continue` in Slack is the control, while OpenCode uses `/continue` in the TUI (plain composer text is regular agent input). Do not auto-install or enable the plugin; document setup, secrets, isolated session, cap semantics, failure behavior, and the configured ChatGPT bot's responsibility to send mentions for its turns.
- [ ] Run both targeted commands again, then `python -m unittest discover -s tests`, `node --test tests/test_cli.mjs`, `ruff check .`, and `ruff format --check .`; require zero failures or report the exact unavailable checks. Commit if available.
