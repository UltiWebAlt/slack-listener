# Slack–OpenCode bridge

This Bolt for Python app connects one Slack channel to one dedicated OpenCode session. Ordinary channel text becomes silent OpenCode inbox input. Explicit mentions start bounded, threaded runs. The channel owner can resume a paused thread from Slack or from the OpenCode TUI, and can reach the agent by direct message.

## Enhancements over a plain bridge

Beyond relaying messages into OpenCode, the bridge adds:

- **Owner direct messages.** The owner can DM the bot instead of posting in the channel. A DM is treated as a wake: it runs the agent and replies in that DM. DMs from anyone else, and bot or `bot_message` DMs, are ignored. Delivery requires the `message.im` bot event and the `im:history` bot scope.
- **Per-session thread relay.** A long OpenCode reply (`> 1,500` characters) is forwarded into a Slack thread bound to the OpenCode session that produced it. Each session gets exactly one thread root, persisted so later replies reuse it. Links are immutable, one session per thread and one thread per session. This needs the `opencode_server` plugin and is on by default (`thread_relay = true`).
- **Two-way conversation in relayed threads.** An owner reply inside a relayed thread is submitted back to *that* session only, so follow-up discussion stays correlated with the session that opened the thread. The bridge answers in the same thread and deduplicates each reply so a reply is never relayed or submitted twice.
- **Failure visibility.** When queuing to OpenCode or running a request fails, the bridge posts a short notice in the originating thread instead of failing silently, and logs the exception to the journal and, when available, to syslog. Uncaught exceptions from the main and worker threads are logged too.
- **Message splitting.** Replies longer than a Slack message are split on line boundaries into Slack-sized parts so nothing is dropped at the API limit.

## Behavior

- Ordinary new text from the owner or the configured ChatGPT bot is queued to the dedicated session with `resume: false`. The bridge posts no reply and adds no reaction.
- An explicit `@OpenCode` mention from the owner or the configured ChatGPT bot starts a run. The bridge posts one reply in the originating Slack thread; a top-level mention starts its own thread.
- A direct message from the owner starts a run and replies in the DM. Non-owner, bot, and `bot_message` DMs are ignored.
- The bridge escapes Slack control markup in model output. Only the bridge can append the configured ChatGPT mention, and only while the thread still has a turn available.
- A plain composer message in OpenCode is ordinary agent input. It is not a control command.

## Setup

1. Create the Slack app from `manifest.json`, install it to the workspace, and invite it to the channel.
2. Copy the example configuration:

   ```sh
   cp bridge.toml.example bridge.toml
   ```

3. Replace every `replace-with-*` placeholder in `bridge.toml`. Set `service_file` to the OpenCode service discovery file, which supplies the server URL and credentials, and `session_id` to the dedicated session. Relative paths are resolved from the configuration file's directory.
4. Set the required secrets in the process environment. Use names only in documentation and configuration; never write values into `bridge.toml`, source, tests, or logs.
5. Start the OpenCode service and create the dedicated bridge session before starting the bridge.
6. Start the bridge with `.venv/bin/python app.py` or use the [systemd user unit](deploy/README.md).

### Thread relay configuration

Thread relay is controlled by `thread_relay` in `bridge.toml`. It defaults to `true`, so relay runs whenever the `opencode_server` plugin is loaded. Set `thread_relay = false` to opt out. When enabled, the bridge forwards long replies from non-bridge sessions into their Slack thread over the control socket. The `opencode_server` plugin must also be loaded in OpenCode with the socket option pointing at `control_socket`; see [OpenCode server plugin](#opencode-server-plugin).

### Manifest permissions

The shipped `manifest.json` requests the bot scopes and events the bridge needs, including `message.channels`, `message.im`, `app_mention`, and the `im:history` and `channels:history` scopes that drive channel and DM history polling. Re-install the app after changing the manifest so the added scopes and events take effect.

### Environment secrets

| Name | Purpose |
| --- | --- |
| `SLACK_BOT_TOKEN` | Bot OAuth token used by Bolt. |
| `SLACK_APP_TOKEN` | App-level token used by Socket Mode. |

Optional non-secret environment variables:

| Name | Purpose |
| --- | --- |
| `BRIDGE_CONFIG` | Path to the bridge configuration. Defaults to `bridge.toml`. |
| `SLACK_BRIDGE_CONTROL_SOCKET` | Socket path used by the OpenCode TUI plugin. Defaults to `.bridge/control.sock` relative to the TUI process. Set an absolute path when the bridge and TUI do not share a working directory. |

## Dedicated isolated session

Use a session created only for this bridge. Do not point the bridge at a coding session or a session used by another integration.

Slack input and model output are untrusted. Run the dedicated session with deny-by-default privileged tools. It must not be able to read the owner control socket, the bridge process environment or secrets, `bridge.toml`, the state database, or Slack credentials. If the agent has any capability that could bypass those boundaries, add process or user isolation around the bridge session.

The bridge, not the model, applies mentions and posts Slack replies. Do not give the model direct Slack access.

## Turn caps

`max_bot_turns` is a positive configured integer. The example sets it to `10`.

- Each ChatGPT-triggered OpenCode run spends one turn in its thread.
- On the last allowed turn, OpenCode may reply but the bridge does not append the ChatGPT mention.
- Further ChatGPT mentions in that thread are queued silently; they do not run the agent or post a reply.
- A new owner `@OpenCode` mention resets that thread's counter.
- Raising `max_bot_turns` does not unpause threads that are already paused. The pause is persisted when the last turn is claimed. Resume a paused thread with the owner `continue` control or the TUI `/continue` command, which grants a fresh configured budget.

## Continue control

Plain `continue` in Slack is the owner control. Send it as an exact message:

- Inside a thread, it targets that thread.
- At channel top level, or from OpenCode, it resumes automatically only when exactly one thread is paused.
- When several threads are paused, the bridge asks which one and lists the exact thread IDs. It does not guess.
- When no thread is paused, it reports that and starts no run.
- ChatGPT cannot issue this control. A plain `continue` from ChatGPT is ordinary inbox text.

In the OpenCode TUI, use `/continue` or `/continue <thread_ts>`. The slash command calls the local control socket and reports the result in a toast. It never submits a prompt. Plain text in the TUI composer remains ordinary agent input.

`/continue` without an argument follows the Slack rules above and asks when several threads are paused. `/continue <thread_ts>` is a deliberate explicit choice: it resumes that one paused thread even while others are paused, and fails if that thread is not paused. Slack deliberately cannot do this, because a thread ID typed as a Slack message would be queued as ordinary inbox text.

### Local control socket

The control server listens on `control_socket` from `bridge.toml`. It is a private Unix socket:

- The parent directory is created owner-only (`0700`).
- The socket is mode `0600`.
- A stale socket owned by the current user is replaced. A live socket, or any existing path that is not an owner-owned socket, is rejected.
- Requests and responses are bounded, and reads and writes have timeouts.
- The only operation is the same `continue_thread` path used by Slack.
- Malformed JSON, wrong types, extra keys, duplicate keys, oversized input, and implausible thread IDs do nothing and return a bounded error result.
- A bad client cannot crash the server.

The control server uses the same `Bridge` instance and orchestration lock as the Slack listener, so a local `/continue` and a Slack-triggered run cannot overlap.

### OpenCode TUI plugin

`opencode_cli/index.ts` is a local V2 TUI plugin. It registers command ID `slack-bridge.continue` with the `continue` slash command and reports outcomes through `context.ui.toast.show`. It is not installed or enabled automatically.

To use it, configure OpenCode to load the `opencode_cli` directory as a local TUI plugin, then set `SLACK_BRIDGE_CONTROL_SOCKET` if the socket is not at `.bridge/control.sock` relative to the TUI. The plugin has no package dependencies beyond the OpenCode plugin API.

If the socket is unavailable or the request fails, the command shows an error toast, returns a nonzero result from its handler, and does not fall back to a prompt.

### OpenCode server plugin

`opencode_server/index.ts` is a local OpenCode server plugin that forwards long session replies to Slack. It subscribes to `session.execution.succeeded`, reads the last completed assistant message, and, when it exceeds 1,500 characters, sends `{ session_id, message_id, text, title }` to the bridge over the control socket. It skips subagent sessions and sessions outside its own working directory, records the forwarded message ID so a reply is forwarded once, and truncates anything beyond about 39,000 characters before sending.

The plugin requires a `socket` option set to an absolute path, normally the same value as `control_socket`. Without a valid absolute path it logs a warning and disables itself. It has no package dependencies beyond the OpenCode plugin API.

### Thread relay

With `thread_relay = true` and the server plugin loaded, the bridge:

- Binds each OpenCode session to one immutable Slack thread root, persisted in the state database.
- Posts the first forwarded reply of a session as a top-level thread root, labeled with the session title and a short session suffix, and posts later replies of the same session into that thread.
- Splits forwarded text on line boundaries at about 3,900 characters per Slack message.
- Never forwards the dedicated bridge session itself.
- Treats an owner reply inside a relayed thread as input to that session only, answers in the same thread, and claims each relay once so replies are neither submitted nor forwarded twice.

Relay requires an absolute `socket` path for the plugin that matches `control_socket`. Setting `thread_relay = false`, or leaving no forward poster configured, disables forwarding.

## Failure behavior

- A run without a provable completion posts nothing to Slack.
- If queuing text to OpenCode fails, the bridge posts "The bridge could not queue this message to OpenCode." in the originating thread.
- If a run loses contact with OpenCode, the bridge posts "The bridge lost contact with OpenCode while running this request." in the thread.
- If a relayed-thread reply cannot reach OpenCode, the bridge posts "The bridge could not reach OpenCode for this reply." in that thread.
- Exceptions from bridge cycles, queue calls, runs, and relay calls are logged to the journal, mirrored to syslog as ERROR when `/dev/log` is available, and uncaught exceptions from the main and worker threads are logged.
- Replies longer than a Slack message are split into parts; a forwarded reply is truncated with a note when it exceeds the forward limit.
- An ambiguous Slack post is not retried automatically. If the post fails, the turn stays spent and the owner sees no Slack notice; the run is not repeated.
- `/continue` from the TUI times out after a few seconds. If another run holds the orchestration lock, the command starts nothing and the toast says so; retry once the run finishes. A timeout is not proof that nothing happened: the command may have already passed the lock, so check the thread before retrying.
- A paused thread selection is never guessed. Multiple candidates are listed by exact thread ID.
- Invalid local control requests do nothing.
- If the control socket cannot be created safely, the bridge does not start the control server.

## Private channels

The manifest keeps the public `message.channels` subscription and does not request private-channel access by default. To use a private channel, invite the app, then add the `groups:history` bot scope and the `message.groups` bot event in the Slack app configuration. Do not broaden the default manifest permissions unless you intend to use a private channel.

## ChatGPT bot

In ordinary bridge mode, the configured ChatGPT app must mention the bridge bot to start a run. The bridge identifies incoming ChatGPT messages by `chatgpt_app_id` and uses `chatgpt_user_id` for outbound mentions.

## Diagnostic collaboration

A human owner starts a collaboration with a top-level Slack message beginning `collab start` and naming the diagnostic scope. The bridge binds the collaboration to the authenticated Slack actor, workspace, channel, root thread and expiry. Every request carries a session number and a 16-character lowercase hexadecimal correlation ID. ChatGPT must reply in the same thread and include both identifiers from the single outstanding request.

The response must use this exact header order, with no text before the first line:

```text
collab answer
session: <session number>
correlation: <correlation ID>
body:
<findings within the authorized scope>
```

For an intentional termination, use `collab terminate` as the first line and keep the same session and correlation headers. The bridge rejects missing, malformed, mismatched, duplicate, stale or expired identifiers, responses outside the authorized scope, and responses that exceed the remaining exchange budget. Do not reuse identifiers from earlier exchanges. Each new request supplies a new correlation ID. Reply only to envelopes where `opencode_collab` is `request`. The complete request message, including the configured ChatGPT mention and one fenced JSON envelope, is limited to 1,500 characters by default. Set `collab_message_limit` to a lower value if needed. The envelope includes session, correlation, authorized scope, exchange number, budget, expiry and the diagnostic body.

The production bridge fails closed while no verified restricted executor is wired. An owner start receives a notice that restricted execution is unavailable, and the bridge creates no collaboration session or OpenCode run. With `collab_enabled = true`, ChatGPT replies stay on the collaboration path and ordinary bridge replies omit the automatic ChatGPT mention. The installed OpenCode API accepts session permission rules, but the bridge requires verified enforcement across built-in tools, plugins and subagents before wiring an executor. A restricted executor must create a standalone OpenCode session for each collaboration. The bridge persists a unique binding and serializes runs within that session.

The deterministic executor accepts the following task forms. Each must occupy one line. Do not add a Slack mention; the bridge tags ChatGPT after the read succeeds.

- `collab start Lens trace <32 lowercase hexadecimal characters>` reads the span count for one trace using `GET /v1/traces/{id}` on loopback port 4318. The report contains the requested ID and the validated count.
- `collab start LiteLLM models` reads `GET /v1/models` on loopback port 4000 and reports the number of visible entries.
- `collab start LiteLLM coding-router 2026-12-09T17:11Z 60m` compares the 60 minutes on either side of the given UTC cutover (1–120 minutes per side). It reads `GET /spend/logs/v2` on loopback port 4000 using a separate `BRIDGE_LITELLM_USAGE_TOKEN` restricted to that endpoint. The Slack request includes aggregates only and does not read Lens.

Findings must be relayed verbatim up to the 1,500-character message limit. That limit fits one `LiteLLM models` finding, or one `coding-router` report with exact thresholds and configuration fingerprints. Longer findings are truncated.

For a follow-up read, use the corresponding task without `collab start` as the answer body. The executor checks the operation against the original scope. Credentials are supplied explicitly by trusted host code, and response bodies are size-limited and reduced to validated counts. The executor creates an empty standalone OpenCode session for the binding and performs the reads in bridge code without submitting prompts or invoking OpenCode tools. SQLite holds the exact task, exchange history, and binding.

The tested OpenCode server accepted a direct shell request for a disposable session configured with deny-all and explicit shell and write denials. Production startup leaves the executor unwired. To run the fixture-only transport acceptance test, use `.venv/bin/python -m unittest tests.test_collab_acceptance`.

### Live transport acceptance

From the configured human owner’s Slack account, post `collab test` as a top-level message in `#agents`. The bridge starts a five-minute session with one exchange and mentions the configured ChatGPT automation in the thread. The request contains a synthetic Lens trace ID, a fixture span count and a question answerable from that data. The command takes no arguments and works with production diagnostic execution disabled.

The bridge accepts the correlated answer only through Slack thread history. It stores the response and closes the session in one transaction, then posts a terminal envelope containing `reason: transport test passed` and the original correlation ID. The journal records the session number and root thread at startup of the test, the request delivery, receipt through polling and terminal delivery. The existing Slack app needs channel history access for `conversations.replies`.

On December 6, 2026, the live test passed on deployment `1c1ec23`. Session 15 used correlation `0d086ae079d93cb7` and completed one of one exchanges in about 65 seconds. SQLite recorded one answered request, one exchange and one terminal record with `transport test passed`. The journal confirmed request delivery, a polled reply and terminal delivery. SQLite integrity and foreign-key checks passed. The closed session had no pending rows, execution binding, queued delivery or polling target. ChatGPT independently verified the Slack thread and automation execution, with no duplicate response observed.

## Development

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Run the tests and checks:

```sh
.venv/bin/python -m unittest discover -s tests
node --test tests/test_cli.mjs
ruff check .
ruff format --check .
```

The plugin and relay behavior are covered by `tests/test_thread_relay.py`; the TUI control plugin is covered by `tests/test_cli.mjs`. The `opencode_server` relay plugin is exercised through the relay tests and the Slack flow rather than a dedicated Node test.

## Resources

- [Slack API documentation](https://docs.slack.dev)
- [Bolt for Python documentation](https://docs.slack.dev/tools/bolt-python/)
- [OpenCode plugin documentation](https://opencode.ai/docs/build/plugins/cli)
