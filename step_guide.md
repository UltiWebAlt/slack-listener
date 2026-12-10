# Step‑by‑step guide to running the Slack ↔ OpenCode bridge

## Overview

- The bridge is the Bolt for Python app in `app.py`. It runs as the systemd user service `slack-bridge.service`, connects to Slack over Socket Mode, forwards `#agents` traffic to one pinned OpenCode session, and posts each run's reply back to the originating thread.
- The bridge does not start or manage the OpenCode server. It discovers the running shared service from `~/.local/state/opencode/service.json` on startup and follows it whenever the file moves to a new port.
- One channel, one session. `session_id` in `bridge.toml` pins the target session; it must already exist. Full behavior rules (silent queuing, mention runs, turn caps, `continue` control) are in `README.md`.

## 1. Prerequisites

- The Slack app from `manifest.json` is installed, the bot is in `#agents`, and the service unit supplies `SLACK_BOT_TOKEN` and `SLACK_APP_TOKEN`.
- The shared OpenCode server is running, so `~/.local/state/opencode/service.json` exists and is readable.
- `.bridge/bridge.toml` contains real Slack IDs and the pinned `session_id` (see `bridge.toml.example` for the placeholders).

## 2. Start, stop, and check the service

```sh
systemctl --user start slack-bridge.service
systemctl --user restart slack-bridge.service
systemctl --user stop slack-bridge.service
systemctl --user status slack-bridge.service
journalctl --user -u slack-bridge.service -f
```

A healthy start logs, in order:

```
INFO:bridge.resilient:discovered OpenCode service at http://127.0.0.1:<port>
INFO:__main__:verified OpenCode session <session_id>
INFO:slack_bolt.App:⚡️ Bolt app is running!
```

The `verified OpenCode session` line appears only after the session check succeeds, so a missing session or an unreachable server fails startup instead of running half‑configured.

Errors are also written to syslog with the `slack-bridge` tag, so they survive a journal gap. Read them with `journalctl --user -t slack-bridge` or `journalctl --user -t "slack-bridge[<pid>]"`.

## 3. End‑to‑end test

1. In `#agents`, post a mention such as `@OpenCode end-to-end test — reply in this thread with "bridge test passed"`.
2. Wait for the bot's thread reply. A mention run may take up to the 300 second run deadline when the session is busy or the model is slow.
3. Confirm the round trip in the journal:

   ```
   INFO:bridge.service:posted Slack reply for thread <thread_ts>
   ```

A plain message without a mention is queued silently instead of running and logs `INFO:bridge.service:queued Slack text for thread <thread_ts>`.

## 4. Resume a paused thread

- Slack: send exactly `continue`. Inside a thread it targets that thread; at top level it works only while exactly one thread is paused, otherwise the bridge names the paused threads and does nothing.
- Local socket: send one JSON request and read one JSON response.

  ```sh
  echo '{"thread_ts": null}' | socat - UNIX-CONNECT:.bridge/control.sock
  ```

- OpenCode TUI: `/continue` through the plugin in `opencode_cli/` when it is enabled.

## 5. Change the pinned session

1. `systemctl --user stop slack-bridge.service`
2. Edit `session_id` in `.bridge/bridge.toml`.
3. Delete `.bridge/state.db`. The state database is bound to the workspace, channel, and session, and stale state makes the bridge reject the new session.
4. Start the service and confirm the `verified OpenCode session` line shows the new ID.

## 6. Check session cost

The bridge contains no cost‑budget logic. Read the session's `cost` from the API:

```sh
URL=$(python -c "import json;print(json.load(open('$HOME/.local/state/opencode/service.json'))['url'])")
PW=$(python -c "import json;print(json.load(open('$HOME/.local/state/opencode/service.json'))['password'])")
curl -su "opencode:$PW" "$URL/api/session/<session_id>" | python -m json.tool
```

Keep token values out of shell history and logs; the commands above read them from the service file at runtime.

## 7. Development checks

```sh
.venv/bin/python -m unittest discover -s tests
ruff check .
ruff format --check .
```

## Troubleshooting

- `Unhandled request (app_mention)` in the journal: the running build predates the mention listener. `bridge/service.py` now registers both `message` and `app_mention` listeners; restart the service on current code.
- `OpenCode run failed for msg_…` with `OpenCode HTTP request failed`: the event stream or request transport broke mid‑run. The run is abandoned without a reply, and the Slack text stays queued in the session inbox; delete it with the API or rerun the mention once the service is healthy.
- `OpenCode run produced no reply for thread <ts>`: the run ended without reply text within the 300 second deadline, failed, or the reply was only whitespace. Check the session's messages and the surrounding journal lines.
- A mention sent while the session is already working is queued and answered after the current run finishes; work completed before the mention is delivered does not abort the run.
- `OpenCode service relocated to …` is normal: the shared service restarted on a new port and the bridge followed it.

## Configuration notes

- `chatgpt_app_id` identifies the ChatGPT integration, which posts as the owner with no `bot_id`; those messages are classified as `chatgpt` and subject to `max_bot_turns`. `chatgpt_user_id` is appended to a run reply while the thread still has turns available, so the named user is notified. Set it to the ChatGPT app user if you want ChatGPT pinged; pointing it at the bridge's own user only makes the bot mention itself.
- `max_bot_turns` bounds how many ChatGPT‑triggered replies a thread gets before it pauses; see README "Turn caps".
