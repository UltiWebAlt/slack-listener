# AGENTS.md

This file provides guidance to coding agents when working with code in this repository.

## What This Is

The Slack–OpenCode bridge connects the `#agents` channel to a dedicated OpenCode session for collaboration with ChatGPT. Read [the operating guide](./step_guide.md) for the systemd service and [the README](./README.md#diagnostic-collaboration) for the collaboration protocol.

## Collaboration transport

- `bridge/collab.py` tracks owner authorization, scope, exchange budget and expiry. `bridge/state.py` persists pending runs and the Slack outbox. `bridge/collab_format.py` and `bridge/service.py` own the outbound protocol and Slack delivery.
- Investigate acceptance failures at the boundary under test. For framing, stage a deterministic report with a fixture trace ID and span count. Verify the complete Slack text, including the configured ChatGPT mention, single JSON envelope, original routing metadata and 1,500-character ceiling. Use the fixture without querying telemetry or invoking OpenCode inference.
- Compare the Slack API response with the exact text sent by the application. For an upstream inference failure, inspect the journal and the pinned OpenCode session. The API base URL and credentials come from the configured `service_file`.

## Slack Plugin

To install the Slack plugin for your coding agent, follow [Claude Code, Codex, Cursor, and Other Coding Agents](./README.md#claude-code-codex-cursor-and-other-coding-agents) in the README.

## Slack Skills

Slack skills are pre-installed in `.agents/skills` (and `.claude/skills` for Claude Code). Use them for Slack work. If the Slack plugin is installed, prefer its `slack:` skills, such as `slack:block-kit`, which may be newer. To update the pre-installed skills, run `npx --yes skills@1 add slackapi/slack-skills-plugin#<tag> --skill '*' --agent universal --agent claude-code --copy --yes` from this folder, with `<tag>` set to the latest release from <https://github.com/slackapi/slack-skills-plugin/releases>.

## Diagnostic Data Sources

Where read-only diagnostic evidence lives. Update this section whenever ChatGPT or Randy identifies a new source.

- **Bridge logs** - follow them live with `journalctl --user -u slack-bridge.service -f`. Add `--since "-10min"` for recent history instead of following.

- **Lens** - `http://127.0.0.1:4318/v1` (Lens API; holds routing-decision telemetry, confidence scores, escalation reasons). `POST /v1/traces` is an OTLP write sink (200). `GET /v1/traces` returns `401 Invalid Lens credential` with the current token, so a read-scoped Lens token is still needed. Lens does **not** serve model listings - `GET /v1/models` on 4318 returns 401 because that route belongs to the LiteLLM gateway on port 4000, not Lens. The Lens read route for routing decisions is **not yet confirmed** - add it here once known.
- **LiteLLM gateway** - `http://127.0.0.1:4000/v1`. This is the only place `/v1/models` lives: `GET /v1/models` returns 200 with `$LITELLM_OPENCODE_KEY`. `/v1/telemetry` does not exist (404).
- **Switchyard** - no endpoint or code location confirmed yet.

## Tests

The project uses `unittest`, not pytest. Run the suite with:

```
.venv/bin/python -m unittest discover -s tests
```

Run a single module with `.venv/bin/python -m unittest tests.test_<name>`. Use the project virtualenv interpreter; a system-level `pytest` exists on `PATH` but is not the project's test runner and must not be used.

## Before you finish

Run the tests above, then `node --test tests/test_cli.mjs`, `ruff check .` and `ruff format --check .`. Use the system `ruff`.

## Code Style

- Snake-case filenames
- No code comments. Make the code explain itself with clear names, tests, or types. Put the reason for a change in the PR description.
