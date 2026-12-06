# AGENTS.md

This file provides guidance to coding agents when working with code in this repository.

## What This Is

A blank Bolt for Python template app used to start building new Slack apps.

## Slack Plugin

To install the Slack plugin for your coding agent, follow [Claude Code, Codex, Cursor, and Other Coding Agents](./README.md#claude-code-codex-cursor-and-other-coding-agents) in the README.

## Slack Skills

Slack skills are pre-installed in `.agents/skills` (and `.claude/skills` for Claude Code). Use them for Slack work. If the Slack plugin is installed, prefer its `slack:` skills, such as `slack:block-kit`, which may be newer. To update the pre-installed skills, run `npx --yes skills@1 add slackapi/slack-skills-plugin#<tag> --skill '*' --agent universal --agent claude-code --copy --yes` from this folder, with `<tag>` set to the latest release from https://github.com/slackapi/slack-skills-plugin/releases.

## Diagnostic Data Sources

Where read-only diagnostic evidence lives. Update this section whenever ChatGPT or Randy identifies a new source.

- **Lens** — `http://127.0.0.1:4318/v1` (Lens API; holds routing-decision telemetry, confidence scores, escalation reasons). `POST /v1/traces` is an OTLP write sink (200). `GET /v1/traces` and `GET /v1/models` return `401 Invalid Lens credential`, so a read-scoped token is still needed. The read route for routing decisions is **not yet confirmed** — add it here once known.
- **LiteLLM gateway** — `http://127.0.0.1:4000/v1`. `GET /v1/models` works with `$LITELLM_OPENCODE_KEY`. `/v1/telemetry` does not exist (404).
- **Switchyard** — no endpoint or code location confirmed yet.

## Before you finish

Run `ruff check .` and `ruff format --check .`. CI runs the same on every PR.

## Code Style

- Snake-case filenames
- No code comments. Make the code explain itself with clear names, tests, or types. Put the reason for a change in the PR description.
