# Slack and OpenCode bridge

## Intent

Use `#agents` as a shared channel for the owner, ChatGPT, and OpenCode. Ordinary conversation reaches the OpenCode inbox without starting a run or posting to Slack. Explicit requests can start a bounded, threaded conversation between the two bots.

## Approaches

- Extend this repo's Python Bolt Socket Mode listener and call the OpenCode V2 API. This reuses the existing Slack connection and lets the bridge enforce sender, routing, and turn limits outside the model. This is the selected approach.
- Port the third-party V1 plugin. Its OpenCode API and default run-and-reply behavior both need changes, so this adds work without helping the silent inbox path.

## Behavior

- Read the channel ID, owner Slack user ID, ChatGPT Slack identity, target OpenCode session, and `max_bot_turns = 10` from `bridge.toml`. Keep credentials outside the config file. Match Slack IDs, not display names. Ignore OpenCode's own messages, other bots, edits, deletes, and duplicate deliveries.
- Queue ordinary new text from the owner or ChatGPT as synthetic input with `resume: false`. Do not reply or react on this path.
- An explicit `@OpenCode` mention from the owner or ChatGPT can start a run. Post one response in the originating Slack thread; a top-level mention starts its own thread. Use a dedicated bridge session so Slack activity does not prompt an unrelated coding session. Serialize active bridge runs and correlate replies with their triggering thread; do not mirror unrelated OpenCode output into Slack.
- Each ChatGPT-triggered OpenCode run spends one turn in that thread. Persist counts and deduplication state across listener restarts. On the last allowed turn, OpenCode may reply but must not tag ChatGPT again. Further ChatGPT mentions queue silently. A new owner `@OpenCode` mention can reset the thread's counter.
- An exact `continue` from the owner inside a Slack thread targets that thread. At channel top level or from OpenCode, resume automatically only if exactly one thread is paused. If several are paused, ask which one; if none is paused, report that without starting a run. Reset the selected thread and actively resume it with a fresh configured budget. ChatGPT cannot issue this control action.

## Boundaries and verification

- Keep the same routing and turn rules for both `continue` entry points. The OpenCode entry point must submit an explicit owner action, not infer it from queued text or Slack message content. Choose and verify a supported V2 entry point during planning.
- Treat Slack content as untrusted. Give the dedicated bridge session narrowly scoped permissions; do not expose credentials or privileged tools to channel-triggered runs. Only the bridge applies mentions and routes replies to Slack.
- Verify filtering, silent delivery, reply threading, deduplication, persisted caps, and both `continue` routes with mocked services. Do not connect a live workspace or start agent runs for testing without approval.
