# SDD ledger — plan: docs/superpowers/plans/2026-12-06-slack-bridge-checkpoint-pending-repair.md

Pre-flight: checkpoint str-type shared across Tasks 1-3 and lifecycle across 4-7; consistent by interfaces block. Migration ruling: pre-existing collab_pending rows -> failed; existing sessions fallback init_ts from MIN(ask_ts).
Task 1: complete (tests: python -m unittest discover -s tests -> 191 OK, ruff clean)
- Task 2 complete (init_ts persisted + checkpoint seeding, string checkpoint, no-regress). All 197 tests OK, ruff clean.
- Task 3 (service `_poll` exact string checkpoint) in progress.
- Task 3 complete (string checkpoint into poller, exception containment unchanged, pending answered in poll cycle, resilience tests moved to str). 204 tests OK, ruff clean. Commit 4466f6a.
- Task 4 (durable pending lifecycle) in progress.
- Task 4 complete (collab_pending.state lifecycle, claim/fail, migration retires old rows as failed). 212 tests OK, ruff clean. Commit 4d1331b.
- Task 5 (drain stage-then-ack) in progress.
- Task 5 complete (peek + stage_collaboration atomic ack, drain non-destructive). 216 tests OK, ruff clean. Commit 52e4cdc.
- Task 6 (strict mock timestamp validation) in progress.
- Task 6 complete (mock rejects zero/numeric/unsuffixed timestamps; AGENTS.md documents unittest runner). 219 tests OK, ruff clean. Commit recorded.
- Task 7 (deploy + live verification) in progress.
