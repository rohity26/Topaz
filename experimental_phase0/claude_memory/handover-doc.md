---
name: handover-doc
description: Full project context lives in experimental_phase0/PROJECT_STATE.md; back it up with backup_claude_context.sh
metadata:
  type: project
---

The durable context for this project is `experimental_phase0/PROJECT_STATE.md` in
`/home/oran4/topaz/topaz-latest`, with the standing rules mirrored in the repo-root
`CLAUDE.md`. Read PROJECT_STATE.md at the start of any new session — it holds the
topology, the collections on disk, every bug fixed in `start_setup_broker.sh`, the
analysis results, the broker internals, the artifact links and the open items.

`./backup_claude_context.sh` copies the memory directory into
`experimental_phase0/claude_memory/` and tars the session transcripts into
`~/claude_context_backups/` (last 5 kept).

**Why:** the user is worried that losing a Claude session would make the context
impossible to rebuild.

**How to apply:** whenever something material changes — a collection finishes, a bug is
fixed, an analysis lands — update PROJECT_STATE.md in the same session and run the
backup script. Related: [[fifty-hour-collection-run]], [[collection-status-via-log]],
[[deferred-preprocessing-decisions]].
