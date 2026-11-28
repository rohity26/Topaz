---
name: collection-status-via-log
description: Answer "status?" for a data-collection run by reading the logs, never by probing the live system
metadata:
  type: feedback
---

When the user asks for status during a collection run, read the logs and answer — do not go poking at containers or re-deriving state. For Exp 4 the single command is:

    bash ~/topaz/topaz-latest/experimental_phase0/collection_status.sh

It prints progress (confirmed windows, not files on disk, which may be mid-write), the last windows' verdicts, stack health, the most recent window's radio check, problems seen, and an ETA.

Every run must therefore log enough to answer status from the log alone: per-window verdict, a periodic stack-health line, and a data-content check per window.

**Why:** the user said "if i ask for status u should able to read the log and tell me". Earlier a 7-hour run produced 17 empty CSVs because nothing recorded that brokers and UEs were down while it happened.

**How to apply:** also means status answers should be short — counts, verdict, ETA. See [[short-replies]].
