# Topaz O-RAN anomaly detection

**Read `experimental_phase0/PROJECT_STATE.md` first.** It is the handover document:
topology, collections on disk, every bug fixed, all analysis results, broker internals,
artifact links and open items.

## Standing rules

1. **Never edit an existing config or YAML file.** If a change is needed, create a new file.
2. **Take approval before starting any data collection.**
3. **Never disturb a running collection.**
4. **Propose any experiment before running it.**
5. Do not push large files to git. Visible tokens/env are accepted — large files are not.
6. Keep replies short: counts, verdict, ETA.
7. Collection status must be answerable from the logs — run `collection_status.sh`.
   Anything you write that runs long must log enough to answer "where is it now".

## Do not touch

- Artifact `6b3ad1fd-4094-4d1b-ba8f-f477b5d8e5fb`.
- Artifact `2Esi9K5WxRJLoi8CzQBZFq` ("CU Metric Traces") — reference only.
- The stress-injection redesign is **findings only**; do not apply it to code.

## Layout

| | |
|---|---|
| Host | `softran3`, `oran4@192.168.50.89`, 56 cores, 62 GiB |
| Working dir | `experimental_phase0` |
| Data | `experimental_phase0/data_fs_plane` |
| Collection script | `experimental_phase0/scrapper_prometheus_backup.py` |
| Stack bring-up | `start_setup_broker.sh` (`.bak` files are previous working versions) |

## Keeping the handover current

When something material changes — a collection finishes, a bug is fixed, an analysis
lands — update `experimental_phase0/PROJECT_STATE.md` in the same session, and run
`./backup_claude_context.sh`. That file plus this one is all a fresh session gets.
