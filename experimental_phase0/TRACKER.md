# TRACKER: where things are and what is left
Short working index. Read this before searching the repo. Details live in `PROJECT_STATE.md`.
Last updated: 2026-11-27 (UTC).

## Host and layout
- Host `softran3`, `oran4@192.168.50.89`. Working dir `experimental_phase0`, data in `data_fs_plane`.
- Rules (from `CLAUDE.md`): approval before any collection, never disturb a running one, never edit existing config/YAML (copy to a new file), keep replies short.

## Topology under test: 1cu10du fronthaul (two interfaces)
- 1 CU `srscu0`, 10 DUs `srsdu0..9`, 10 UEs. Same as `train_normal_1cu10du_fh_bidir_50h.csv`.
- DU eth0 = F1 to CU, DU eth2 = fronthaul ZMQ to UE. CU eth0 = DU side, CU eth2 = core side.
- Traffic: uplink + downlink, same rate each way (`DL_FACTOR=UL_FACTOR=1`).
- NET and FLAP stress go on both eth0 and eth2 (`NET_STRESS_IFACES=eth0,eth2`).

## Collections on disk (`data_fs_plane/`)
| Folder | What | State |
|---|---|---|
| `test_csv_1cu10du_fh_bidir_vartraffic_small/` | fh test set: CU 4 windows + 10 DUs x 4 stresses = 44 CSVs (+ flaps JSON) | DONE 2026-11-26 04:27 UTC. 44/44 are 900x894. Phase split and DU eth2 range NOT yet checked |
| `test_csv_1cu10du_fh_cu_net_redo/` | `test_srscu0_NET_rep1.csv`, traffic 11.0->11.2 Gb | DONE 2026-11-27 06:58 UTC. Script check OK (900x894, 600/300). Not yet swapped into the 44-file set |
| `test_csv_vartraffic_mc_dus_small/` | older 4-CU DU-only set, 40 files | DONE. 2 files out of range: `test_srsdu8_FLAP_rep1.csv` (median 124, max 140), `test_srsdu6_NET_rep1.csv` (max 137) |
| `train_normal_1cu10du_fh_bidir_50h.csv` | fh training set | DONE (reference) |

## Window format
- 900 rows x 894 columns (600 NORMAL, 300 ANOMALY), pinned to `schema_fh_894.csv`.
- Slot pairs (Gb per 15 min, switch at row 450): CPU 11.0->11.2, MEM 5.6->5.4, NET 2.7->2.8, FLAP 3.0->2.9. Pair depends on stress type only.
- Expected DU eth2 tx: median 55-95 MB/s, max under 140 (training median ~70-76, max ~136).

## Scripts (all copies; originals untouched)
- `run_vt_fh_bidir_dus_small.sh`: one fh collection run. `ENTITIES=...` picks CU/DUs. Logs `sweep_vt_fh_bidir_small.log`, `health_vt_fh_bidir_small.log`.
- `run_vt_fh_bidir_cu_then_dus.sh`: CU first, then the 10 DUs (ran the 44 windows).
- `run_vt_fh_cu_net_redo.sh`: single CU NET window with `PAIR_OVERRIDE=0` (11.0->11.2). Logs `sweep_vt_fh_cu_net_redo.log`, `health_vt_fh_cu_net_redo.log`.
- `scrapper_prometheus_smallstep_bidir.py`: scraper with UL+DL traffic and two-interface stress. `..._bidir_pair.py` adds `PAIR_OVERRIDE`.
- `collection_status.sh` still reads old logs.
- Discarded (queue tuning): `run_queue_tune*.sh`, `docker-compose-*-qt.yaml`, `RAN/du_qt*.conf`. Do not use.

## Status commands
- Files: `ls data_fs_plane/<folder> | wc -l`
- Where is it now: `tail -n 5 data_fs_plane/sweep_vt_fh_*.log` and `tail -n 1 data_fs_plane/health_vt_fh_*.log`
- Running?: `ps -eo pid,cmd | grep -E "[r]un_vt|[s]crapper_prom"`

## scp (run locally)
```
scp -r oran4@192.168.50.89:/home/oran4/topaz/topaz-latest/experimental_phase0/data_fs_plane/test_csv_1cu10du_fh_bidir_vartraffic_small ./test_csv_1cu10du_fh_bidir_vartraffic_CPU_MEM_NET_FLAP
scp -r oran4@192.168.50.89:/home/oran4/topaz/topaz-latest/experimental_phase0/data_fs_plane/test_csv_1cu10du_fh_cu_net_redo ./test_csv_1cu10du_fh_cu_net_redo
```

## Current stack
- 21 srs containers (1 CU, 10 DU, 10 UE) still up after the CU NET redo. No collection running.

## TODO
1. [ ] Verify all 44 fh CSVs: 600/300 phase split, DU eth2 tx median 55-95 and max under 140, no zero/low rows.
2. [ ] Decide whether the CU NET redo replaces the CU NET file in the 44-file set (keep old in `replaced_old/`).
3. [ ] Decide whether to re-collect the 2 out-of-range files in the older 4-CU set (`srsdu8` FLAP, `srsdu6` NET) into a separate `_redo` folder.
4. [ ] Update `PROJECT_STATE.md` with the fh collection and the CU NET redo.
5. [ ] Run `./backup_claude_context.sh`.
6. [ ] Fix `collection_status.sh` to read the new logs.
7. [ ] Remove the idle srs containers when no longer needed (needs your OK).
8. [ ] Open question: uplink-side queue key was never verified (queue tuning is discarded; ignore unless revived).
