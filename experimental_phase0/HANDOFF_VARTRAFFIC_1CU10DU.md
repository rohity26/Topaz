# Handoff: 1cu10du varying-traffic TEST collection

Goal: collect the varying-traffic test CSVs for the 1 CU + 10 DU topology, exactly the way
1cu1du / 1cu2du / 1cu3du / 1cu4du (done) and 1cu7du (running) were collected on host softran3.
Output folder: `data_fs_plane/test_csv_vartraffic_1cu10du/`.

Read `experimental_phase0/PROJECT_STATE.md` and `CLAUDE.md` first. Standing rules that apply:
never edit an existing config/YAML (create a new file), take approval before starting a
collection, never disturb a running collection, do not push large files to git, keep replies short.

## 1. What to collect

- Entities: `srscu0` + `srsdu0 .. srsdu9` = 11 entities.
- Stresses per entity: CPU(1), MEM(2), NET(3), FLAP(4)  ->  11 x 4 = **44 windows, 44 CSVs**
  (+ 11 `.flaps.json` sidecars). ETA about 20 h (about 26-28 min per window).
- One window = one CSV, **900 rows x 874 columns**: 600 NORMAL rows then 300 ANOMALY rows,
  one row every 1.27 s (about 19 min of rows). Full stack teardown + rebuild before EVERY window.
- Downlink only: UDP iperf core -> UE (`test_traffic.py`). Uplink is a tiny keep-alive ping.

## 2. Traffic slots (same for CU and every DU, fixed by STRESS TYPE)

| Stress | rows 0-449 | rows 450-899 |
|---|---|---|
| CPU  | 11.0 Gb | 8.1 Gb |
| MEM  | 5.6 Gb  | 3.6 Gb |
| NET  | 2.7 Gb  | 1.9 Gb |
| FLAP | 3.0 Gb  | 5.0 Gb |

- Switch at row 450 via a 60 s staggered walk of 40 flows (`TRAFFIC_HALF=1`, `TRAFFIC_SPLIT_ROW=450`).
- Per-UE rate = `gb*1000/900/NUM_UES` with `NUM_UES = 10` hard-coded in the scrapper. 1cu10du has
  10 UEs (one per DU), so this is the full nominal load.
- These are consecutive slot pairs of the training TRAFFIC_DISTRIBUTION (slots 0-1, 2-3, 4-5, 6-7).
- The pair depends on the stress type only. Do NOT use the old Latin rotation
  `(entity+stress)%4`; the old 1cu1du set used it and had to be partly recollected.
  In the scrapper this is `_si = (stress_type - 1) % 4; slots = 2*_si, 2*_si+1`.

## 3. Stress injection (all inside the target container)

- CPU / MEM: stress-ng style load, intensity random 85-95.
- NET: `tc netem` loss about 4.4-4.8 % on the container's `eth0` (egress).
- FLAP: loop of `tc qdisc replace dev eth0 root netem loss 100%` for 5 s, then
  `tc qdisc del dev eth0 root` for 5 s, for the whole 5 min anomaly. Ground truth goes to
  `<csv>.flaps.json`. First flap is verified, qdisc is always removed in `finally`.
- Env used per window: `STRESS_SEC=420 WARMUP_SEC=300 NORMAL_SEC=600 RECOVERY_SEC=0
  FETCH_INTERVAL=1.27 NORMAL_ROWS=600 ANOMALY_ROWS=300 ROW_BOUND_PHASES=1 RRC_CHECK_EVERY=10
  SLAB_DROP_ENABLED=0 FLAP_DOWN_SEC=5 FLAP_UP_SEC=5 CU_STRESS_IFACE=eth0`
  and `--mode isolated --fault-reps 1 --schema-from <874-col schema CSV>`.

## 4. Files you need on the other server (they are NOT all in git)

The scrapper is modified-but-uncommitted here and the run scripts are untracked. Copy them from
softran3 and verify the checksum, otherwise the traffic pairing will be wrong.

```
experimental_phase0/scrapper_prometheus_backup.py   md5 498fdd7291f43a1f4e0dd26788ff2e5e
experimental_phase0/test_traffic.py                  md5 99847d912f191fd43174cacbddc8c55f
experimental_phase0/run_vt_1cu7du.sh  (template)     md5 230d19145986108972decedd2d59f681
data_fs_plane/test_csv_4cu_norestart_11gb/test_srscu0_CPU_rep1.csv   (schema ref, 874 cols)
                                                     md5 c5d595f15eb03d9f4d18451a20b7c1ef
docker-compose-{cu,du,ue}-1cu10du.yaml               (use the plain files, NOT the -fh one)
```

## 5. Create `run_vt_1cu10du.sh` (new file; do not edit the 1cu7du one)

Copy `run_vt_1cu7du.sh` and change only:

- `1cu7du` -> `1cu10du` everywhere (OUT dir, `sweep_vt_*.log`, `health_vt_*.log`, compose names).
- windows 32 -> 44 (`files=$n/44`), ETA text about 20 h.
- bring-up check: `srs containers: $NC/21` and `[ "$NC" -lt 21 ]` (1 CU + 10 DU + 10 UE).
- `TARGET_ENTITIES="srscu0,srsdu0,srsdu1,srsdu2,srsdu3,srsdu4,srsdu5,srsdu6,srsdu7,srsdu8,srsdu9"`
- `EXPECTED_PCIS="1,2,3,4,5,6,7,8,9,10"`
- `COMPOSE_CU/DU/UE` = the three `docker-compose-*-1cu10du.yaml`.

Run detached so it survives the terminal: `setsid nohup ./run_vt_1cu10du.sh > data_fs_plane/run_vt_1cu10du.out 2>&1 < /dev/null & disown`.

## 6. Pitfalls we already hit (check these first)

1. **Core must be healthy.** `docker inspect open5gs_5gc --format '{{.State.Health.Status}}'`
   must say `healthy`. If it is `unhealthy` the CU container stays in `Created`
   (compose `depends_on: service_healthy`), the DU times out, and the script dies at
   `srs containers: N/21`. Fix: `docker restart open5gs_5gc` and wait for healthy.
2. **Clean start.** Remove every `srs*` container and stray scrapper/traffic process first (the
   script does this). Do not start two runs at once: a leftover `docker compose up` from a killed
   run leaves `srscu0` half-created.
3. **Do not use `pkill -f <script name>` inside a command that contains that name**; it kills
   its own shell. Match by PID.
4. **Process checks that grep their own command line** report false positives. Use `[r]un_vt` style patterns.
5. **Do not use the fh topology** (`docker-compose-du-1cu10du-fh.yaml`, DU `eth2` ZMQ). That is a
   different test set; this collection is the plain downlink topology with `eth0` only on the DU.

## 7. Expected values (sanity check while it runs)

- DU eth0 tx/rx about 80 MB/s (10-DU level, equal tx and rx). It will NOT follow the row-450 traffic
  switch, because the DU-UE link is a fixed-rate ZMQ stream.
- DU CPU about 123 % of one core normal (cpu cap 3 cores = 300), MEM working set about 2.5 GB (cap 3 GB).
- The script's per-file check flags `<-- CHECK` when DU tx changes less than 3 % across row 450.
  That flag is expected for DUs and is not a collection error. The CU file should show a real change.
- A good file: 900r 874c, N=600, A=300, ZERO=0, LOW=0, PCI live.

## 8. Status and output

- Status from logs: `data_fs_plane/sweep_vt_1cu10du.log` (window progress, per-file check at the end) and
  `health_vt_1cu10du.log` (one line per minute: cu/du/ue counts, iperf, current Gb slot, files n/44).
- When done, send the folder back, for example:
  `scp -r <user>@<host>:<repo>/experimental_phase0/data_fs_plane/test_csv_vartraffic_1cu10du .`

## 9. Do not

- Do not start before the owner approves; do not disturb any other running collection on that server.
- Do not change the traffic pairs, the row-450 switch, the stress parameters or the 874-col schema.
