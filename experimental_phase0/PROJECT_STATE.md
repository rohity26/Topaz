# PROJECT STATE — Topaz O-RAN anomaly detection

**Purpose of this file.** It is the handover document. If the Claude session is lost,
a new session reads this file and is caught up. Keep it updated when something
material changes. Last updated: 2026-10-31.

---

## 1. Machine and layout

| | |
|---|---|
| Host | `softran3`, `oran4@192.168.50.89` |
| Cores | 56 (host reports 55.68 usable) |
| RAM | 62 GiB (62.75 GiB as cAdvisor sees it) |
| Repo | `/home/oran4/topaz/topaz-latest` |
| Working dir | `experimental_phase0` |
| Data | `experimental_phase0/data_fs_plane` |
| Branch / git user | `main` / `rohity26` |
| InfluxDB token | `605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b` (deliberately public) |

---

## 2. Standing rules (do not violate)

1. **Never edit an existing config or YAML file.** If a change is needed, create a new file.
2. **Take approval before starting any data collection.**
3. **Never disturb a running collection.**
4. **Propose any experiment before running it.**
5. Do not push large files to git. Tokens/env being visible is accepted.
6. Keep replies short — counts, verdict, ETA.
7. Status must be answerable from logs (`collection_status.sh`); every run must log enough to answer status.
8. Artifact `6b3ad1fd-4094-4d1b-ba8f-f477b5d8e5fb` — do not touch or change.
9. Artifact `2Esi9K5WxRJLoi8CzQBZFq` ("CU Metric Traces") — reference only, do not change.
10. The stress-injection redesign findings are **findings only**. They are not to be applied to code.

---

## 3. Topology

`SPREAD = {1: [2], 2: [2,3], 3: [1,2,3], 4: [1,2,3,3]}`

One CU (`srscu0`) in every topology. One cell per DU. Max 3 UEs per cell — a 4th fails RACH.

| Topology | UEs per DU | Total UEs | Windows |
|---|---|---|---|
| 1CU + 1DU | 2 | 2 | 6 |
| 1CU + 2DU | 2, 3 | 5 | 9 |
| 1CU + 3DU | 1, 2, 3 | 6 | 12 |
| 1CU + 4DU | 1, 2, 3, 3 | 9 | 15 |

A window = 900 s: 600 s normal, then 300 s stress. Three stress types per entity: CPU, MEM, NET.

---

## 4. Collections on disk

```
test_csv_gnuradio_1cu1du_11gb    6/6    22M   hwm 64
test_csv_gnuradio_1cu2du_11gb    9/9    35M   hwm 64
test_csv_gnuradio_1cu3du_11gb   12/12   48M   hwm 256
test_csv_gnuradio_1cu4du_11gb   15/15   61M   hwm 256
                                 42 files, 164 MB  -- Experiment 4, COMPLETE
test_csv_broker_1cu1du_11gb      6/6    22M   C broker, old NET loss -- EXCLUDED
test_csv_dl_udp_2iface          42 files 182M  BASELINE (4CU + 10DU training set)
```

Experiment 4 finished 14:32 UTC, 29 Oct 2026. Final file `test_srsdu3_NET_rep1.csv`
verified: 864 rows, 874 columns, 300 live PCI columns, zero bad health minutes,
stress signature srsdu3 `net_tx ×0.057 / cpu ×0.740 / mem ×1.0001`, matching the
srsdu0/NET reference.

---

## 5. Bugs found and fixed in `start_setup_broker.sh`

Backups kept: `.pre_stagger.bak`, `.pre_cellgroup.bak`, `.pre_deadlock.bak`,
`.pre_stagger_broker.bak`, `.pre_durestart.bak`.

1. **Simultaneous UE restart → PRACH collision.** Fix: retry checks both the tun
   interface *and* a core ping; restarts are staggered 12 s; 4 attempts.
2. **Restarting one UE stalls its cell's uplink adder**, de-syncing its siblings.
   Fix: restart the whole cell group, 10 s stagger.
3. **Broker deadlock is invisible to a liveness check.** A broker that is alive at
   ~0 % CPU is deadlocked. `ps %cpu` is a lifetime average and hides it. Fix:
   `broker_busy()` reads `/proc/<pid>/stat`; `relaunch_broker()` added; pids in
   `broker_pids_${TAG}.txt`.
4. **Staggered broker launch** (4 s apart) — helped, did not fix it alone.
5. **The DU must be restarted together with the broker.** srsRAN's ZMQ tx socket is
   `ZMQ_REP`; once its REQ peer dies mid-transaction the DU wedges (measured 0 MB/s
   tx against 102–128 on its siblings). `relaunch_broker()` now does:
   kill broker → `docker restart srsdu$1` → sleep 12 → relaunch broker → restart that
   cell's UEs. **This is what finally worked.**

---

## 6. Analysis results

### Comparison formula

```
N      = rows with 0 <= el < 600      (normal phase only; the last 300 s is stress, excluded)
mu_N, sigma_N per window
base mean = (1/3) * sum over f of mu_N, for f in {CPU, MEM, NET} files
ratio     = new mean / base mean
drift     = (new - base) / base_sd          [in sigma]
scale     : cpu x1 | mem_byte x 2^-30 | mem_pct x1 | net x 1e-6
```

Baseline is `test_csv_dl_udp_2iface`.

### Memory is the only metric that tracks UE count

- **DU: +24.68 MB (+1.03 %) per UE.** 1 UE → −2σ, 2 UE → +100σ, 3 UE → +200σ.
  Per-collection steps: +24.1 / +24.8 / +25.2 MB for the 2nd UE, +48.6 / +49.2 / +49.5 MB for the 3rd.
- **CU: +18.09 MB per UE**, driven by *total system UEs*, not DU count. Constant to
  0.01 MB across cu2/cu3/cu4. Drift −1 / +1251 / +1668 / **+2917σ** for 1/2/3/4 DUs.
- Training sd: CU 0.000042 GiB, DU 0.000219 GiB. The CU is 14× worse than any DU
  because it holds all 9 UEs' context and has 5× tighter spread.
- hwm does **not** affect memory: 24.55 MB/UE at hwm 64 vs 25.00 at hwm 256 (1.7 %).

### CPU

Not UE-driven (−0.29 % core, signs disagree). Every entity within ±5.3σ.
Strongly hwm-driven (147 % → 250 %).
Unit confirmed: `sum(irate(container_cpu_user_seconds_total[5m])*100)` = **percent of
one core, user time only**. `docker stats` reads ~250 % because it adds kernel time
(verified 180.68 vs 3.2073 for the cores-divided column, ratio 56.3, host 55.68 cores).

### Network

- DU `net_tx`/`net_rx` are ZMQ I/Q traffic — 23.04 Msps × 8 B = 184.3 MB/s ceiling,
  99.8 % of the reading. **Not user-plane traffic.**
- Within a collection it falls −10.6 % / −9.01 MB/s per added UE (broker fan-out cost).
- Across collections it tracks container count: cu1 125 MB/s at 2 containers, baseline
  78–88 at 14, cu4 55–73 at 5. DU drift ±11σ.
- CU `net_tx` = **0.1742 MB/s per DU in all four collections** (= 1.394 Mbps = the fixed
  1.2222 Mbps plus ~14 % headers), proving the offered traffic was held constant.
- CU net drift of −118 to +408σ is a **baseline defect**, not a real change:
  `dl_udp_2iface` CU `net_tx` varies 3.6× across its own windows (0.348 / 0.412 / 0.114 MB/s).

### Data-quality findings

- `mem_pct` contains zero-valued dropout rows (688 in baseline, 222 in cu4) where
  `mem_byte` has none. They inflate sd roughly 600×.
- cu4 has Δt ≈ 1.06 s (830–889 rows per 900 s) against 1.00 s elsewhere — resample to a 1 s grid.
- `mem_pct` = `mem_byte` ÷ 62.75 GiB — a duplicate channel, not an independent one.
- Effective cAdvisor refresh is ~1.5 s (run-length 1.57 for mem_byte, 1.51 for cpu/net)
  despite `scrape_interval: 1s`, because cAdvisor launches without `--housekeeping_interval`.

### OOM headroom

| Entity | Normal | Peak | Cap | Headroom |
|---|---|---|---|---|
| srsdu2 | 2.384 GiB | 2.872 GiB | 3.000 GiB | **128 MB** |
| srscu0 | 2.248 GiB | 2.781 GiB | 3.000 GiB | 219 MB |

The current MEM stress uses ~79 % of the DU headroom.

---

---

## 6b. Baseline selection — IMPORTANT (found 31 Oct 2026)

### `test_csv_dl_udp_2iface` is a traffic SWEEP, not a fixed-rate baseline

`scrapper_prometheus_backup.py:154` holds a 25-entry list:

```
TRAFFIC_DISTRIBUTION = [11.0, 8.1, 5.6, 3.6, 2.7, 1.9, 3.0, 5.0, 7.1, 11.1, 11.2, 11.9,
                        12.4, 12.3, 13.0, 13.1, 12.9, 12.7, 12.4, 12.2, 12.0, 13.0, 14.0, 15.0, 14.0]
:183   gb = float(TRAFFIC_FIXED_GB) if TRAFFIC_FIXED_GB else TRAFFIC_DISTRIBUTION[index % len(...)]
```

`scrapper_test_collect.log` (which produced `dl_udp_2iface`) ran **without** `TRAFFIC_FIXED_GB`,
so each of its 42 windows stepped to the next rate. Recovered from the data, all 42 windows map
onto a list entry: **1.9 to 15.0 Gb per window, a 7.87x spread**. Within a window the rate is
rock steady (cv 0.18-1.93 %); it is reassigned *between* files.

That collection also **restarts the stack between windows** (no `NO-RESTART` line in its log).

**Consequence:** CU `net_tx`/`net_rx` drift measured against it is meaningless — it reports which
slot the baseline landed on. Memory and cpu comparisons are unaffected (traffic does not drive them).

### Use `test_csv_4cu_norestart_11gb` instead

Same 4CU+10DU topology, **fixed 11.0 Gb**, **NO-RESTART** — matching how the gnuradio runs were
collected. Verified from the data: each CU's tx / 0.1742 gives srscu1 = 1 DU, srscu0 = 2,
srscu2 = 3, srscu3 = 4; `traffic_gen_4cu_norestart.log` reports **10 UEs = 1 UE per DU**.

| | `dl_udp_2iface` | `4cu_norestart_11gb` | gnuradio runs |
|---|---|---|---|
| traffic | swept, 22 rates, 1.9-15.0 Gb | **fixed 11.0** | **fixed 11.0** |
| restart | restarts each window | **NO-RESTART** | **NO-RESTART** |
| CU net_tx spread | **7.87x** | **1.00x** | 1.00x |
| srscu0 mem | 2.1247 +- 0.00004 | 2.1259 +- 0.00004 | — |
| srsdu0 mem | 2.3360 +- 0.00024 | 2.3391 +- 0.00018 | — |

The two baselines agree on memory to 1.2 MB (CU) and 3.2 MB (DU), so the headline findings
(+18.08 MB/UE at the CU, +24.4 MB/UE at the DU) are unchanged by the switch.

### Full inventory of fixed-11 Gb collections on disk

```
test_csv_1cu1du_norestart_11gb     6 files   1CU+1DU,  1 UE   NO-RESTART  24 Oct
test_csv_1cu4du_norestart_11gb    15 files   1CU+4DU,  4 UE   NO-RESTART  24 Oct
test_csv_1cu7du_norestart_11gb    24 files   1CU+7DU,  7 UE   NO-RESTART  25 Oct
test_csv_1cu10du_norestart_11gb   33 files   1CU+10DU,10 UE   NO-RESTART  25 Oct
test_csv_4cu_norestart_11gb       42 files   4CU+10DU,10 UE   NO-RESTART  23 Oct
test_csv_1cu7du_11gb_all          24 files   1CU+7DU          restarts    10 Oct
test_csv_1cu10du_11gb_all         33 files   1CU+10DU         restarts    10 Oct
```

The `1cu{1,4,7,10}du_norestart_11gb` set came from one run, `sweep_1_4_7_10.log` (24-25 Oct).
**`test_csv_1cu1du_11gb_all` and `test_csv_1cu4du_11gb_all` do not exist** — searched the whole
filesystem. For 1DU and 4DU the `_norestart_11gb` folders are the only collections there are.

### Traffic maths — how the rate is split

```
scrapper_prometheus_backup.py:158   NUM_UES = 10              <- HARDCODED, not a real count
:184   mbps_per_ue = (gb * 1000) / 900 / NUM_UES = 11000/900/10 = 1.2222 Mbps
```

`test_traffic.py` then gives **each DU** that 1.2222 Mbps and splits it among that DU's UEs
(its log prints `srsdu0: 2 UE(s) -> P/2 each`). So:

```
CU egress  = 0.1742 MB/s x N_DU      (0.1742 = 1.2222 Mbps + ~14 % headers)
each DU    = 0.1742 MB/s
each UE    = 0.1742 / n_UEs_on_that_DU
```

Two naming traps: **`NUM_UES = 10` is a constant**, so the "11 Gb/window" label only holds at
10 DUs — cu1/cu2/cu3/cu4 actually carry 1.1 / 2.2 / 3.3 / 4.4 Gb. And **`mbps_per_ue` in
`traffic_slot.json` is really per DU**. Neither is a bug; both are easy to misread.

Measured: CU tx = **0.1742 MB/s per DU to four decimals in all 42 gnuradio files**, confirming
traffic was held fixed and that UE count has no effect on CU traffic.

### Re-collection timing (if ever needed)

```
per window = 600 normal + 300 stress + 180 cooldown = 18.0 min   (NO-RESTART, direct ZMQ: measured)
             +5.5 min through the broker                         (23.5 min measured)
4CU+10DU  = 14 entities x 3 = 42 windows -> ~13 h
cu1..cu4 through broker, 1 UE/DU = 42 windows -> ~16.5 h; cu1+cu4 only = 21 windows -> ~9 h
```

Decision 31 Oct: **do not re-collect** the 4CU+10DU set — `test_csv_4cu_norestart_11gb` already is it.
The genuinely missing control is a **1-UE-per-DU collection through the GNU Radio broker**, which
would separate "the broker moved the metrics" from "more UEs moved the metrics". Not run.

---

## 6c. Stress mechanics — measured (31 Oct 2026)

Container caps (`docker-compose-cu++.yaml`): `cpus: "3.0"` -> `cpu.max = 300000 100000`,
`memory: 3G` -> `memory.max = 3221225472`. `cpu.max.burst = 0`. No `cpuset` anywhere.

| | CPU | MEM | NET |
|---|---|---|---|
| limit | 300 ms per 100 ms | 3.000 GiB | **none** |
| kernel response | **throttle** | **reclaim, then OOM-kill** | just drops |
| asked | 4 x 0.90 = 3.6 cores | ~470 MB | 4 % egress loss |
| delivered | **3.0, clipped** | **~470 MB, 1:1** | CU 3.9 %, **DU 98 % collapse** |

**CPU.** srscu0 normal 17.1 % -> stress 299.9 % (quota 300). DUs 140-148 % -> 258-263 %, not 300,
because the metric is `container_cpu_user_seconds_total` — **user time only** — and a DU spends
~49 % of a core in the kernel on ZMQ copies (live cgroup: srsdu0 user 94 % / system 49 %;
srscu0 user 6 % / system 16 %). 300 - 49 = 251, measured ~259. The DU hits the ceiling just as
hard; the metric cannot see half of it.
CU readings exceed 300 % in ~145 of 900 rows (max 305.9) — an `irate` artifact: cAdvisor refreshes
~1.5 s while Prometheus timestamps ~1.06 s apart. True value is clipped flat at 300 %.
**CPU stress can never OOM** — the kernel throttles, it does not kill.

**MEM.** `mb = int(intensity/100 * 512)` -> 435-486 MB; delivered 440-490 MB, essentially 1:1.
Ramps in over ~60 s then holds perfectly flat for the remaining 240 s in **all 14 MEM files** —
no mid-window cliff, so **nothing was OOM-killed**. `memory.events: oom 0, oom_kill 0` on the live
containers (covers only the last window). Minimum headroom **105 MB** (srsdu1, cu2: peak 2.898 of
3.000 GiB) — 3.5 % of the cap. Normal-phase memory varies ~1 MB over 600 s, which is why
+24.68 MB/UE reads as +200 sigma.

**NET.** `tc qdisc replace dev <iface> root netem loss 4.00%` — **egress only**, and netem sits
**above** the netdev byte counter, so dropped packets never increment `eth0_tx` at all.
- CU: x0.961 in all four collections = a faithful 3.9 % drop. CU `rx` unchanged (x1.00) — proof
  the rule is egress-only.
- DU: **x0.019 to x0.047** — 126 MB/s collapses to a pinned ~2.3 MB/s. ZMQ runs over TCP
  (`tx_port0=tcp://...`) in a strict REQ/REP lockstep with no pipelining, so 4 % loss at 100+ MB/s
  destroys it. DU `rx` collapses too despite egress-only loss, because the consumer pulls.
- **The same "4 %" label is a mild degradation on a CU and a dead radio on a DU.**

**Verification gap:** `verify_stress_applied()` has a CPU/MEM branch at `:751` but `injectStress`
only calls it for NET at `:823`. If stress-ng fails or dies, CPU/MEM rows are still labelled stress.
Only NET has the `[FAULT-DROP]` path that un-labels.

---

---

## 6d. CU recovery collection + the CPU-stress memory leak (31 Oct 2026)

### New data on disk

```
test_csv_cu_recovery_1cu{1,4,7,10}du_11gb   12 files, ~50 MB   srscu0 only, CPU/MEM/NET
```
Window is now **600 NORMAL + 300 ANOMALY + 180 RECOVERY = 1080 s**. Two new columns:
`phase` (NORMAL/ANOMALY/RECOVERY) and `is_cooldown` (1 on recovery rows).
Fixed 11 Gb/window, NO-RESTART, **CU NET loss 4.4-4.8 %** (code default - the older
`*_norestart` runs used ~2.5 %, so NET windows are NOT comparable between them).

Quarantined: `test_csv_cu_recovery_1cu{1,4,7}du_11gb.deadradio.bak` - see the trap below.
Their memory columns are valid; cpu and net are not.

### THE TRAP THAT COST 4 HOURS: EXPECTED_PCIS

`verify_pci_coverage()` defaults to expecting **PCI 1-10**. On a smaller stack it waits
for cells that do not exist, burns its 6 retries, then "recovers" by **bouncing the UE
layer** - which destroys the one real attach. Collection then proceeds with a dead radio:
`net_tx` 7.5 B/s instead of 174,097, DU I/Q 7.8 B/s instead of 157 MB/s, 0 live PCI columns.
Memory is unaffected, which is why it is easy to miss.

**Every sweep must export `EXPECTED_PCIS` per topology** (`1`, `1,2,3,4`, `1,...,7`).
`run_cu_sweep.sh` now computes it with `seq -s, 1 $n` and also runs a **radio guard** -
aborts the topology if `srsdu0` eth0 tx is below 10 MB/s before collecting.

### Residue per stress type, measured directly from the RECOVERY phase

```
stress     cu1     cu4     cu7    cu10
CPU       1.28    1.29    1.25    1.26 MB   PERMANENT, topology-independent
MEM       5.37    5.35    7.17   10.25 MB   transient - gone by the next window
NET      -0.02    0.00   -0.04    0.02 MB   nothing
```

### Saturation test (`saturation_test.sh`, 1CU+4DU, srscu0 stressed 3x)

```
M0  2319.5207 MB   baseline
M1  2320.7915      +1.271   <- 1st CPU stress
M2  2320.8962      +0.105   <- 2nd
M3  2320.8972      +0.001   <- 3rd        VERDICT: SATURATES
```
Cross-effect on the unstressed `srsdu0`: +0.953 -> +0.182 -> +0.162. Also saturates.
Raw samples in `data_fs_plane/saturation_samples.csv` (labels M0-M3, 5 s apart).

**Mechanism:** glibc grabs extra 1 MB arenas when many threads allocate at once during the
starvation, and never returns them. Once they exist later stresses reuse them. It is
anonymous memory, **not** page cache - the metric already subtracts
`container_memory_cache` (live: 18.7 MB, excluded).

### Why it breaks the model

Run order is stress-major CPU -> MEM -> NET, so each entity's **CPU file is collected
before its own leak** and its MEM/NET files after. With NO-RESTART nothing wipes it.
`mem_bytes` training IQR is **0.228 MB**, so +1.2 MB reads as ~7 scaled units -> the model
flags the whole NORMAL phase. Hence CPU F1 0.99 vs MEM/NET F1 0.53.

Restart collections (`test_csv_1cu{7,10}du_11gb_all`) show a step of only **+0.10 MB** and
score 0.991 - the container is rebuilt between files.

Model agent's result: subtracting a flat 1.2 MB from the MEM/NET files recovers
F1 to 0.97-0.995 on all four topologies. **But that only works because the CPU file
happens to be collected first** - change the order and it breaks.

### Three candidate fixes

| | effect | status |
|---|---|---|
| **`STRESS_TYPES="3,2,1"` - collect NET, MEM, CPU** | for a CU-only run this **fully fixes it**: all 3 files get a clean baseline because the CPU stress leaks at the very end with nothing after it. Free, no code change, just an env var. For a 14-entity run it is only partial - within the CPU block the first entity's cross-effect (+0.95 MB) lands on the other 13. | **TRY THIS FIRST** |
| `MALLOC_ARENA_MAX=4` + `MALLOC_TRIM_THRESHOLD_` | the arenas are never created, nothing to subtract | untested |
| warm-up CPU stress at run start, discarded | offset becomes uniform across every file, so a flat subtraction is principled not lucky | validated by the saturation test |
| variance floor on `mem_bytes` (model side) | also fixes the +18.09 MB/UE topology drift | not implemented, not in this repo |

Nothing is set today: no `MALLOC_*` anywhere, so glibc allows **8 x 56 = 448 arenas**.
Start at 4, not 2 - fewer arenas means more lock contention, and the test must measure
both the leak **and** whether cpu/net throughput changed.

Open question: `srscu0` reports only 1 thread for the `gnb` process, so confirm where the
arena growth actually comes from before committing to this theory.

### Scripts added

```
run_cu_sweep.sh        TOPOS="1 4 7 10"; EXPECTED_PCIS + radio guard + bring-up retry x3
cu_status.sh           status from logs alone
stress_watch.sh        OOM / early-exit / delivered-resource watcher (cgroup memory.events)
saturation_test.sh     TOPO=4 ROUNDS=3; the leak-saturation experiment
```

### Artifacts

`https://claude.ai/artifact/H9tGHqiYw6VHz4aMjfzdC6` - CU traces with the RECOVERY phase,
plus an old-vs-new cu10 comparison. **Still shows the quarantined dead-radio files -
needs rebuilding from the 12 good ones.**

---

---

## 6e. The 1.27 MB is LIVE memory - all removal attempts failed (01 Nov 2026)

### Correction 1: it is NOT caused by CPU stress specifically

Earlier sections say "CPU stress leaves 1.2 MB". Wrong. A second collection with the
order reversed (`STRESS_TYPES="3,2,1"`) shows it is **the first heavy stress of either
CPU or MEM**. Whichever runs first creates it; the second adds nothing. NET never does.

```
topo    NEW order (NET,MEM,CPU)            OLD order (CPU,MEM,NET)
cu1     NET->MEM +0.03  MEM->CPU +1.20  |  CPU->MEM +1.20  MEM->NET +0.01
cu4     NET->MEM +0.02  MEM->CPU +1.11  |  CPU->MEM +1.30  MEM->NET -0.07
cu7     NET->MEM +0.05  MEM->CPU +1.22  |  CPU->MEM +1.08  MEM->NET +0.03
cu10    NET->MEM -0.01  MEM->CPU +1.23  |  CPU->MEM +1.24  MEM->NET -0.04
```

### Correction 2: reordering helps but does not eliminate it

`test_csv_cu_reorder_1cu{1,4,7,10}du_11gb` - 12 files, collected 31 Oct 23:39 -> 01 Nov 04:18,
`STRESS_TYPES="3,2,1"`, all verified healthy (radio up, tx/rx 1.0044, 70 % PCI live).

```
OLD (CPU,MEM,NET)   CPU clean · MEM +1.2 · NET +1.2    1 of 3 files clean
NEW (NET,MEM,CPU)   NET clean · MEM clean · CPU +1.2   2 of 3 files clean
```
The offset moved onto the CPU file, which has a 22x detection signal and is the most
tolerant of a memory shift. **Worth running the LOO on this set before anything else.**

### Correction 3: the allocator theory is DEAD - four experiments

```
configuration                   step after stress   recovered
untuned (glibc 2.35 default)        +1.271 MB           -
MALLOC_ARENA_MAX=4                  +1.286 MB           -
GLIBC_TUNABLES mxfast=0             +1.274 MB           -
jemalloc + background_thread        +1.282 MB           -
malloc_trim(0) on demand            +1.258 MB      0.008 MB
```

jemalloc's background thread madvises any page idle 5 s back to the OS automatically and
found nothing. `malloc_trim(0)` - called from inside the process via an LD_PRELOAD SIGUSR1
handler, no gdb - reported "memory WAS released" but returned **0.008 MB of 1.258 MB**.

**The memory is genuinely allocated and in use by srsRAN** - buffers, contexts or queues
that grow once under load and stay. It is not fragmentation, not fastbins, not unreturned
arenas. No allocator-level fix can exist. Do not retry this avenue.

It still **saturates**: stressing the same CU 3x gave +1.271, +0.105, +0.001 MB.

### What is actually left

| | |
|---|---|
| **warm-up stress at run start, discarded** | makes every file carry the same offset so it cancels. Guaranteed, ~5 min/run |
| **variance floor on `mem_bytes`** (model side) | also fixes the +18.09 MB/UE topology drift, which no collection change touches |
| restart between windows | works (+0.10 MB) but abandons the no-restart methodology |

### Files added for these experiments (all new, nothing existing edited)

```
alloc_libs/libjemalloc.so.2        extracted from ubuntu:22.04
alloc_libs/trim.c, trim.so         LD_PRELOAD, malloc_trim(0) on SIGUSR1
docker-compose-cu-1cu4du-{malloc,mxfast,jemalloc,trim}.yaml
experimental_phase0/start_setup_1cu4du_{malloc,mxfast,jemalloc,trim}.sh
experimental_phase0/trim_test.sh
experimental_phase0/saturation_test.sh   TOPO/ROUNDS/OBS/TAG/SETUP all env-driven
```
Logs and samples: `data_fs_plane/{saturation,malloc,mxfast,jemalloc,trim}_{test.log,samples.csv}`

`run_cu_sweep.sh` now takes `TOPOS`, `STRESS_ORDER`, `OUT_PREFIX`.

---

## 7. Stress injection — as it is today

`scrapper_prometheus_backup.py:780-820`. `intensity = random.randint(85, 95)` per
experiment, logged in `stepStress`.

```
CPU:  docker exec <c> stress-ng --cpu 4 --cpu-load <intensity> --timeout 300s
MEM:  docker exec <c> stress-ng --vm 1 --vm-bytes <mb>M --timeout 300s
      mb = int(intensity/100 * 512)   ->  435-486 MB
NET:  docker exec <c> tc qdisc replace dev <iface> root netem loss <loss>%
      loss = NET_LOSS_BASE + NET_LOSS_SCALE * intensity/100
```

Current runs use `NET_LOSS_BASE=4.0 NET_LOSS_SCALE=0.0` (and the `_CU` pair the same),
so loss is flat 4.00 %. The older varue runs used CU ~2.5 %, DU 4.4–4.8 %.

Cleanup in the `finally` block: `pkill -9 stress-ng`, `tc qdisc del dev <iface> root`.

### Observations for the senior (text agreed, not applied to code)

1. More UEs means more I/Q samples to copy and sum, costing extra CPU and memory — that
   cost may be showing in metrics attributed to the RAN.
2. A stress asks for a fixed amount of CPU or memory but only what is free is given, so
   the stress that lands can be smaller than labelled; if it pushes past the memory limit
   the kernel OOM-kills it, so the fault ends early and may never show in the data while
   the label still says stress.
3. Spotlight injected for only a few milliseconds, because a short stress has a short
   cool-down — it leaves little residue, so the next normal period is genuinely normal.
4. We inject for a long duration, so the cool-down is long too, and the residue can carry
   into the normal period that follows.

### Actions

1. Measure the residue of each stress in the normal period that follows it.
2. Check during injection whether the requested CPU or memory is actually being given.
3. Check whether any stress is being OOM-killed before it finishes.
4. Check that the chosen intensity is suitable for each stress type.

---

## 8. Broker — how cell sharing works

Two implementations:

| | `zmq_broker_sync.c` (350 lines) | `gnuradio_broker.py` (110 lines) |
|---|---|---|
| Model | synchronous, zero buffering | hwm-buffered |
| Throughput | ~150 MB/s | 110–146 MB/s |
| CPU | 160 % | 55 % |
| Broadcast | generation counter | GNU Radio fan-out |
| Uplink | parallel barrier fetch, length matched | `blocks.add_cc(1)` |

**Protocol.** `cf_t` = 8 B. DU TX is `ZMQ_REP` and binds; UE RX is `ZMQ_REQ` and connects.
UE TX is `ZMQ_REP` and binds; DU RX is `ZMQ_REQ` and connects. The consumer pulls.

**GNU Radio flowgraph.** One `zeromq.req_source(du_tx)` fanned to N `rep_sink`s — that is
the downlink copy. N `req_source`s → `blocks.add_cc(1)` → one `rep_sink(du_rx_bind)` —
that is the uplink sum. **The DU side is a single stream regardless of UE count**; the
fan-out exists only on the UE side. The broker carries 4 stream-equivalents at 1 UE and
8 at 3 UEs — 2×, not 3×.

`add_cc` is always inserted, even for a single UE (where it is a pass-through). Omitting
it removes one buffer stage and the lone UE then fails to attach.

**hwm.** 1 deadlocks. 64 works for 1–2 brokers. 256 needed for 3. Marginal at 4.
Default is `GR_HWM=64` at `start_setup_broker.sh:24`.

No `taskset` or CPU pinning anywhere — only commented-out `cpuset:` lines in
`docker-compose-cu++.yaml`.

---

## 9. Model normalisation

This lives in the user's dashboard, **not in the repo** — `fn_pool` does not appear
anywhere under `/home/oran4/topaz/topaz-latest`.

```
input:   x_scaled   = (x - median_train) / IQR_train
scoring: lift_score = sqerr / feat_norm        (du_fn_pool[f], cu_fn_pool[f])
```

`mem_bytes` training IQR is ≈ 0.056 % of the mean. The multipliers ×60 (DU) and ×20000
(CU) were swept against the test labels — i.e. tuned on test data.

History of the mem_bytes fix: `du_fn_pool ×20 → ×60`, `cu_fn_pool ×20000`, plus an
input-scaler attempt that broke the CU (0.998 → 0.53) and was reverted.

**Recommended model-side fix, not implemented:** per-entity normalisation, or a variance
floor on `mem_bytes`.

---

## 10. Artifacts

| URL | Title | Source file |
|---|---|---|
| `https://claude.ai/artifact/3Ppd9UjC4HWgzqoWKq8yNA` | Baseline Drift by Topology | `experimental_phase0/baseline_drift.html` (~1.09 MB, v14) |
| `https://claude.ai/artifact/9yZtHAd9PZSYjQyrLNDEWj` | Cell Sharing Paths | scratchpad `zmq_vs_broker.html` |
| `https://claude.ai/artifact/4SSnNMJwNA7fazm5fR4626` | Stress Injection Redesign | scratchpad `injection_redesign.html` |

**Baseline Drift** contains: the formula block; 5 drift tables (cpu / mem_byte / mem_pct /
net_tx / net_rx × 14 entities); "What an extra UE costs" (pooled by UE count, per-DU
ordered by UE count, CU by total UEs); "Which is affected more — CU or DU"; "Why memory
scales this way — the functional split" (RRC/NGAP/F1AP/E1AP/PDCP/GTP-U at the CU;
RLC/MAC/HARQ/PHY at the DU); and the per-file traces.

Its plot format — reverted to on request and to be kept — is: **one group per CSV file,
92 px canvas panels, 5 metrics plus 2 net_tx-vs-net_rx overlays (baseline file, test file)
= 294 panels, red stress wash, hover tooltips, Mbps for network.** A format grouped by
metric with shared zoom/pan and amber wash was built as v13 and reverted.

Read-only reference artifacts: `JEnFPWGNFSFh5dzHZ2puDR` (dashboard type and the mem_bytes
fix history), `2Esi9K5WxRJLoi8CzQBZFq` (CU Metric Traces design), `UhdcS6yYmUkmypoNdeXmjc`
(CU Stress Response design).

---

## 11. Open items

- The stack from the last cu4 window may still be up and idle (21 containers at the last
  check). Teardown was not performed.
- Per-entity normalisation / variance floor on `mem_bytes` — recommended, not implemented.
- `COLLECTION_NOTES.md` records hwm per topology and the fact that DU `cpu` / `net_tx` /
  `net_rx` are **not comparable across collections**.
- `DATASET_CONTEXT.md` and `scrapper_prometheus_backup.py` carry uncommitted modifications.

---

## 12. Where the rest of the context lives

- `experimental_phase0/COLLECTION_NOTES.md` — per-collection hwm and comparability notes.
- `experimental_phase0/data_fs_plane/DATASET_CONTEXT.md` — dataset description.
- `experimental_phase0/claude_memory/` — copy of Claude's persistent memory files.
- `CLAUDE.md` (repo root) — the standing rules, auto-loaded by every Claude session.
- Full session transcripts: `~/.claude/projects/-home-oran4-topaz-topaz-latest/*.jsonl`
  (large; backed up outside git — see `backup_claude_context.sh`).

---

## 6f. The 1.27 MB residue — ROOT CAUSE FOUND (01 Nov 2026)

**It is not srsRAN memory. It is kernel dentry/inode slab created by `docker exec`.**

Supersedes the earlier conclusion in §6e ("memory is genuinely in use by srsRAN").
That conclusion was wrong — it was inferred from four failed allocator experiments,
all of which target userspace `anon` and therefore could never have worked.

### Mechanism

`scrapper_prometheus_backup.py` injects stress with (lines 792, 805):

```
docker exec <container> stress-ng --cpu 4 --cpu-load N --timeout Ns
docker exec <container> stress-ng --vm 1 --vm-bytes M --timeout Ns
```

`docker exec` runs stress-ng **inside the target's cgroup**. Loading the binary and
its 15 shared libraries populates the dentry and inode caches, which are charged to
that cgroup as `slab_reclaimable`. The slab is never returned, because the container
has ~700 MB headroom and reclaimable slab is only dropped under memory pressure.

The collected feature is `container_memory_usage_bytes - container_memory_cache`
= `memory.current - page_cache`. **Slab is not page cache, so it is not subtracted.**

### Proof — container running only `sleep infinity`, no srsRAN at all

```
             working_set      anon        slab_reclaimable
BASELINE        794,624      98,304          336,136
AFTER_CPU1    2,039,808      98,304        1,583,768   +1,245,184 B = +1.187 MB
AFTER_CPU2    2,048,000      98,304        1,591,768   +0.008 MB
AFTER_CPU3    2,056,192      98,304        1,599,768   +0.008 MB
AFTER_MEM1    2,052,096      98,304        1,601,768   -0.004 MB
AFTER_MEM2    2,052,096      98,304        1,603,768    0.000 MB
```

`anon` does not move by one byte. Reproduced on `srsran:split_8_zmq`, kernel 5.15.
Magnitude (+1.187 MB) and saturation shape match the CU residue (+1.271 -> +0.105 -> +0.001).

### Every prior observation is explained

| Observation | Explanation |
|---|---|
| 4 allocator fixes failed | all target userspace anon; this is kernel slab |
| `malloc_trim(0)` returned 0.008 of 1.258 MB | that 0.008 was noise; trim cannot touch slab |
| saturates after first stress | dentry/inode cache for stress-ng + libs fills once |
| NET stress never triggers it | `tc` is one small pre-existing binary, far fewer new dentries |
| unstressed DUs gain ~0.95 MB | `purge_residual_stress()` (L259-260) runs `docker exec pkill` + `tc qdisc del` on **every** container |
| training data never shows it | training injects no stress, so no `docker exec` ever happens |
| subtracting `container_memory_cache` did not help | `container_memory_cache` is 0; the residue is slab |

### Fix — change the feature, no recollection needed

Use `container_memory_rss` (= cgroup `anon`) instead of `usage_bytes - cache`.
Measured live, same instant:

```
srscu0   usage-cache = 2246.971 MB   rss = 2237.391 MB   slab+pgtbl+kstk = 9.581 MB
srsdu0   usage-cache = 2487.124 MB   rss = 2475.463 MB   slab+pgtbl+kstk = 11.661 MB
```

`container_memory_rss` is already exported by cadvisor (verified present in
`/metrics`). It was flat across all five stresses in the probe above.

Note kernel is 5.15, so cgroup-v2 `memory.reclaim` does not exist — on-demand slab
drop is not available. Switching the metric is the fix.

### Unaffected

The per-UE memory law (`srscu0_mem = 2.089347 + 0.017681 x N_ue`, R2 = 0.999995) is
anon and is real RAN behaviour. It stands.

Probe script: `scratchpad/slabprobe.sh` (session-local; re-creatable from this section).

### 6f.1 Validation on cu7 (01 Nov 2026, 12:12-12:32)

Fresh 1CU+7DU stack, live radio (srsdu0 eth0 tx 147 MB/s), traffic generator running.
Exact scrapper stress commands. 571 samples @2 s. No dataset written.
Probe: `scratchpad/rss_probe_cu7.sh`, data `scratchpad/rss_probe_cu7.csv`.

```
QUIET-PHASE RESIDUE (last 60 s of each quiet phase, MB)
                       rss      usage-cache    slab_reclaimable
BASELINE          2367.775        2376.350            2.763
POST_CPU          2367.783        2377.691            4.006
POST_MEM          2367.783        2377.619            4.008

POST_CPU - BASELINE    rss +0.008   usage-cache +1.341   slab +1.242
POST_MEM - POST_CPU    rss +0.000   usage-cache -0.072   slab +0.002
POST_MEM - BASELINE    rss +0.008   usage-cache +1.269   slab +1.244
```

+1.269 MB reproduces the historical 1.27 MB. 98% is slab_reclaimable.
Step lands entirely on the FIRST CPU stress; MEM adds +0.002 (saturation reproduced).

```
STRESS SIGNAL (peak minus preceding quiet mean, MB)
MEM_STRESS   rss +543.658   usage-cache +545.248    (99.7% retained)
CPU_STRESS   rss   +8.401   -> decays to +0.008
```

Quiet-phase stability: rss is byte-identical across all 90 BASELINE samples
(min = max = 2367.775) and all 90 POST_CPU samples (min = max = 2367.783).
usage-cache spans 2376.270-2376.802 in BASELINE alone (0.53 MB).
rss variance is below the training noise floor (0.216 MB sd).

VERDICT: switching the memory feature to `container_memory_rss` removes the
residue (159x) while retaining the MEM anomaly at 99.7% amplitude. Fix validated.

---

## 6g. The drop was incomplete — cu10 exposed it (01 Nov 2026, 23:0x UTC)

The `drop_caches=2` fix from §6f worked, but it was called **once** and at the
wrong point, so window 1 of each topology never reached the slab floor.

### What the slabfix sweep actually produced

`test_csv_cu_slabfix_1cu{1,4,7,10}du_11gb`, 12/12 files, sweep 18:31–23:06 UTC.
srscu0 NORMAL-phase mean of `usage − cache`, MB, window order CPU → MEM → NET:

```
            win1 CPU   win2 MEM   win3 NET    w2-w1    w3-w2    w3-w1
1cu1du      2260.821   2260.152   2260.090   -0.669   -0.062   -0.731
1cu4du      2317.641   2316.982   2317.011   -0.659   +0.028   -0.630
1cu7du      2374.973   2373.915   2373.901   -1.059   -0.013   -1.072
1cu10du     2435.260   2432.463   2430.815   -2.797   -1.648   -4.445
```

The original **+1.27 MB step UP after CPU stress is gone** — every transition is
negative or zero. But a new downward drift replaced it, and it is entirely a
drop-timing artifact, visible in the `[SLAB-DROP]` log:

```
1cu4du   4.789 -> 0.945 MB   2.450 -> 0.310   1.823 -> 0.313
1cu7du   4.793 -> 1.315 MB   2.833 -> 0.377   1.881 -> 0.303
1cu10du  4.792 -> 4.792 MB   6.088 -> 1.992   3.494 -> 0.333   <-- freed NOTHING
```

### Mechanism

`drop_caches=2` frees only **clean, unreferenced** dentries/inodes. Window 1's
drop fires in the `STACK_ALREADY_UP` branch, right after `verify_pci_coverage()`
— on 1cu10du that was 24 s after bring-up, with the RAN and the traffic
generator still touching those files. Nothing was reclaimable, so the call
freed zero and window 1 opened 4.4 MB above the floor windows 2–3 reached.
Windows 2+ get their drop at the end of a 180 s cooldown, which is quiet enough
for one pass to succeed.

A single pass is not the problem per se — tested live, one pass took 3.238 →
0.328 MB when the box was idle. The problem is one pass **at a busy moment**.

### Fix applied (backup: `scrapper_prometheus_backup.py.pre_dropretry.bak`)

1. `drop_kernel_caches()` now **retries until the floor is reached**, up to
   `SLAB_DROP_PASSES` (8) passes `SLAB_DROP_WAIT` (5 s) apart, stopping on the
   **level** (`SLAB_FLOOR_MB`, 0.6) and never on "this pass freed little" — a
   pass that frees nothing while slab is high means references are still held,
   which is exactly when another pass is needed. Logs every pass and ends with
   `AT-FLOOR` or a warning `ABOVE-FLOOR`.
2. Called once more **immediately before Phase 2 (NORMAL)**, for every window,
   whatever path got there — bring-up, cooldown, or a skipped warmup. Followed
   by `SLAB_SETTLE_SEC` (15 s) so NORMAL does not open on the post-drop
   transient. The two older call sites are kept as harmless pre-cleans.
3. `FETCH_INTERVAL` is now env-overridable (default 1.0, unchanged).

Verified live 23:20 UTC against the running 1cu10du stack, worst case (execs
then drop immediately): `pass 1/8 0.924MB` → `pass 2/8 0.291MB` → `AT-FLOOR
after 2 pass(es) in 5.91s`. The old code would have stopped at 0.924.

### Everything else was checked and is unchanged

Pre-fix vs post-fix NORMAL means, srscu0/srsdu0: `net_tx`/`net_rx` identical to
4 significant figures, `cpu_pct` and `fs_write` within their own noise,
`fs_read` 0. No disk-read burst from the drop. Phases exact (600/300/180 at
cu1/cu4). The `srsdu*` +0.73–0.92 MB rise across windows is **pre-existing and
identical pre- and post-fix** — srsRAN DU settling, present in training too,
and inside the DU training IQR of ~1.12 MB.

### Sampling cadence — separate, pre-existing, unresolved

```
training  dl_udp_50h    1.270 s/row      test  1cu1du   1.001 s/row
training  1cu10du_50h   1.256 s/row      test  1cu4du   1.001 s/row
                                         test  1cu7du   1.08-1.10 s/row
                                         test  1cu10du  ~1.23 s/row
```

Test is sampled 21–27 % faster than training, identical pre- and post-slabfix,
and topology-dependent. Cadence is `max(FETCH_INTERVAL, query_latency)`;
cu7/cu10 are latency-bound. The model side confirmed `WINDOW_LEN=64`,
`ROLL_WINDOW=64`, `BASE_ALPHA=0.05`, `BLOCK_LEN=250` are **pure row counts**,
never seconds — so the same window spans 27 % less wall-clock on test than on
train. Setting `FETCH_INTERVAL=1.27` would make every topology uniform at
training's cadence (cu7's 1.09 s latency fits underneath). **Not applied** — it
confounds attribution with the slab fix, and its effect is unproven.

### Open disagreement with the model side

They report the mechanism is the absolute `mem_bytes` level: a synthetic
constant offset injected into a clean file saturates the detector past ±1.2 MB,
safe zone ±0.5–0.75 MB. Unresolved contradiction:

```
checkpoint cu0_7du, leave-one-out pooled training reference
  cu1_du2 srscu1 2262.020 + cu3_du6..9 srscu3 2318.950 + cu0_10du srscu0 2432.938
  POOLED n=429,703  median 2318.950  IQR 170.643  sd 70.921
  test 1cu7du srscu0 NORMAL 2374.973   ->  +56.023 MB from its own reference
  and it scores F1 0.995
```

A file 56 MB from its reference scores clean while a 1.2 MB shift allegedly
saturates. Either the model is self-referencing (64-row forecast window — then a
constant added to every row is perfectly predictable and should change nothing),
or their injected offset did not cover the first 64 rows / the 250-row
calibration block, making it a **step** rather than a level. Asked for the
per-row error trace, rows 0–300, offset vs no-offset. Not yet answered.

Also unexplained: `mem_pct` and `mem_bytes` are the same number (mem_pct =
mem_bytes / 67.57e9 × 100, relative IQR identical at 4.716e-03), yet their
attribution puts `mem_pct` under 1.3x and `mem_bytes` at 26–141x.

Confirmed by them: F1 ≈ 0.53 is **saturation, not weak detection** —
specificity exactly 0, every NORMAL row flagged (predict-everything F1 on these
files is 0.499–0.506).

### Collection running

Started 23:21:34 UTC 01 Nov 2026, pid 153004:

```
OUT_PREFIX="test_csv_cu_dropfix" TOPOS="1 4 7 10" STRESS_ORDER="1,2,3" \
  nohup ./run_cu_sweep.sh > data_fs_plane/sweep_cu_dropfix_stdout.log 2>&1 &
```

Same parameters as the slabfix sweep (srscu0 only, 600/300/180/180, 11 Gb,
`FETCH_INTERVAL` left at 1.0) with only the drop-retry change. Output
`data_fs_plane/test_csv_cu_dropfix_1cu{1,4,7,10}du_11gb`, 12 files. ETA
~03:50 UTC 02 Nov. Status: `tail data_fs_plane/sweep_cu_recovery.log`, and
`grep SLAB-DROP data_fs_plane/scrapper_cu_recovery_1cu*.log` must show
`AT-FLOOR` for all 12 windows.

The 12 `test_csv_cu_slabfix_*` files are **kept** — they are the evidence for
everything above.

---

## 6h. The 3.3 s/row cadence collapse and the 273-row files (02 Nov 2026)

### Symptom
The first 4CU restart sweep (`test_csv_4cu_restart_11gb`, 18:03 Nov 2) wrote files
with **273 rows, not 900**: NORMAL 178-193, ANOMALY 89-99 across srscu0-3.

### Root cause: rows = seconds / cadence
Phases were bounded by **wall clock**, never by rows
(`while (time.time() - start_time) < duration_sec`). NORMAL 600 s + ANOMALY
300 s = 900 s of wall time, so the row count was always `900 / cadence`:

| cadence | rows per file |
|---|---|
| 1.00 s/row | 900  (the dropfix sweeps) |
| 1.14 s/row | 788  (`test_csv_4cu_norestart_11gb`, 24 Oct) |
| 3.30 s/row | 273  (this run) |

No samples were dropped. The window still ran its full 900 s; it just ticked
3.3x slower. The old 900-row files and the 273-row files are the same 900 s.

This matters because `ndt_threshold.py` counts **rows**, not seconds:
`ROLL_WINDOW=64` would eat a third of a 180-row NORMAL segment and
`BLOCK_LEN=250` exceeds either segment, so block evaluation cannot run at all.

### Why the tick was 3.3 s -- three wrong hypotheses first
Recorded so they are not retried:
1. **50-connection cap** (`TCPConnector(limit=NUM_WORKERS)`). Wrong. Measured on
   the real 541 queries: limit=50 -> **0.61 s**, unlimited -> **0.66 s**.
   Unlimited is *slower*. `PROM_CONN_LIMIT=0` was a net negative and is reverted.
2. **`fix_queries_with_ids()` regex rewrite.** Wrong -- the rewritten form is
   faster (0.59 s vs 0.76 s for 541 queries).
3. **Prometheus being slow** (11 GB data dir). Wrong -- 541 queries in 0.6 s
   even under load.

### Actual cost, measured on the live box
| component | cost |
|---|---|
| 541 Prometheus queries (limit=50) | 0.54 - 0.61 s |
| `check_rrc_release_once()`: 10x `docker logs --tail 100`, **sequential, blocking the event loop, every row** | 0.55 - 0.65 s |
| row build + influx + CSV write | ~0.03 s |

The RRC check was ~half the tick. It is **not** a regression -- it is present at
HEAD and was already per-tick when cadence was 1.14 s. It scales with UE count,
so the 10-UE topologies pay the most.

Note the load floor: the idle RAN stack alone (no iperf, no stress) consumes
**35.5 of 56 cores** (srsdu 10x ~200%, srsue 10x ~137%, srscu 4x ~40%), load
average ~58. Adding 40 iperf flows at 11 Gb plus stress-ng pushes the box past
saturation and starves the Python event loop -- which is why the tick inflated
under window load but measured ~1.2 s between windows.

### Fixes applied (backup: `scrapper_prometheus_backup.py.pre_tickfix.bak`)
1. **RRC check off the hot path.** Runs via `asyncio.to_thread` concurrently
   with the Prometheus/Influx gather, and only every `RRC_CHECK_EVERY` (10)
   ticks. RRC flags are sticky/latched, so sampling cannot lose a release.
   Measured end to end: **1.29 s -> 0.61 s per tick**, identical work.
2. **Row-bound phases.** `ROW_BOUND_PHASES=1` (default) runs a phase until its
   row target is met, capped at `PHASE_MAX_STRETCH` (3.0) x nominal duration so
   a wedged stack still terminates. Explicit targets via `NORMAL_ROWS` /
   `ANOMALY_ROWS` / `RECOVERY_ROWS` win over the `duration/FETCH_INTERVAL`
   estimate. **Row count is now decoupled from cadence.**
3. **`PROM_CONN_LIMIT` reverted to the 50 default** (measured faster).
4. **Cadence is now answerable from the log**: `[CADENCE]` every 100 rows
   (tick work, actual s/row, target) and `[PHASE-END]` with rows-vs-target,
   warning-level if short. The `projected rows this phase` field on the
   `[CADENCE]` line is stale wall-clock arithmetic -- ignore it under row-bound
   phases.

Verified live 20:28 Nov 2: `row 100 | tick work 0.62s | actual 1.26s/row |
target 1.27s`.

### Launcher bug: mixed compose projects
`run_4cu_restart.sh` brought the stack up with `-p srsran` while the scrapper
tears down with `-p topaz-latest` (derived from `basename(BASE_DIR)`). A
teardown with the wrong project **silently does nothing**. Both are now
`topaz-latest`. This also cost a teardown attempt during the 02 Nov rebuild.

### Slab drop disabled for restart-mode collections
`SLAB_DROP_ENABLED` (default 1, unchanged for existing runs). Set to **0** for
`test_csv_4cu_restart_noslab_11gb`: the drop_caches machinery of 6f/6g exists
for NO_RESTART mode, where the cgroup survives between windows and the
docker-exec slab accumulates. In restart mode the cgroup is destroyed and
recreated per window, so the slab cannot carry over -- the drop is redundant and
is a host-wide dentry eviction mid-run. When 0, `drop_kernel_caches()` logs and
returns, and the `SLAB_SETTLE_SEC` wait is skipped.

`purge_residual_stress()` is **kept**: only its `[RESIDUE]` memory-baseline line
is residue-related (observation only, alters no data); the rest clears leftover
netem qdiscs and stray stress-ng processes, which is leak safety. Its silence
across 42 windows is the evidence that restart alone handles the residue.

### Infra note -- Prometheus history lost
During the 02 Nov from-scratch rebuild, `docker compose down --remove-orphans`
also removed **prometheus and cadvisor**: both are started by `docker run` in
`start_setup_*.sh`, not by compose, so they counted as orphans. Restored with
the documented commands. Prometheus' TSDB lived in the container writable layer
(only `setup/prometheus` is bind-mounted, for config), so **the ~11 GB of
history did not survive**. No impact on CSVs or on collection.

**node-exporter is down and should stay down.** 254 of the 874 columns are
node-exporter metrics; all 254 are **identically zero in the 24 Oct reference
file too**. Starting it would make test data differ from training.

### Current run
`test_csv_4cu_restart_noslab_11gb`, launched 20:17:41 Nov 2, pid 247003.
4CU+10DU+10UE direct ZMQ, restart per window, fixed 11 Gb, NORMAL+ANOMALY only,
`FETCH_INTERVAL=1.27`, 600+300 = **900 rows/file**, slab drop off.
42 windows x ~28 min -> ETA ~15:45 UTC 03 Nov.
