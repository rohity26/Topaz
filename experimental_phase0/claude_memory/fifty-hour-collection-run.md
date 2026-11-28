---
name: fifty-hour-collection-run
description: The downlink-UDP 50h normal training collection - what it is, how it is run, and how to check on it
metadata:
  type: project
---

`train_normal_dl_udp_50h.csv` in `experimental_phase0/data_fs_plane/` is the normal-mode training set for the 4-CU / 10-DU topology. Started 19:28:53 on 18 Sep 2026, projected finish ~21:30 on 20 Sep 2026. 8 cycles of 25 slots x 900 s = 6.25 h per cycle.

- Downlink-only UDP (iperf **v2**, `iperf -c <ue> -u -b <rate>M`), 10 UEs x 4 sub-flows = 40 flows, clients in `open5gs_5gc`, servers in each UE. Env `IPERF_MODE=udp`.
- Two interfaces on each CU: eth0 faces the DU (F1, where NET stress is injected), eth2 faces the core.
- Both processes run detached with PPID 1 so they survive SSH disconnect.

Health checks that matter, in order of what has actually gone wrong before:
- **RNTI drift** - column names embed RNTI (`PCI-3_RNTI-4601_bsr`). A mid-run UE re-attach silently orphans that DU's 30 columns. Verify all 10 PCIs are on the same RNTI.
- Conservation ratio `eth0_tx / eth2_rx` should sit at 1.0043-1.0045 per CU.
- `traffic_transition = 1` should cover ~10% of rows (60 s window per slot change).

The user's standing constraints on this run: do not disturb the collection (snapshot the CSV with `cp` before analysing), do not combine it with the separate 1.5 h dataset, and do not retrain any model without asking first.

Known issues deferred to after the run: [[deferred-preprocessing-decisions]].
