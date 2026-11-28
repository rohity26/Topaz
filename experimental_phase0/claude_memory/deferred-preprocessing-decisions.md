---
name: deferred-preprocessing-decisions
description: Two known preprocessing fixes for the downlink-UDP 50h dataset, deliberately deferred until collection finishes (~20 Sep 2026)
metadata:
  type: project
---

Two issues were found in `train_normal_dl_udp_50h.csv` while it was still collecting. The user decided on 19 Sep 2026 to let the run finish untouched and decide at the end rather than restart:

1. **`build_dataset.py` reads the wrong CU interface.** `CADVISOR_PATTERNS` hardcodes `interface="eth0"` for `net_tx`/`net_rx`. With the two-interface CU split, core-side traffic moved to eth2, so CU `net_rx` on eth0 collapsed to ~2% of its old value and `net_ratio` went from 0.978 +/- 0.026 to 45 +/- 24 (pure load signal, the confound that gave CU NET F1=0.00). The correct pair `eth0_tx/eth2_rx` is in the file at 1.0044 +/- 0.005 (cv < 1%), better than the old single-interface ratio. Blocker: `_find_cadvisor_col()` requires `"by (instance)"` in the column name, but the 8 eth2 queries were written in the raw `sum  (irate(...))` form without it.

2. **Sampling is no longer uniform.** Old `train_normal_th3.csv` was 1.001 +/- 0.001 s/row. The current file is 1.279 +/- 0.121 s/row (min 1.000, max 1.894) because a pass over the query file overruns `FETCH_INTERVAL = 1.0` and `max(0, 1.0 - elapsed)` sleeps zero. TopoAR's one-step-ahead prediction assumes a constant step. Rate features are `irate`-derived so they don't scale with the gap; resampling onto a uniform grid in preprocessing would fix the rest.

**Why:** the run was 12 h into 50 h when both were found; restarting would have cost more than fixing in preprocessing, and neither issue corrupts the stored data.

**How to apply:** do not restart collection or edit the scrapper for these. Fix both downstream after the run ends. See [[fifty-hour-collection-run]].
