#!/usr/bin/env bash
# 1cu10du FRONTHAUL topology, UL+DL varying small-step traffic: srscu0 first (4 stresses), then srsdu0..9 (4 stresses each).
cd "$(dirname "${BASH_SOURCE[0]}")"
ENTITIES="srscu0" ./run_vt_fh_bidir_dus_small.sh
KEEP_LOGS=1 ENTITIES="srsdu0,srsdu1,srsdu2,srsdu3,srsdu4,srsdu5,srsdu6,srsdu7,srsdu8,srsdu9" ./run_vt_fh_bidir_dus_small.sh
