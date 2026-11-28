#!/usr/bin/env bash
# After queue 1 (1cu4du CU0+DU0, then 1cu1du DU0-only): 1cu2du then 1cu3du, CU0+DU0 only, small-step.
cd "$(dirname "${BASH_SOURCE[0]}")"
L=data_fs_plane/sweep_vt_queue2.log
echo "[$(date -u '+%F %H:%M:%S')] waiting for queue 1" | tee -a "$L"
while pgrep -f "[r]un_vt_queue_1cu1du_du_small.sh" >/dev/null || pgrep -f "[r]un_vt_1cu4du_cu0du0_small.sh" >/dev/null; do sleep 60; done
for n in 2 3; do
  echo "[$(date -u '+%F %H:%M:%S')] start 1cu${n}du CU0+DU0" | tee -a "$L"
  ./run_vt_1cu${n}du_cu0du0_small.sh > data_fs_plane/run_vt_1cu${n}du_cu0du0_small.out 2>&1
  echo "[$(date -u '+%F %H:%M:%S')] end   1cu${n}du files=$(ls data_fs_plane/test_csv_vartraffic_1cu${n}du_cu0du0_small/*.csv 2>/dev/null|wc -l)" | tee -a "$L"
done
