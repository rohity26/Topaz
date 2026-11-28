#!/usr/bin/env bash
# Small-step varying traffic, DU entities only, one after another: 1cu1du, 1cu2du, 1cu3du, 1cu4du.
cd "$(dirname "${BASH_SOURCE[0]}")"
L=data_fs_plane/sweep_vt_dus_chain.log; : > "$L"
for n in 1 2 3 4; do
  echo "[$(date -u '+%F %H:%M:%S')] START 1cu${n}du DUs" | tee -a "$L"
  ./run_vt_1cu${n}du_dus_small.sh > data_fs_plane/run_vt_1cu${n}du_dus_small.out 2>&1
  echo "[$(date -u '+%F %H:%M:%S')] END   1cu${n}du files=$(ls data_fs_plane/test_csv_vartraffic_1cu${n}du_dus_small/*.csv 2>/dev/null|wc -l)" | tee -a "$L"
done
echo "[$(date -u '+%F %H:%M:%S')] CHAIN DONE" | tee -a "$L"
