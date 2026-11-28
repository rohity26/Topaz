#!/usr/bin/env bash
# Wait for the 1cu4du (CU0+DU0) small-step run to finish, then run 1cu1du DU0-only small-step.
cd "$(dirname "${BASH_SOURCE[0]}")"
L=data_fs_plane/sweep_vt_queue.log
echo "[$(date -u '+%F %H:%M:%S')] waiting for run_vt_1cu4du_cu0du0_small" | tee -a "$L"
while pgrep -f "[r]un_vt_1cu4du_cu0du0_small.sh" >/dev/null; do sleep 60; done
echo "[$(date -u '+%F %H:%M:%S')] start 1cu1du DU0-only small" | tee -a "$L"
D=data_fs_plane/test_csv_vartraffic_1cu1du_du_small
[ -d "$D" ] && mv "$D" "${D}_partial_stopped_nov23"
./run_vt_1cu1du_du_small.sh > data_fs_plane/run_vt_1cu1du_du_small.out 2>&1
echo "[$(date -u '+%F %H:%M:%S')] done files=$(ls $D/*.csv 2>/dev/null | wc -l)" | tee -a "$L"
