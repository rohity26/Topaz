#!/usr/bin/env bash
# waits for the DU run (run_vt_mc_dus_small.sh) to finish, then collects the 4 CUs x 4 stresses
cd "$(dirname "${BASH_SOURCE[0]}")"
L=data_fs_plane/chain_cus_after_dus.log
echo "[$(date -u '+%F %H:%M:%S')] waiting for DU run" >> $L
while pgrep -f "[r]un_vt_mc_dus_small.sh" >/dev/null; do sleep 60; done
echo "[$(date -u '+%F %H:%M:%S')] DU run finished; starting CU run" >> $L
ENTITIES="srscu0,srscu1,srscu2,srscu3" ./run_vt_mc_cus_small.sh
echo "[$(date -u '+%F %H:%M:%S')] CU run finished" >> $L
