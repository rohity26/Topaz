#!/usr/bin/env bash
# CALIBRATION (not a collection): original 4-CU stack (cu++/du/ue++ = 4 CU, 10 DU, 10 UE) + traffic; logs every DU eth0 tx MB/s.
# usage: calib_mc.sh <minutes> [logname]
set -u
cd "$(dirname "${BASH_SOURCE[0]}")"; ROOT="$(dirname "$PWD")"; MIN="$1"; L="data_fs_plane/${2:-calib_mc.log}"; : > "$L"
log(){ echo "[$(date -u +%T)] $*" | tee -a "$L"; }
while ! grep -q done data_fs_plane/calib_1cu1du_load48.log 2>/dev/null; do sleep 10; done
while [ "$(cut -d. -f1 /proc/loadavg)" -gt 14 ] && pgrep -f "[b]ash -c while :" >/dev/null; do sleep 10; done
log "start; load=$(cut -d' ' -f1 /proc/loadavg)"
docker ps -aq --filter name=^srs | xargs -r docker rm -f >/dev/null; sleep 3
for k in cu++ du ue++; do log "up $k"; docker compose -p topaz-latest -f "$ROOT/docker-compose-${k}.yaml" up -d >/dev/null 2>&1; sleep $([ $k = cu++ ] && echo 10 || ([ $k = du ] && echo 20 || echo 90)); done
log "containers: $(docker ps --format '{{.Names}}' | grep -cE '^srs(cu|du|ue)')"
echo '{"epoch":0,"gb_window":11.0,"mbps_per_ue":1.2222,"label":"calib","set_at":"x"}' > data_fs_plane/traffic_slot.json
nohup python3 test_traffic.py >> data_fs_plane/calib_traffic.log 2>&1 &
sleep 60
rd(){ docker exec "$1" cat /sys/class/net/eth0/statistics/tx_bytes 2>/dev/null; }
declare -A P; for i in 0 1 2 3 4 5 6 7 8 9; do P[$i]=$(rd srsdu$i); done; t0=$(date +%s)
for n in $(seq 1 $((MIN*4))); do sleep 15
  t1=$(date +%s); dt=$((t1-t0)); s=""
  for i in 0 1 2 3 4 5 6 7 8 9; do c=$(rd srsdu$i); s="$s du$i=$(( (${c:-0}-${P[$i]:-0})/dt/1000000 ))"; P[$i]=${c:-0}; done; t0=$t1
  log "tx MB/s:$s | load=$(cut -d' ' -f1 /proc/loadavg)"
done
log "done"
