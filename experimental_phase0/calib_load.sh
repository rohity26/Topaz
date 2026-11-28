#!/usr/bin/env bash
# CALIBRATION with synthetic host load (spinners self-terminate via timeout). NOT a collection.
# usage: calib_stack.sh <1cu10du|1cu1du|...> <minutes> [logname]
set -u
cd "$(dirname "${BASH_SOURCE[0]}")"; ROOT="$(dirname "$PWD")"; N="$1"; MIN="$2"; L="data_fs_plane/${3:-calib_$N.log}"; : > "$L"
log(){ echo "[$(date -u +%T)] $*" | tee -a "$L"; }
docker ps -aq --filter name=^srs | xargs -r docker rm -f >/dev/null; sleep 3
for k in cu du ue; do log "up $k"; docker compose -p topaz-latest -f "$ROOT/docker-compose-$k-$N.yaml" up -d >/dev/null 2>&1; sleep $([ $k = cu ] && echo 10 || ([ $k = du ] && echo 15 || echo 90)); done
log "containers: $(docker ps --format '{{.Names}}' | grep -cE '^srs(cu|du|ue)')"
echo '{"epoch":0,"gb_window":11.0,"mbps_per_ue":1.2222,"label":"calib","set_at":"x"}' > data_fs_plane/traffic_slot.json
nohup python3 test_traffic.py >> data_fs_plane/calib_traffic.log 2>&1 &
SP=${SPIN:-48}; for i in $(seq $SP); do nohup timeout $((MIN*60+120)) bash -c "while :; do :; done" >/dev/null 2>&1 & done; log "spinners=$SP (self-timeout)"
sleep 60
log "sampling DU tx/rx MB/s (du0 and last du), host load, du0 cpu%"
rd(){ docker exec "$1" cat /sys/class/net/eth0/statistics/$2_bytes 2>/dev/null; }
LAST=$(docker ps --format '{{.Names}}' | grep -E '^srsdu' | sort | tail -1)
a0=$(rd srsdu0 tx); a1=$(rd $LAST tx); b0=$(rd srsdu0 rx); t0=$(date +%s)
for i in $(seq 1 $((MIN*4))); do sleep 15
  t1=$(date +%s); c0=$(rd srsdu0 tx); c1=$(rd $LAST tx); d0=$(rd srsdu0 rx); dt=$((t1-t0))
  cpu=$(docker stats --no-stream --format '{{.CPUPerc}}' srsdu0)
  log "du0 tx=$(( (c0-a0)/dt/1000000 )) rx=$(( (d0-b0)/dt/1000000 )) $LAST tx=$(( (c1-a1)/dt/1000000 )) MB/s | du0cpu=$cpu | load=$(cut -d' ' -f1 /proc/loadavg)"
  a0=$c0; a1=$c1; b0=$d0; t0=$t1
done
log "done"
