#!/usr/bin/env bash
# Wait for cu3 to finish, then run cu4 -- unattended overnight.
#
# cu4 is only started if cu3 actually completed all 12 windows. A sweep that
# aborted means something needs a human, and queueing more collection on top of
# it would just produce a second failure to untangle in the morning.
#
# hwm escalation: 64 deadlocked with three brokers, 256 cleared it. Four brokers
# contend harder still, so if cu4's first attempt aborts during bring-up the
# chain retries once at 512 rather than leaving the night idle.
set -u
EXP=/home/oran4/topaz/topaz-latest/experimental_phase0
D=$EXP/data_fs_plane
CHAIN=$D/chain_cu4.log
export INFLUXDB_TOKEN="605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b"

log(){ echo "[$(date -u '+%F %T')] $*" >> "$CHAIN"; }

log "chain armed: waiting for cu3 to finish"
while ps -eo cmd --no-headers | grep -q "[r]un_broker_sweep2"; do sleep 60; done

N=$(grep -c "OK  (" "$D/sweep_gnuradio_cu3.log" 2>/dev/null || echo 0)
log "cu3 sweep ended with $N/12 windows confirmed"
if [ "$N" -ne 12 ]; then
  log "cu3 did NOT complete 12/12 -- NOT starting cu4. Needs a look."
  exit 1
fi
log "cu3 complete. Tearing down for cu4."

for pat in start_setup_broker scrapper_promet test_traffic_varue health_monitor gnuradio_broker; do
  ps -eo pid,cmd --no-headers | grep "[${pat:0:1}]${pat:1}" | awk '{print $1}' | while read -r p; do kill -9 "$p" 2>/dev/null; done
done
ps -eo pid,comm --no-headers | awk '$2=="zmq_broker_sync"{print $1}' | while read -r p; do kill -9 "$p" 2>/dev/null; done
sleep 3
OLD=$(docker ps -aq); [ -n "$OLD" ] && docker rm -f $OLD >/dev/null 2>&1
sleep 5
log "clean: $(docker ps -aq | wc -l) containers"

run_cu4(){
  local HWM=$1
  log "starting cu4 at hwm=$HWM"
  rm -f "$D/sweep_gnuradio_cu4.log" "$D/health_gnuradio_cu4.log" "$D/bringup_br4du.log"
  TOPOLOGIES=4 BROKER_KIND=gnuradio GR_HWM=$HWM \
    OUT_PREFIX=test_csv_gnuradio RUN_TAG=gnuradio_cu4 \
    bash "$EXP/run_broker_sweep2.sh" >> "$D/sweep_gnuradio_cu4_nohup.log" 2>&1
  local rc=$?
  local n=$(grep -c "OK  (" "$D/sweep_gnuradio_cu4.log" 2>/dev/null || echo 0)
  log "cu4 at hwm=$HWM ended rc=$rc with $n/15 windows"
  echo "$n"
}

N4=$(run_cu4 256)
if [ "${N4:-0}" -lt 1 ]; then
  log "cu4 produced nothing at hwm=256 -- almost certainly the flowgraph deadlock. Retrying at 512."
  OLD=$(docker ps -aq); [ -n "$OLD" ] && docker rm -f $OLD >/dev/null 2>&1
  ps -eo pid,cmd --no-headers | grep "[g]nuradio_broker" | awk '{print $1}' | while read -r p; do kill -9 "$p" 2>/dev/null; done
  sleep 5
  rm -rf "$D/test_csv_gnuradio_1cu4du_11gb"
  N4=$(run_cu4 512)
fi

log "CHAIN DONE -- cu3 12/12, cu4 ${N4:-0}/15"
