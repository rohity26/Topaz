#!/usr/bin/env bash
# 4CU + 10DU test collection, RESTART mode, fixed 11 Gb/window.
#
# Why this run exists: test_csv_dl_udp_2iface (21 Sep) was collected with
# restart but WITHOUT a fixed traffic volume, so each window carried a
# different offered load. test_csv_4cu_norestart_11gb (24 Oct) has the fixed
# 11 Gb but is NO_RESTART, so it carries the +1.2 MB docker-exec slab residue
# on every CU (srscu0 +1.243, srscu1 +1.184, srscu2 +1.214, srscu3 +1.197).
# This run has both: restart between every window (cgroup teardown wipes slab,
# so the residue cannot form) AND a pinned 11 Gb per window.
#
# Topology: docker-compose-cu++ / -du / -ue++  = srscu0-3, srsdu0-9, srsue0-9.
# DU<->UE is the existing direct ZMQ link. BROKER_SPEC is deliberately unset,
# which makes restart_brokers() a no-op -- no GNU Radio broker anywhere.
#
# Scope: 14 entities x 3 stress types = 42 windows, one scrapper invocation.
# Window: 300 warmup (discarded) + 600 NORMAL + 300 ANOMALY. RECOVERY is OFF
# (RECOVERY_SEC=0), so this reproduces the classic 600+300 window exactly.
# Plus a full stack restart before each. ~24 min/window -> ~17 h total.
#
# SCHEMA guard (this cost a run): setup_schema() builds the column set ONCE at
# startup, from a live InfluxDB query and from `docker ps`. Started against an
# empty box it produced 547 columns instead of 874 -- no PCI columns at all and
# no per-container stress columns -- and every one of the 42 windows would have
# been written that way. Two independent guards now:
#   1. the stack is brought up BEFORE the scrapper is invoked, so the schema is
#      built against a live stack (the scrapper still restarts it per window);
#   2. --schema-from pins the header to the known-good 874-column reference, so
#      a missing InfluxDB field is written as 0.0 and the column survives.
#
# PCI guard: this topology has 10 cells (PCI 1-10), so EXPECTED_PCIS is set
# explicitly to all ten. Getting this wrong is what killed earlier runs -- a
# mismatched expectation burns the retry budget, then "recovers" by bouncing
# the UE layer, which destroys the attach and leaves the window collecting
# with a dead radio and 30 PCI columns of 0.0. Every file is checked for live
# PCI columns after the run so that failure can never be silent again.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
D="$EXP_DIR/data_fs_plane"
SW="$D/sweep_4cu_restart.log"
HE="$D/health_4cu_restart.log"
OUT="${OUT_DIR:-test_csv_4cu_restart_11gb}"

export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:-605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b}"
python3 - <<'PRE' || { echo "PREFLIGHT FAILED"; exit 1; }
import os, sys
if not os.environ.get("INFLUXDB_TOKEN"): sys.exit("missing INFLUXDB_TOKEN")
PRE

touch "$SW" "$HE"
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$SW"; }

# Minute-by-minute stack health. In restart mode the whole stack is recreated
# every window, so "0 containers" is NORMAL for a few minutes and only matters
# if it persists -- the file count in the log tells you which window we are on.
health_monitor(){
  while :; do
    cu=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srscu[0-9]' || true)
    du=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srsdu[0-9]' || true)
    ue=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srsue[0-9]' || true)
    ip=$(docker exec open5gs_5gc ps -eo args 2>/dev/null | grep -c '[i]perf -c' || true)
    n=$(ls "$D/$OUT"/*.csv 2>/dev/null | wc -l)
    echo "[$(date -u '+%F %H:%M:%S')] cu=$cu/4 du=$du/10 ue=$ue/10 iperf_flows=$ip files=$n/42" >> "$HE"
    sleep 60
  done
}

# The generator reads the slot file the scrapper publishes and drives iperf.
# It must outlive every stack restart; it re-detects UE IPs on its own, but if
# it ever exits we restart it rather than silently collect with no traffic.
traffic_watchdog(){
  while :; do
    if ! pgrep -f "python3 .*test_traffic.py" >/dev/null 2>&1; then
      echo "[$(date -u '+%F %H:%M:%S')] traffic generator not running -- (re)starting" >> "$HE"
      nohup python3 "$EXP_DIR/test_traffic.py" >> "$D/traffic_4cu_restart.log" 2>&1 &
    fi
    sleep 30
  done
}

log "====================================================================="
log "4CU RESTART SWEEP START"
log "  topology    : srscu0-3 + srsdu0-9 + srsue0-9 (direct ZMQ, no broker)"
log "  compose     : docker-compose-cu++.yaml / -du.yaml / -ue++.yaml"
log "  entities    : all 14 (scrapper default)"
log "  stress      : CPU,MEM,NET -> 42 windows"
log "  window      : 300s warmup + 600 NORMAL rows + 300 ANOMALY rows (NO recovery)"
log "  restart     : FULL stack teardown+bring-up before EVERY window"
log "  traffic     : fixed 11 Gb/window"
log "  cadence     : FETCH_INTERVAL=1.27 s/row (matches training 1.256-1.270)"
log "  rows/file   : 600 NORMAL + 300 ANOMALY = 900, ROW-BOUND (not wall-clock)"
log "  tick fix    : RRC check in a thread, every 10th row (was blocking, every row)"
log "  slab drop   : DISABLED (SLAB_DROP_ENABLED=0) -- restart destroys the cgroup,"
log "                so the docker-exec slab cannot carry over; no host-wide drop_caches"
log "  prom conns  : default limit=50 (measured 0.61s vs 0.66s unlimited for 541 queries)"
log "  output      : $D/$OUT"
log "  PCI expected: 1-10 (10 cells)"
log "  ETA         : ~17 h"
log "====================================================================="

# --- schema precondition: a LIVE stack before the scrapper starts -----------
SCHEMA_REF="$D/test_csv_4cu_norestart_11gb/test_srscu0_CPU_rep1.csv"
if [ ! -f "$SCHEMA_REF" ]; then
  log "FATAL: schema reference missing: $SCHEMA_REF"; exit 1
fi
log "  schema ref  : $(basename "$SCHEMA_REF") ($(head -1 "$SCHEMA_REF" | awk -F, '{print NF}') columns)"

N=$(docker ps --format '{{.Names}}' | grep -c '^srs' || true)
if [ "$N" -lt 24 ]; then
  log "  only ${N}/24 srs containers up -- bringing the stack up for schema build"
  docker compose -p topaz-latest -f "$(dirname "$EXP_DIR")/docker-compose-cu++.yaml" up -d >/dev/null 2>&1
  sleep 10
  docker compose -p topaz-latest -f "$(dirname "$EXP_DIR")/docker-compose-du.yaml" up -d >/dev/null 2>&1
  sleep 15
  docker compose -p topaz-latest -f "$(dirname "$EXP_DIR")/docker-compose-ue++.yaml" up -d >/dev/null 2>&1
  sleep 45
  N=$(docker ps --format '{{.Names}}' | grep -c '^srs' || true)
fi
log "  stack for schema build: ${N}/24 srs containers"
if [ "$N" -lt 24 ]; then
  log "FATAL: stack did not come up; refusing to build a truncated schema"; exit 1
fi

health_monitor & HPID=$!
traffic_watchdog & TPID=$!
trap 'kill $HPID $TPID 2>/dev/null; pkill -f "python3 .*test_traffic.py" 2>/dev/null' EXIT

T0=$(date +%s)
TEST_OUT_DIR="$OUT" \
STRESS_TYPES="1,2,3" \
TRAFFIC_FIXED_GB="11" \
RECOVERY_SEC="0" \
EXPECTED_PCIS="1,2,3,4,5,6,7,8,9,10" \
FETCH_INTERVAL="1.27" \
NORMAL_ROWS="600" \
ANOMALY_ROWS="300" \
ROW_BOUND_PHASES="1" \
RRC_CHECK_EVERY="10" \
SLAB_DROP_ENABLED="0" \
python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated \
  --schema-from "$SCHEMA_REF" \
  > "$D/scrapper_4cu_restart.log" 2>&1
RC=$?
EL=$(( $(date +%s) - T0 ))

C=$(ls "$D/$OUT"/*.csv 2>/dev/null | wc -l)
log ""
log "====================================================================="
log "4CU RESTART SWEEP FINISHED rc=$RC after $((EL/3600))h$(( (EL%3600)/60 ))m -- ${C}/42 files"
if [ "$C" -ne 42 ]; then
  log "INCOMPLETE. last 20 lines of scrapper_4cu_restart.log:"
  tail -20 "$D/scrapper_4cu_restart.log" | sed 's/^/      /' | tee -a "$SW"
fi
for f in "$D/$OUT"/*.csv; do
  [ -f "$f" ] || continue
  R=$(($(wc -l < "$f") - 1))
  PCI=$(python3 - "$f" <<'EOP' 2>/dev/null || echo "?"
import csv,sys
r=csv.reader(open(sys.argv[1])); h=next(r); rows=list(r)
c=[i for i,x in enumerate(h) if x.startswith("PCI-")]
print(sum(1 for i in c if any(x[i] not in ("","nan","0","0.0") for x in rows)))
EOP
)
  FLAG=""; [ "${PCI:-0}" -lt 10 ] && FLAG="  <-- DEAD RADIO?"
  log "  [check] $(basename "$f"): ${R} rows, ${PCI} live PCI cols${FLAG}"
done
log "====================================================================="
