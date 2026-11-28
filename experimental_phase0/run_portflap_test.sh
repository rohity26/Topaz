#!/usr/bin/env bash
# PORT-FLAP TEST: 2 windows (srscu0, srsdu9), 15 min each.
#   10 min NORMAL (472 rows) + 5 min ANOMALY (236 rows) with 5s loss / 5s clean.
# Purpose is to see the flap in a real CSV before committing to a full sweep.
# Probe 2026-11-11 established the safe band: >=3 s for tx to reach 0 B/s,
# >=12 s before any RRC release, on both CU and DU.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$EXP_DIR")"
D="$EXP_DIR/data_fs_plane"
OUT="${OUT_DIR:-test_csv_portflap_probe}"
SW="$D/sweep_portflap_test.log"
export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:-605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b}"
: > "$SW"
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$SW"; }

SCHEMA_REF="$D/test_csv_4cu_norestart_11gb/test_srscu0_CPU_rep1.csv"
[ -f "$SCHEMA_REF" ] || { log "FATAL: schema ref missing"; exit 1; }

traffic_watchdog(){
  while :; do
    pgrep -f "python3 .*test_traffic.py" >/dev/null 2>&1 || \
      nohup python3 "$EXP_DIR/test_traffic.py" >> "$D/traffic_portflap_test.log" 2>&1 &
    sleep 30
  done
}

log "===================== PORT-FLAP TEST SWEEP ====================="
log "  entities : srscu0, srsdu9        stress: 4 (FLAP)"
log "  window   : 300s warmup + 472 NORMAL rows + 236 ANOMALY rows"
log "  flap     : 5s 100%-loss / 5s clean  -> ~30 flaps per window"
log "  restart  : full stack teardown before each window"
log "  output   : $D/$OUT"
log "  ETA      : ~45 min for 2 windows"
log "==============================================================="

N=$(docker ps --format '{{.Names}}' | grep -c '^srs' || true)
log "  stack now: ${N}/24 srs containers"
[ "$N" -lt 24 ] && { log "FATAL: stack not up"; exit 1; }

traffic_watchdog & TPID=$!
trap 'kill $TPID 2>/dev/null' EXIT

T0=$(date +%s)
TEST_OUT_DIR="$OUT" \
TARGET_ENTITIES="srscu0,srsdu9" \
STRESS_TYPES="4" \
FLAP_DOWN_SEC="5" \
FLAP_UP_SEC="5" \
TRAFFIC_FIXED_GB="11" \
RECOVERY_SEC="0" \
EXPECTED_PCIS="1,2,3,4,5,6,7,8,9,10" \
FETCH_INTERVAL="1.27" \
NORMAL_ROWS="472" \
ANOMALY_ROWS="236" \
ROW_BOUND_PHASES="1" \
RRC_CHECK_EVERY="10" \
SLAB_DROP_ENABLED="0" \
python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated --schema-from "$SCHEMA_REF" 2>&1 | tee -a "$SW"

log "  elapsed: $(( ($(date +%s)-T0)/60 )) min"
for f in "$D/$OUT"/*.csv; do
  [ -f "$f" ] || continue
  log "  $(basename "$f"): $(( $(wc -l < "$f") - 1 )) rows, $(head -1 "$f" | awk -F, '{print NF}') cols"
done
log "===================== PORT-FLAP TEST DONE ====================="
