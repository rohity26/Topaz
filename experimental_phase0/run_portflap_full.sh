#!/usr/bin/env bash
# PORT-FLAP full collection: 14 entities x stress type 4, restart mode, 11 Gb/window.
#
# Window: 300s warmup (discarded) + 600 NORMAL rows + 300 ANOMALY rows = 900 rows,
# matching test_csv_4cu_restart_noslab_11gb exactly so the two sets are comparable.
#
# Flap: eth0 taken to 100% loss for 5s, released for 5s, repeating (~38 per window).
# Probe 2026-11-11 established the safe band: tx reaches 0 B/s once down >= 3 s, and
# both srscu0 and srsdu9 held 12 s of total loss with ZERO RRC releases.
#
# STRESS_SEC=420 deliberately EXCEEDS the row-equivalent (300 rows x 1.273 = 382 s).
# The phase is row-bound but the flap loop is time-bound; if they coincide and the
# cadence drifts even slightly, the tail rows get labelled ANOMALY with no fault
# actually injected. The extra ~38 s of flapping is collected by nobody and costs
# ~9 min across the sweep.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
D="$EXP_DIR/data_fs_plane"
OUT="${OUT_DIR:-test_csv_portflap_11gb}"
SW="$D/sweep_portflap_full.log"
HE="$D/health_portflap_full.log"
export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:-605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b}"
: > "$SW"; : > "$HE"
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$SW"; }

SCHEMA_REF="$D/test_csv_4cu_norestart_11gb/test_srscu0_CPU_rep1.csv"
[ -f "$SCHEMA_REF" ] || { log "FATAL: schema ref missing"; exit 1; }

health_monitor(){
  while :; do
    cu=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srscu[0-9]' || true)
    du=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srsdu[0-9]' || true)
    ue=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srsue[0-9]' || true)
    ip=$(docker exec open5gs_5gc ps -eo args 2>/dev/null | grep -c '[i]perf -c' || true)
    n=$(ls "$D/$OUT"/*.csv 2>/dev/null | wc -l)
    echo "[$(date -u '+%F %H:%M:%S')] cu=$cu/4 du=$du/10 ue=$ue/10 iperf=$ip files=$n/14" >> "$HE"
    sleep 60
  done
}
traffic_watchdog(){
  while :; do
    pgrep -f "python3 .*test_traffic.py" >/dev/null 2>&1 || \
      nohup python3 "$EXP_DIR/test_traffic.py" >> "$D/traffic_portflap_full.log" 2>&1 &
    sleep 30
  done
}

log "===================== PORT-FLAP FULL SWEEP ====================="
log "  entities : srscu0-3 FIRST, then srsdu0-9 (pinned order)   stress: 4 (FLAP)   reps: 1"
log "  window   : 300s warmup + 600 NORMAL + 300 ANOMALY = 900 rows"
log "  flap     : 5s 100%-loss / 5s clean on eth0  -> ~38 flaps/window"
log "  guard    : STRESS_SEC=420 > 382s row-equivalent (no tail mislabelling)"
log "  restart  : fresh stack at sweep start + full teardown before EVERY window"
log "  output   : $D/$OUT"
log "  traffic  : fixed 11 Gb/window throughout"
log "  ETA      : ~6.4 h"
log "==============================================================="

# --- fresh stack before anything else -------------------------------------
# NOTE: never pass --remove-orphans here. It is not scoped to these compose
# files and has already deleted prometheus + cadvisor once, taking the whole
# TSDB with it.
ROOT="$(dirname "$EXP_DIR")"
log "  killing stray processes"
for pat in "test_traffic.py" "scrapper_prometheus_backup.py"; do
  for pp in $(pgrep -f "$pat" 2>/dev/null); do [ "$pp" = "$$" ] || kill -9 "$pp" 2>/dev/null; done
done
docker exec open5gs_5gc pkill -9 iperf >/dev/null 2>&1 || true
for c in srscu0 srscu1 srscu2 srscu3 srsdu0 srsdu1 srsdu2 srsdu3 srsdu4 srsdu5 srsdu6 srsdu7 srsdu8 srsdu9; do
  docker exec "$c" tc qdisc del dev eth0 root >/dev/null 2>&1 || true
done
log "  tearing stack down"
docker compose -p topaz-latest -f "$ROOT/docker-compose-ue++.yaml" down >/dev/null 2>&1
docker compose -p topaz-latest -f "$ROOT/docker-compose-du.yaml"   down >/dev/null 2>&1
docker compose -p topaz-latest -f "$ROOT/docker-compose-cu++.yaml" down >/dev/null 2>&1
sleep 5
log "  booting CU layer"; docker compose -p topaz-latest -f "$ROOT/docker-compose-cu++.yaml" up -d >/dev/null 2>&1; sleep 10
log "  booting DU layer"; docker compose -p topaz-latest -f "$ROOT/docker-compose-du.yaml"   up -d >/dev/null 2>&1; sleep 15
log "  booting UE layer"; docker compose -p topaz-latest -f "$ROOT/docker-compose-ue++.yaml" up -d >/dev/null 2>&1; sleep 45
N=$(docker ps --format '{{.Names}}' | grep -c '^srs' || true)
log "  fresh stack: ${N}/24 srs containers"
[ "$N" -lt 24 ] && { log "FATAL: stack did not come up"; exit 1; }

health_monitor & HPID=$!
traffic_watchdog & TPID=$!
trap 'kill $HPID $TPID 2>/dev/null' EXIT

T0=$(date +%s)
TEST_OUT_DIR="$OUT" \
TARGET_ENTITIES="srscu0,srscu1,srscu2,srscu3,srsdu0,srsdu1,srsdu2,srsdu3,srsdu4,srsdu5,srsdu6,srsdu7,srsdu8,srsdu9" \
STRESS_TYPES="4" \
FLAP_DOWN_SEC="5" \
FLAP_UP_SEC="5" \
STRESS_SEC="420" \
TRAFFIC_FIXED_GB="11" \
RECOVERY_SEC="0" \
EXPECTED_PCIS="1,2,3,4,5,6,7,8,9,10" \
FETCH_INTERVAL="1.27" \
NORMAL_ROWS="600" \
ANOMALY_ROWS="300" \
ROW_BOUND_PHASES="1" \
RRC_CHECK_EVERY="10" \
SLAB_DROP_ENABLED="0" \
python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated --schema-from "$SCHEMA_REF" 2>&1 | tee -a "$SW"

log "  elapsed: $(( ($(date +%s)-T0)/60 )) min"
log "  --- per-file check ---"
for f in "$D/$OUT"/*.csv; do
  [ -f "$f" ] || continue
  python3 - "$f" <<'PY' | tee -a "$SW"
import sys,csv,collections
f=sys.argv[1]; rows=list(csv.reader(open(f))); h=rows[0]; dt=rows[1:]
pi=h.index('phase'); import os
ent=os.path.basename(f).split('_')[1]
ci=[i for i,c in enumerate(h) if f'name="{ent}"' in c and 'container_network_transmit_bytes_total' in c and 'eth0' in c and c.startswith('sum(irate')]
ph=collections.Counter(r[pi] for r in dt)
z=eps=0; inz=False
if ci:
    for r in dt:
        if r[pi]!='ANOMALY': continue
        try: v=float(r[ci[0]])
        except: continue
        if v==0:
            z+=1
            if not inz: eps+=1; inz=True
        else: inz=False
pc=[i for i,c in enumerate(h) if c.startswith('PCI-')]
live=sum(1 for i in pc if any(r[i] not in ('','0.0','0') for r in dt))
flag='' if (eps>=20 and live>0) else '   <-- CHECK'
print(f"  {os.path.basename(f):34s} {len(dt)} rows {len(h)} cols  N={ph.get('NORMAL',0)} A={ph.get('ANOMALY',0)}  flaps={eps} zeros={z} livePCI={live}{flag}")
PY
done
log "  --- building marked copies (874 cols + flap_down) ---"
python3 "$EXP_DIR/mark_flap_rows.py" "$D/$OUT" "$D/${OUT}_marked" 2>&1 | tee -a "$SW"
log "===================== PORT-FLAP FULL SWEEP DONE ====================="
