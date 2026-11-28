#!/usr/bin/env bash
# VARYING-TRAFFIC collection. TRAFFIC_FIXED_GB is deliberately NOT set, so the
# scrapper walks TRAFFIC_DISTRIBUTION on a free-running 15-min clock exactly as
# the 50 h training run did. The clock is NOT paused for the per-window stack
# restart -- traffic keeps flowing, and whatever slot is current when the stack
# comes back is what the next window starts on.
#
# ZERO-TRAFFIC GUARD: test_traffic.py switches 40 flows one at a time over 60 s,
# so a rate change dips by 1/40 = 2.5% and never reaches zero. Verified on the
# existing sets: 0 zero-traffic rows in 33,600 NORMAL rows. The watchdog poll is
# 5 s here (was 30 s) so that a generator death cannot leave a visible hole, and
# every file is checked for zero / sub-20% rows after the run.
#
# PILOT=1 collects 2 windows instead of the full sweep.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
D="$EXP_DIR/data_fs_plane"
PILOT="${PILOT:-0}"
if [ "$PILOT" = "1" ]; then
  OUT="${OUT_DIR:-test_csv_vartraffic_pilot}"; ENTS="srscu0,srsdu0"; STYPES="1,4"; ETA="~1 h (PILOT)"
else
  OUT="${OUT_DIR:-test_csv_4cu_vartraffic_11gb}"
  ENTS="srscu0,srscu1,srscu2,srscu3,srsdu0,srsdu1,srsdu2,srsdu3,srsdu4,srsdu5,srsdu6,srsdu7,srsdu8,srsdu9"
  STYPES="1,2,3,4"; ETA="~26 h (56 windows)"
fi
SW="$D/sweep_vartraffic.log"; HE="$D/health_vartraffic.log"
SCHEMA="$D/test_csv_4cu_norestart_11gb/test_srscu0_CPU_rep1.csv"
export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:-605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b}"
: > "$SW"; : > "$HE"
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$SW"; }
[ -f "$SCHEMA" ] || { log "FATAL: schema ref missing"; exit 1; }

kill_procs(){ ps -eo pid,cmd --no-headers | grep -E "^ *[0-9]+ +python3? .*(test_traffic|scrapper_prometheus)" \
  | grep -v grep | awk '{print $1}' | while read -r p; do kill -9 "$p" 2>/dev/null; done; sleep 2; }
stop_srs(){ n=$(docker ps -aq --filter "name=^srs" | wc -l)
  [ "$n" -gt 0 ] && docker rm -f $(docker ps -aq --filter "name=^srs") >/dev/null 2>&1; sleep 3
  log "  stopped $n srs containers (infra untouched)"; }

# 5 s poll, not 30 s: a generator death must not leave a visible traffic hole.
traffic_watchdog(){ while :; do
    pgrep -f "python3 .*test_traffic.py" >/dev/null 2>&1 || {
      echo "[$(date -u '+%F %H:%M:%S')] traffic generator down -- restarting" >> "$HE"
      nohup python3 "$EXP_DIR/test_traffic.py" >> "$D/traffic_vartraffic.log" 2>&1 & }
    sleep 5; done; }
health_monitor(){ while :; do
    cu=$(docker ps --format '{{.Names}}'|grep -c '^srscu[0-9]'||true)
    du=$(docker ps --format '{{.Names}}'|grep -c '^srsdu[0-9]'||true)
    ue=$(docker ps --format '{{.Names}}'|grep -c '^srsue[0-9]'||true)
    ip=$(docker exec open5gs_5gc ps -eo args 2>/dev/null|grep -c '[i]perf -c'||true)
    gb=$(python3 -c "import json;print(json.load(open('$D/traffic_slot.json'))['gb_window'])" 2>/dev/null||echo '?')
    n=$(ls "$D/$OUT"/*.csv 2>/dev/null|wc -l)
    echo "[$(date -u '+%F %H:%M:%S')] cu=$cu du=$du ue=$ue iperf=$ip rate=${gb}Gb files=$n" >> "$HE"
    sleep 60; done; }

log "================= VARYING-TRAFFIC COLLECTION ================="
log "  traffic : TRAFFIC_FIXED_GB unset -> 25-slot curve, 900 s/slot, SEQUENTIAL"
log "            free-running; NOT paused for the stack restart"
log "  smooth  : 40 flows switched one at a time over 60 s -> 2.5% dip, never 0"
log "  entities: $ENTS"
log "  stress  : $STYPES    window: 300s warmup + 600 NORMAL + 300 ANOMALY"
log "  output  : $D/$OUT"
log "  ETA     : $ETA"
log "=============================================================="

kill_procs; stop_srs
ROOT="$(dirname "$EXP_DIR")"
log "  booting CU"; docker compose -p topaz-latest -f "$ROOT/docker-compose-cu++.yaml" up -d >/dev/null 2>&1; sleep 10
log "  booting DU"; docker compose -p topaz-latest -f "$ROOT/docker-compose-du.yaml"   up -d >/dev/null 2>&1; sleep 15
log "  booting UE"; docker compose -p topaz-latest -f "$ROOT/docker-compose-ue++.yaml" up -d >/dev/null 2>&1; sleep 90
N=$(docker ps --format '{{.Names}}'|grep -cE '^srs(cu|du|ue)[0-9]+'||true)
log "  srs containers: $N/24"; [ "$N" -lt 24 ] && { log "FATAL: bring-up incomplete"; exit 1; }
for i in 1 2 3 4 5 6 7 8 9 10; do
  curl -s --max-time 5 http://localhost:8086/health 2>/dev/null | grep -q '"status":"pass"' && break; sleep 10; done
curl -s --max-time 5 http://localhost:8086/health | grep -q '"status":"pass"' || { log "FATAL: influx not ready"; exit 1; }
log "  influx READY"

health_monitor & HPID=$!
traffic_watchdog & TPID=$!
trap 'kill $HPID $TPID 2>/dev/null; kill_procs' EXIT
sleep 30

T0=$(date +%s)
TEST_OUT_DIR="$OUT" TARGET_ENTITIES="$ENTS" STRESS_TYPES="$STYPES" \
TRAFFIC_VARY="1" \
FLAP_DOWN_SEC="5" FLAP_UP_SEC="5" STRESS_SEC="420" \
WARMUP_SEC="300" NORMAL_SEC="600" RECOVERY_SEC="0" \
EXPECTED_PCIS="1,2,3,4,5,6,7,8,9,10" \
FETCH_INTERVAL="1.27" NORMAL_ROWS="600" ANOMALY_ROWS="300" \
ROW_BOUND_PHASES="1" RRC_CHECK_EVERY="10" SLAB_DROP_ENABLED="0" \
python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated --fault-reps 1 \
    --schema-from "$SCHEMA" 2>&1 | tee -a "$SW"

log "  elapsed: $(( ($(date +%s)-T0)/60 )) min"
log "  --- per-file check (incl. ZERO-TRAFFIC guard) ---"
for f in "$D/$OUT"/*.csv; do
  [ -f "$f" ] || continue
  python3 - "$f" <<'PY' | tee -a "$SW"
import sys,csv,collections,os,statistics
f=sys.argv[1]; rows=list(csv.reader(open(f))); h=rows[0]; dt=rows[1:]
pi=h.index('phase'); tt=h.index('traffic_transition'); ent=os.path.basename(f).split('_')[1]
ph=collections.Counter(r[pi] for r in dt)
ci=[i for i,c in enumerate(h) if f'name="{ent}"' in c and 'container_network_transmit_bytes_total' in c and 'eth0' in c and c.startswith('sum(irate')]
tx=[]
for r in dt:
    try: tx.append(float(r[ci[0]]))
    except: tx.append(None)
v=[x for x in tx if x is not None]
med=statistics.median(v) if v else 0
nz=sum(1 for i,x in enumerate(tx) if x==0 and dt[i][pi]=='NORMAL')
lo=sum(1 for i,x in enumerate(tx) if x is not None and 0<x<0.2*med and dt[i][pi]=='NORMAL')
lvl=len({round(x/5e4) for x in v if x>0})
trans=sum(1 for r in dt if r[tt]=='1')
pc=[i for i,c in enumerate(h) if c.startswith('PCI-')]
live=sum(1 for i in pc if any(r[i] not in ('','0.0','0') for r in dt))
flag='' if (nz==0 and lo==0 and live>0) else '   <-- CHECK'
print(f"  {os.path.basename(f):30s} {len(dt)}r {len(h)}c N={ph.get('NORMAL',0)} A={ph.get('ANOMALY',0)} "
      f"rateLevels={lvl} transRows={trans} ZERO={nz} LOW={lo} PCI={live}{flag}")
PY
done
log "================= VARYING-TRAFFIC DONE ================="
