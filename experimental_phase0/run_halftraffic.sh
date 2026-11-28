#!/usr/bin/env bash
# VARYING-TRAFFIC collection, HALF-SPLIT scheme.
#
#   Each window uses TWO slots of TRAFFIC_DISTRIBUTION:
#     rows 1..449   = CURVE[2N % 25]
#     rows 450..900 = CURVE[(2N+1) % 25]
#   The change is walked by test_traffic.py's staggered handover: 40 flows
#   switched one at a time over 60 s, so the offered load is always a weighted
#   average of the two rates -- between them, never above, never zero. Measured
#   over the 50 h training run: 0 zero-traffic rows in 143,836.
#
#   No traffic is generated during the stack restart; the scrapper stops the
#   generator before the teardown and restarts it once the UEs are verified.
#
# PILOT=1 collects 4 windows instead of the full sweep.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$EXP_DIR")"
D="$EXP_DIR/data_fs_plane"
PILOT="${PILOT:-0}"
if [ "$PILOT" = "1" ]; then
  OUT="${OUT_DIR:-test_csv_halftraffic_pilot}"; ENTS="${PILOT_ENTS:-srscu0,srsdu0}"
  STYPES="${PILOT_STRESS:-1,4}"; ETA="~1.9 h (PILOT, 4 windows)"
else
  OUT="${OUT_DIR:-test_csv_4cu_halftraffic_11gb}"
  ENTS="srscu0,srscu1,srscu2,srscu3,srsdu0,srsdu1,srsdu2,srsdu3,srsdu4,srsdu5,srsdu6,srsdu7,srsdu8,srsdu9"
  STYPES="1,2,3,4"; ETA="~26 h (56 windows)"
fi
SW="$D/sweep_halftraffic.log"; HE="$D/health_halftraffic.log"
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

# The SCRAPPER owns the generator: it stops it for each restart and starts it
# again once the UEs are verified. This watchdog is a safety net only, and must
# not fight that -- so it acts only when the stack is fully up.
traffic_watchdog(){ while :; do
    n=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -cE '^srsue[0-9]+' || true)
    if [ "$n" -ge 10 ] && ! pgrep -f "python3 .*test_traffic.py" >/dev/null 2>&1; then
      echo "[$(date -u '+%F %H:%M:%S')] generator down with stack UP -- restarting" >> "$HE"
      nohup python3 "$EXP_DIR/test_traffic.py" >> "$D/traffic_halfsplit.log" 2>&1 &
    fi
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

log "============== VARYING TRAFFIC (HALF-SPLIT) =============="
log "  scheme  : 2 slots per window, switch at row 450 of 900"
log "            window N: CURVE[2N%25] -> CURVE[(2N+1)%25]"
log "  smooth  : 40 flows one at a time over 60s -> load stays BETWEEN"
log "            the two rates; 0 zeros in 143,836 train rows"
log "  restart : NO traffic while the stack is down"
log "  entities: $ENTS"
log "  stress  : $STYPES   window: 300s warmup + 600 NORMAL + 300 ANOMALY"
log "  output  : $D/$OUT"
log "  ETA     : $ETA"
log "=========================================================="

kill_procs; stop_srs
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

T0=$(date +%s)
TEST_OUT_DIR="$OUT" TARGET_ENTITIES="$ENTS" STRESS_TYPES="$STYPES" \
TRAFFIC_HALF="1" TRAFFIC_SPLIT_ROW="450" \
FLAP_DOWN_SEC="5" FLAP_UP_SEC="5" STRESS_SEC="420" \
WARMUP_SEC="300" NORMAL_SEC="600" RECOVERY_SEC="0" \
EXPECTED_PCIS="1,2,3,4,5,6,7,8,9,10" \
FETCH_INTERVAL="1.27" NORMAL_ROWS="600" ANOMALY_ROWS="300" \
ROW_BOUND_PHASES="1" RRC_CHECK_EVERY="10" SLAB_DROP_ENABLED="0" \
python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated --fault-reps 1 \
    --schema-from "$SCHEMA" 2>&1 | tee -a "$SW"

log "  elapsed: $(( ($(date +%s)-T0)/60 )) min"
log "  --- per-file check (rate split + ZERO-traffic guard) ---"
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
v=[x for x in tx if x is not None]; med=statistics.median(v) if v else 0
h1=[x for x in tx[:450] if x is not None]; h2=[x for x in tx[520:] if x is not None]
nz=sum(1 for x in v if x==0); lo=sum(1 for x in v if x is not None and 0<x<0.2*med)
trans=sum(1 for r in dt if r[tt]=='1')
pc=[i for i,c in enumerate(h) if c.startswith('PCI-')]
live=sum(1 for i in pc if any(r[i] not in ('','0.0','0') for r in dt))
r1=statistics.median(h1) if h1 else 0; r2=statistics.median(h2) if h2 else 0
split='YES' if r1 and abs(r2-r1)/r1>0.08 else 'no'
flag='' if (nz==0 and lo==0 and live>0 and split=='YES') else '   <-- CHECK'
print(f"  {os.path.basename(f):30s} {len(dt)}r N={ph.get('NORMAL',0)} A={ph.get('ANOMALY',0)} "
      f"half1={r1:,.0f} half2={r2:,.0f} split={split} transRows={trans} ZERO={nz} LOW={lo} PCI={live}{flag}")
PY
done
log "============== HALF-SPLIT COLLECTION DONE =============="
