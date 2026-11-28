#!/usr/bin/env bash
# VARYING TRAFFIC -- ORIGINAL 4-CU / 10-DU / 10-UE stack (cu++/du/ue++), small-step slots. Host load = training load.
#   entities srscu0, srsdu0   x   4 stresses (CPU, MEM, NET, FLAP) = 8 windows
#
# Traffic: two rates per window, switched at row 450 of 900, picked by a Latin
# rotation  pair = PAIRS[(entity_idx + stress_idx) % 4]  over
#   p0 11.0->8.1   p1 5.6->3.6   p2 2.7->1.9   p3 3.0->5.0
# so each entity sees all four pairs and each stress type sees all four.
# Largest jump 4.0 Gb -- no 1->11 Gb swings.
#
# The change itself is walked by test_traffic.py: 40 flows switched one at a
# time over 60 s, so the offered load stays BETWEEN the two rates and never
# reaches zero (0 zeros in 143,836 train rows).
#
# Full stack restart before EVERY window, as in every previous collection.
# No traffic while the stack is down; the generator is started again just
# before the UEs are verified, because it carries the RRC keepalive.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$EXP_DIR")"
D="$EXP_DIR/data_fs_plane"
PROJ="topaz-latest"
ENT="${ENTITIES:-srscu0,srsdu0,srsdu1,srsdu2,srsdu3,srsdu4,srsdu5,srsdu6,srsdu7,srsdu8,srsdu9}"
OUT="${OUT_DIR:-test_csv_1cu10du_fh_cu_net_redo}"
SW="$D/sweep_vt_fh_cu_net_redo.log"; HE="$D/health_vt_fh_cu_net_redo.log"
SCHEMA="$D/schema_fh_894.csv"
export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:-605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b}"
[ "${KEEP_LOGS:-0}" = 1 ] || { : > "$SW"; : > "$HE"; }
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$SW"; }
[ -f "$SCHEMA" ] || { log "FATAL: schema ref missing"; exit 1; }

kill_procs(){ ps -eo pid,cmd --no-headers | grep -E "^ *[0-9]+ +python3? .*(test_traffic|scrapper_prometheus)" \
  | grep -v grep | awk '{print $1}' | while read -r p; do kill -9 "$p" 2>/dev/null; done; sleep 2; }

health_monitor(){ while :; do
    cu=$(docker ps --format '{{.Names}}'|grep -c '^srscu[0-9]'||true)
    du=$(docker ps --format '{{.Names}}'|grep -c '^srsdu[0-9]'||true)
    ue=$(docker ps --format '{{.Names}}'|grep -c '^srsue[0-9]'||true)
    ip=$(docker exec open5gs_5gc ps -eo args 2>/dev/null|grep -c '[i]perf -c'||true)
    gb=$(python3 -c "import json;print(json.load(open('$D/traffic_slot.json'))['gb_window'])" 2>/dev/null||echo '?')
    n=$(ls "$D/$OUT"/*.csv 2>/dev/null|wc -l)
    echo "[$(date -u '+%F %H:%M:%S')] cu=$cu du=$du ue=$ue iperf=$ip rate=${gb}Gb files=$n" >> "$HE"
    sleep 60; done; }

log "============ VARYING TRAFFIC -- 1CU/10DU FRONTHAUL STACK (DL+UL, NET/FLAP on eth0+eth2) ============"
log "  entities : $ENT   stress: CPU,MEM,NET,FLAP"
log "  pairs    : p0 11.0->11.2 p1 5.6->5.4 p2 2.7->2.8 p3 3.0->2.9 (SMALL STEP), DL+UL"
log "             pair = (entity + stress) % 4   (Latin rotation)"
log "  switch   : row 450 of 900, 60s staggered 40-flow walk"
log "  restart  : full stack teardown before EVERY window"
log "  output   : $D/$OUT"
log "  ETA      : ~20.5 h total (CU first, then DUs)"
log "===================================================="

log "  FRESH START: removing every srs container and stray process"
kill_procs
docker exec open5gs_5gc pkill -9 iperf >/dev/null 2>&1 || true
for c in $(docker ps --format '{{.Names}}' | grep -E '^srs(cu|du)[0-9]+' || true); do
  docker exec "$c" tc qdisc del dev eth0 root >/dev/null 2>&1 || true
done
n=$(docker ps -aq --filter "name=^srs" | wc -l)
[ "$n" -gt 0 ] && docker rm -f $(docker ps -aq --filter "name=^srs") >/dev/null 2>&1
sleep 3
log "  removed $n srs containers (infra untouched)"

declare -A SUBNET=([oran-intel]=175.0.0.0/8 [telemetry-net]=171.0.0.0/8 [core-net]=176.53.0.0/16 [fronthaul-net]=177.53.0.0/16)
for n in oran-intel telemetry-net core-net fronthaul-net; do docker network inspect "$n" >/dev/null 2>&1 || docker network create --subnet="${SUBNET[$n]}" "$n" >/dev/null; done
for k in cu-1cu10du du-1cu10du-fh ue-fh; do log "  booting fh: $k"; docker compose -p "$PROJ" -f "$ROOT/docker-compose-$k.yaml" up -d >/dev/null 2>&1; sleep $([ $k = cu-1cu10du ] && echo 20 || echo 75); done
NC=$(docker ps --format '{{.Names}}'|grep -cE '^srs(cu|du|ue)[0-9]+'||true)
log "  srs containers: $NC/21"; [ "$NC" -lt 21 ] && { log "FATAL: bring-up incomplete"; exit 1; }
for i in 1 2 3 4 5 6 7 8 9 10; do
  curl -s --max-time 5 http://localhost:8086/health 2>/dev/null | grep -q '"status":"pass"' && break; sleep 10; done
curl -s --max-time 5 http://localhost:8086/health | grep -q '"status":"pass"' || { log "FATAL: influx not ready"; exit 1; }
log "  influx READY"

health_monitor & HPID=$!
trap 'kill $HPID 2>/dev/null; kill_procs' EXIT

T0=$(date +%s)
TEST_OUT_DIR="$OUT" \
TARGET_ENTITIES="$ENT" \
STRESS_TYPES="3" PAIR_OVERRIDE="0" \
EXPECTED_PCIS="1,2,3,4,5,6,7,8,9,10" \
TRAFFIC_HALF="1" TRAFFIC_SPLIT_ROW="450" \
FLAP_DOWN_SEC="5" FLAP_UP_SEC="5" STRESS_SEC="420" \
WARMUP_SEC="300" NORMAL_SEC="600" RECOVERY_SEC="0" \
FETCH_INTERVAL="1.27" NORMAL_ROWS="600" ANOMALY_ROWS="300" \
ROW_BOUND_PHASES="1" RRC_CHECK_EVERY="10" SLAB_DROP_ENABLED="0" \
CU_STRESS_IFACE="eth0" COMPOSE_PROJECT="$PROJ" \
COMPOSE_CU="docker-compose-cu-1cu10du.yaml" \
COMPOSE_DU="docker-compose-du-1cu10du-fh.yaml" \
COMPOSE_UE="docker-compose-ue-fh.yaml" \
PROM_QUERY_FILE="new_allPromQuery_fh.txt" TRAFFIC_OWNS_CORE_SERVERS="1" \
NET_STRESS_IFACES="eth0,eth2" \
DL_FACTOR="1.0" UL_FACTOR="1.0" RATE_UES="10" N_UES="10" \
python3 "$EXP_DIR/scrapper_prometheus_smallstep_bidir_pair.py" --mode isolated --fault-reps 1 \
    --schema-from "$SCHEMA" 2>&1 | tee -a "$SW"

log "  elapsed: $(( ($(date +%s)-T0)/60 )) min"
log "  --- per-file check ---"
for f in "$D/$OUT"/*.csv; do
  [ -f "$f" ] || continue
  python3 - "$f" <<'PY' | tee -a "$SW"
import sys,csv,collections,os,statistics
f=sys.argv[1]; rows=list(csv.reader(open(f))); h=rows[0]; dt=rows[1:]
pi=h.index('phase'); ent=os.path.basename(f).split('_')[1]
ph=collections.Counter(r[pi] for r in dt)
ci=[i for i,c in enumerate(h) if f'name="{ent}"' in c and 'container_network_transmit_bytes_total' in c and 'eth2' in c and c.startswith('sum')]
tx=[float(r[ci[0]]) if ci and r[ci[0]] not in('','nan') else None for r in dt]
n1=[tx[i] for i in range(450)      if dt[i][pi]=='NORMAL' and tx[i] is not None]
n2=[tx[i] for i in range(520,600)  if dt[i][pi]=='NORMAL' and tx[i] is not None]
nall=[tx[i] for i in range(len(dt)) if dt[i][pi]=='NORMAL' and tx[i] is not None]
med=statistics.median(nall) if nall else 0
r1=statistics.median(n1) if n1 else 0; r2=statistics.median(n2) if n2 else 0
d=100*abs(r2-r1)/r1 if r1 else 0
zero=sum(1 for x in nall if x==0); low=sum(1 for x in nall if 0<x<0.2*med)
pc=[i for i,c in enumerate(h) if c.startswith('PCI-')]
live=sum(1 for i in pc if any(r[i] not in ('','0.0','0') for r in dt))
thr=8.0 if ent.startswith('srscu') else 3.0
ok = len(dt)==900 and len(h)==894 and ph.get('NORMAL')==600 and ph.get('ANOMALY')==300 \
     and zero==0 and low==0 and live>0 and (ent.startswith("srscu") or (55<=med/1e6<=95 and max(nall)/1e6<140))
print(f"  {os.path.basename(f):28s} {len(dt)}r {len(h)}c N={ph.get('NORMAL',0)} A={ph.get('ANOMALY',0)} "
      f"txMB/s med={med/1e6:.0f} max={(max(nall) if nall else 0)/1e6:.0f} ZERO={zero} LOW={low} PCI={live}  {'OK' if ok else '<-- CHECK'}")
PY
done
log "============ MC-STACK VARYING-TRAFFIC DONE ============"
