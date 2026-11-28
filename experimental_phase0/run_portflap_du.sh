#!/usr/bin/env bash
# PORT-FLAP, CU ONLY, for the 1CU+7DU and 1CU+10DU topologies, in that order.
#   1cu7du   srscu0   1 window   PCI 1-7
#   1cu10du  srscu0   1 window   PCI 1-10
# DUs come later as a separate run.
#
# TEARDOWN NOTE (this cost a day): docker-compose-ue++.yaml AND
# docker-compose-ue-1cu{7,10}du.yaml all declare influxdb, metrics_server,
# grafana and redis alongside the UEs. A `compose down` on any of them takes
# telemetry with it; the matching `up` brings it back. So a teardown is only
# safe if the bring-up that follows uses a UE file that also carries the infra.
# The influx health gate below refuses to start the scrapper otherwise --
# without InfluxDB the schema builds with no PCI columns and every window is
# silently ruined.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$EXP_DIR")"
D="$EXP_DIR/data_fs_plane"
PROJ="topaz-latest"
SW="$D/sweep_portflap_du.log"
HE="$D/health_portflap_du.log"
SCHEMA="$D/train_normal_dl_udp_50h.csv"
export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:-605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b}"
: > "$SW"; : > "$HE"
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$SW"; }
[ -f "$SCHEMA" ] || { log "FATAL: schema ref missing"; exit 1; }

kill_procs(){
  ps -eo pid,cmd --no-headers \
    | grep -E "^ *[0-9]+ +python3? .*(test_traffic|scrapper_prometheus)" \
    | grep -v grep | awk '{print $1}' \
    | while read -r p; do kill -9 "$p" 2>/dev/null; done
  sleep 2
}
clear_netem(){
  for c in $(docker ps --format '{{.Names}}' | grep -E '^srs(cu|du)[0-9]+' || true); do
    docker exec "$c" tc qdisc del dev eth0 root >/dev/null 2>&1 || true
  done
}
stop_srs(){                       # by NAME -- cannot touch anything that is not srs*
  local n
  n=$(docker ps -aq --filter "name=^srs" | wc -l)
  [ "$n" -gt 0 ] && docker rm -f $(docker ps -aq --filter "name=^srs") >/dev/null 2>&1
  sleep 3
  log "  stopped $n srs containers (infra untouched by name-scoped removal)"
}
influx_ready(){                   # hard gate: no telemetry, no collection
  for i in 1 2 3 4 5 6 7 8 9 10; do
    if curl -s --max-time 5 http://localhost:8086/health 2>/dev/null | grep -q '"status":"pass"'; then
      docker ps --format '{{.Names}}' | grep -qx metrics_server && return 0
    fi
    sleep 10
  done
  return 1
}

health_monitor(){
  while :; do
    cu=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srscu[0-9]' || true)
    du=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srsdu[0-9]' || true)
    ue=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srsue[0-9]' || true)
    ix=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^influxdb$' || true)
    ip=$(docker exec open5gs_5gc ps -eo args 2>/dev/null | grep -c '[i]perf -c' || true)
    echo "[$(date -u '+%F %H:%M:%S')] cu=$cu du=$du ue=$ue influx=$ix iperf=$ip" >> "$HE"
    sleep 60
  done
}
health_monitor & HPID=$!
trap 'kill $HPID 2>/dev/null; kill_procs' EXIT

log "============== PORT-FLAP DU-ONLY: 1cu7du THEN 1cu10du =============="
log "  entities: all DUs of each topology (CUs already collected)"
log "  fault   : eth0 100% loss 5s / clear 5s through the ANOMALY phase"
log "  window  : 300s warmup + 600 NORMAL + 300 ANOMALY = 900 rows"
log "  guard   : STRESS_SEC=420 > 382s row-equivalent"
log "  traffic : fixed 11 Gb/window"
log "  ETA     : 7 + 10 windows x ~28 min = ~8 h"
log "===================================================================="

T00=$(date +%s)
for N in 7 10; do
  PCIS="$(seq -s, 1 "$N")"
  LAST=$(( N - 1 ))
  ENTS="srsdu0"; for i in $(seq 1 $LAST); do ENTS="$ENTS,srsdu$i"; done
  OUT="test_csv_portflap_1cu${N}du_11gb"

  log ""
  log "------------- TOPOLOGY 1CU+${N}DU  ->  $OUT ($N DU windows) -------------"
  log "  PCIs expected: $PCIS"
  log "  entities     : $ENTS"

  kill_procs; clear_netem
  docker exec open5gs_5gc pkill -9 iperf >/dev/null 2>&1 || true
  stop_srs

  log "  booting 1cu${N}du: CU"; docker compose -p "$PROJ" -f "$ROOT/docker-compose-cu-1cu${N}du.yaml" up -d >/dev/null 2>&1; sleep 10
  log "  booting 1cu${N}du: DU"; docker compose -p "$PROJ" -f "$ROOT/docker-compose-du-1cu${N}du.yaml" up -d >/dev/null 2>&1; sleep 15
  log "  booting 1cu${N}du: UE (+ telemetry)"; docker compose -p "$PROJ" -f "$ROOT/docker-compose-ue-1cu${N}du.yaml" up -d >/dev/null 2>&1; sleep 90

  NC=$(docker ps --format '{{.Names}}' | grep -cE "^srs(cu|du|ue)[0-9]+" || true)
  WANT=$(( 1 + N + N ))
  log "  srs containers: ${NC}/${WANT}"
  [ "$NC" -lt "$WANT" ] && { log "  !! bring-up incomplete -- SKIPPING 1cu${N}du"; continue; }

  if influx_ready; then
    log "  influx + metrics_server: READY"
  else
    log "  !! InfluxDB/metrics_server not ready -- SKIPPING 1cu${N}du rather than collect blind"
    continue
  fi

  log "  starting traffic generator"
  nohup python3 "$EXP_DIR/test_traffic.py" >> "$D/traffic_portflap_du_1cu${N}du.log" 2>&1 &
  sleep 25

  T0=$(date +%s)
  TEST_OUT_DIR="$OUT" \
  TARGET_ENTITIES="$ENTS" \
  EXPECTED_PCIS="$PCIS" \
  STRESS_TYPES="4" \
  FLAP_DOWN_SEC="5" FLAP_UP_SEC="5" STRESS_SEC="420" \
  WARMUP_SEC="300" NORMAL_SEC="600" \
  TRAFFIC_FIXED_GB="11" RECOVERY_SEC="0" \
  FETCH_INTERVAL="1.27" NORMAL_ROWS="600" ANOMALY_ROWS="300" \
  ROW_BOUND_PHASES="1" RRC_CHECK_EVERY="10" SLAB_DROP_ENABLED="0" \
  CU_STRESS_IFACE="eth0" COMPOSE_PROJECT="$PROJ" \
  COMPOSE_CU="docker-compose-cu-1cu${N}du.yaml" \
  COMPOSE_DU="docker-compose-du-1cu${N}du.yaml" \
  COMPOSE_UE="docker-compose-ue-1cu${N}du.yaml" \
  python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated --fault-reps 1 \
      --schema-from "$SCHEMA" 2>&1 | tee -a "$SW"

  log "  1cu${N}du elapsed: $(( ($(date +%s)-T0)/60 )) min"
  kill_procs

  for f in "$D/$OUT"/*.csv; do
    [ -f "$f" ] || continue
    python3 - "$f" <<'PY' | tee -a "$SW"
import sys,csv,collections,os,json
f=sys.argv[1]; rows=list(csv.reader(open(f))); h=rows[0]; dt=rows[1:]
pi=h.index('phase'); ent=os.path.basename(f).split('_')[1]
ph=collections.Counter(r[pi] for r in dt)
ci=[i for i,c in enumerate(h) if f'name="{ent}"' in c and 'container_network_transmit_bytes_total' in c and 'eth0' in c and c.startswith('sum(irate')]
z=sum(1 for r in dt if r[pi]=='ANOMALY' and ci and r[ci[0]] not in ('','nan') and float(r[ci[0]])==0)
sp=f.replace('.csv','.flaps.json'); nf=len(json.load(open(sp))['flaps']) if os.path.exists(sp) else 0
pc=[i for i,c in enumerate(h) if c.startswith('PCI-')]
live=sum(1 for i in pc if any(r[i] not in ('','0.0','0') for r in dt))
ok = len(dt)==900 and ph.get('NORMAL')==600 and ph.get('ANOMALY')==300 and nf>=35 and live>0 and z>50
print(f"  {os.path.basename(f):34s} {len(dt)} rows {len(h)} cols N={ph.get('NORMAL',0)} A={ph.get('ANOMALY',0)} flaps={nf} zeros={z} livePCI={live}{'' if ok else '   <-- CHECK'}")
PY
  done
  python3 "$EXP_DIR/mark_flap_rows.py" "$D/$OUT" "$D/${OUT}_marked" 2>&1 | tee -a "$SW"
done

log ""
log "  TOTAL: $(( ($(date +%s)-T00)/60 )) min"
log "============== PORT-FLAP DU-ONLY DONE =============="
