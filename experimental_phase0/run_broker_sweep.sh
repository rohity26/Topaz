#!/usr/bin/env bash
# =====================================================================
# Exp 4 -- UEs SHARING one cell per DU (2026-10-27)
# =====================================================================
# Exp 3 answered "more UEs per DU" by giving each UE its own CELL, because
# srsRAN's ZMQ radio is point-to-point. That conflated two things: each extra
# cell instantiated a whole PHY chain, costing ~296 MB and ~18% of a core, which
# is ~10x the real per-UE cost and large enough to saturate the anomaly model's
# normalisation on its own.
#
# Here every DU runs ONE cell and zmq_broker_sync multiplexes it across that
# DU's UEs: the downlink burst is duplicated to each UE and their uplinks are
# summed, so the UEs genuinely share a scheduler and contend for the same PRBs.
# Measured cost of an added UE on a shared cell: ~28 MB, ~0% CPU.
#
# UEs per cell are capped at THREE. Four UEs on one cell did not complete random
# access (1 of 4 attached, repeatably); 1/2/3 attach reliably.
#
# Traffic is unchanged from Exp 2 and Exp 3 so the three remain comparable:
# TRAFFIC_FIXED_GB=11.0 over a 900 s window divided by a FIXED 10 gives
# 1.2222 Mbps per DU, held constant for the whole run, then split P/share across
# that DU's UEs. Every DU carries 1.2222 Mbps whatever its UE count.
#
# Topologies run STRICTLY ONE AT A TIME. Each broker costs ~160% CPU and is
# latency-critical: starve one and its UEs drop. All four at once would need
# ~4850% of the box's 5600%, with no headroom.
set -u

BASE_DIR="$(cd "$(dirname "$0")/.." && pwd)"
EXP_DIR="$BASE_DIR/experimental_phase0"
DATA_DIR="$EXP_DIR/data_fs_plane"
PROJ="topaz-latest"
SCHEMA="$DATA_DIR/train_normal_dl_udp_50h.csv"
MASTER_LOG="$DATA_DIR/sweep_broker.log"

TOPOLOGIES="${TOPOLOGIES:-1 2 3 4}"

log() { echo "[$(date '+%F %T')] $*" | tee -a "$MASTER_LOG"; }

kill_brokers() {
  for p in $(pgrep -x zmq_broker_sync 2>/dev/null); do kill -9 "$p" 2>/dev/null; done
}

kill_procs() {
  ps -eo pid,cmd --no-headers \
    | grep -E "^ *[0-9]+ +python3? .*(test_traffic|scrapper_prometheus)" \
    | grep -v grep | awk '{print $1}' \
    | while read -r p; do kill -9 "$p" 2>/dev/null; done
  sleep 2
}

teardown() {
  log "  teardown"
  kill_brokers
  for k in ue du cu; do
    for t in br1du br2du br3du br4du; do
      docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-${k}-${t}.yaml" down --remove-orphans >/dev/null 2>&1
    done
  done
  docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-cu-varue.yaml" down --remove-orphans >/dev/null 2>&1
  OLD=$(docker ps -aq); [ -n "$OLD" ] && docker rm -f $OLD >/dev/null 2>&1
  sleep 5
  log "  teardown done ($(docker ps -aq | wc -l) containers, $(pgrep -xc zmq_broker_sync 2>/dev/null || echo 0) brokers)"
}

# One-line-a-minute health record for the whole run, so an empty collection is
# visible while it is happening rather than afterwards.
HEALTH_LOG="$DATA_DIR/health_broker_sweep.log"
nohup bash "$EXP_DIR/health_monitor.sh" "$HEALTH_LOG" 60 >/dev/null 2>&1 &
HEALTH_PID=$!
trap 'kill -9 $HEALTH_PID 2>/dev/null' EXIT

log "====================================================================="
log "EXP 4 SWEEP START -- shared-cell topologies: $TOPOLOGIES"
log "  health log: $HEALTH_LOG (1 line/min)"
log "====================================================================="

for N in $TOPOLOGIES; do
  TAG="br${N}du"
  MAP="$DATA_DIR/ue_du_map_${TAG}.json"
  SPEC="$EXP_DIR/brokers_${TAG}.txt"
  OUT="test_csv_broker_1cu${N}du_11gb"
  NEXP=$(( (N+1) * 3 ))
  PCIS="$(seq -s, 1 "$N")"
  ENTS="srscu0"; for i in $(seq 0 $((N-1))); do ENTS="$ENTS,srsdu$i"; done
  NUE=$(python3 -c "import json;print(len(json.load(open('$MAP'))))")

  log ""
  log "---------------------------------------------------------------------"
  log "TOPOLOGY 1CU+${N}DU  ->  $OUT   ($NEXP experiments, $NUE UEs)"
  python3 - "$MAP" <<'PY' | tee -a "$MASTER_LOG"
import json, sys, collections
m = json.load(open(sys.argv[1]))
g = collections.defaultdict(list)
for u, v in sorted(m.items(), key=lambda kv: int(kv[0][5:])):
    g[v["du"]].append(v)
P = 11.0 / 900 / 10 * 1000
for d, us in sorted(g.items()):
    sh = us[0]["share"]
    print(f"  {d}: PCI {us[0]['pci']}, {sh} UE on ONE cell -> {P/sh:.4f} Mbps each")
PY
  log "---------------------------------------------------------------------"

  kill_procs
  teardown

  log "  bringing up $TAG ..."
  if ! TAG="$TAG" COMPOSE_PROJECT="$PROJ" bash "$EXP_DIR/start_setup_broker.sh" \
        >> "$DATA_DIR/bringup_${TAG}.log" 2>&1; then
    log "  !! BRING-UP FAILED for $TAG -- see bringup_${TAG}.log; SKIPPING"
    continue
  fi
  log "  bring-up OK ($N DU, $NUE UEs sharing $N cell(s), checks passed)"

  export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:?INFLUXDB_TOKEN must be exported}"

  log "  starting DU-aware traffic generator"
  UE_DU_MAP="$MAP" nohup python3 "$EXP_DIR/test_traffic_varue.py" \
      > "$DATA_DIR/traffic_${TAG}.log" 2>&1 &
  TGPID=$!
  sleep 20

  log "  starting collection: RESTART-per-experiment, entities=$ENTS, PCIs=$PCIS"
  WARMUP_SEC="${WARMUP_SEC:-300}" NORMAL_SEC="${NORMAL_SEC:-600}" STRESS_SEC="${STRESS_SEC:-300}" \
  TEST_OUT_DIR="$OUT" \
  STRESS_TYPES=1,2,3 \
  TARGET_ENTITIES="$ENTS" \
  EXPECTED_PCIS="$PCIS" \
  TRAFFIC_FIXED_GB=11.0 \
  RNTI_FILTER=any \
  BROKER_SPEC="$SPEC" \
  BROKER_BIN="$EXP_DIR/zmq_broker_sync" \
  UE_DU_MAP="$MAP" \
  CU_STRESS_IFACE=eth0 \
  NET_LOSS_BASE_CU=1.6 NET_LOSS_SCALE_CU=1.0 \
  COMPOSE_PROJECT="$PROJ" \
  COMPOSE_CU="docker-compose-cu-varue.yaml" \
  COMPOSE_DU="docker-compose-du-${TAG}.yaml" \
  COMPOSE_UE="docker-compose-ue-${TAG}.yaml" \
  python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated --fault-reps 1 \
      --schema-from "$SCHEMA" \
      >> "$DATA_DIR/scrapper_${TAG}.log" 2>&1
  RC=$?

  kill -9 "$TGPID" 2>/dev/null
  kill_procs
  kill_brokers

  NFILES=$(ls "$DATA_DIR/$OUT"/*.csv 2>/dev/null | wc -l)

  # Abort if the data is empty. A stack can come up, restart, and then produce
  # perfectly well-formed CSVs with no radio in them -- that is what happened on
  # 2026-10-28, when a bad broker log path meant no broker ever relaunched and
  # 17 files were written with every PCI column at zero before anyone looked.
  if [ "$NFILES" -gt 0 ]; then
    if ! python3 "$EXP_DIR/check_has_radio.py" "$DATA_DIR/$OUT"; then
      log "  !! $OUT HAS NO RADIO DATA -- aborting the sweep"
      kill_procs; kill_brokers
      exit 1
    fi
    log "  data check OK: live PCI columns present"
  fi
  if [ "$RC" -eq 0 ] && [ "$NFILES" -eq "$NEXP" ]; then
    log "  TOPOLOGY 1CU+${N}DU COMPLETE -- $NFILES/$NEXP files"
  else
    log "  !! TOPOLOGY 1CU+${N}DU ENDED rc=$RC with $NFILES/$NEXP files -- continuing"
  fi
done

kill_procs
kill_brokers
log ""
log "====================================================================="
log "EXP 4 SWEEP FINISHED"
for N in $TOPOLOGIES; do
  d="$DATA_DIR/test_csv_broker_1cu${N}du_11gb"
  log "  1CU+${N}DU : $(ls "$d"/*.csv 2>/dev/null | wc -l)/$(( (N+1)*3 )) files"
done
log "====================================================================="
