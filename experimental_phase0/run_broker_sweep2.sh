#!/usr/bin/env bash
# =====================================================================
# Exp 4 -- UEs SHARING one cell per DU   (stable orchestration)
# =====================================================================
# Why this replaces run_broker_sweep.sh
# -------------------------------------
# The first attempt let the scrapper do its own restart_full_stack() between
# experiments. That path does not bring this topology up: the broker it launches
# ends up unable to pull from the DU (bursts=5, err=6), the DU's radio then
# wedges with its ZMQ port bound but unresponsive, and no UE attaches. Seven
# hours produced 17 well-formed CSVs with every PCI column at zero.
#
# start_setup_broker.sh, by contrast, has brought this topology up reliably many
# times (1, 2, 3 and 9 UEs). So the restart is done HERE with that proven script
# and the scrapper runs with NO_RESTART=1, one experiment per invocation. Slower
# to start each window, but every window begins from a stack that was verified
# end to end -- F1, one cell per DU, every UE attached with its own RNTI, and a
# successful ping to each UE.
#
# Every window is checked for radio content the moment it lands. An empty window
# aborts the sweep rather than being written out as data.
#
# Traffic is unchanged from Exp 2 and Exp 3: TRAFFIC_FIXED_GB=11.0 over a 900 s
# window divided by a FIXED 10 gives 1.2222 Mbps per DU, constant throughout,
# split P/share across that DU's UEs.
set -u

BASE_DIR="$(cd "$(dirname "$0")/.." && pwd)"
EXP_DIR="$BASE_DIR/experimental_phase0"
DATA_DIR="$EXP_DIR/data_fs_plane"
PROJ="topaz-latest"
SCHEMA="$DATA_DIR/train_normal_dl_udp_50h.csv"
MASTER_LOG="$DATA_DIR/sweep_${RUN_TAG:-broker2}.log"
HEALTH_LOG="$DATA_DIR/health_${RUN_TAG:-broker2}.log"

TOPOLOGIES="${TOPOLOGIES:-1 2 3 4}"
WARMUP="${WARMUP_SEC:-300}"
NORMAL="${NORMAL_SEC:-600}"
STRESS="${STRESS_SEC:-300}"

log() { echo "[$(date '+%F %T')] $*" | tee -a "$MASTER_LOG"; }

kill_brokers() {
  for p in $(ps -eo pid,comm --no-headers | awk '$2=="zmq_broker_sync"{print $1}'); do kill -9 "$p" 2>/dev/null; done
  for p in $(ps -eo pid,cmd --no-headers | grep "[g]nuradio_broker" | awk '{print $1}'); do kill -9 "$p" 2>/dev/null; done
}
kill_procs() {
  ps -eo pid,cmd --no-headers \
    | grep -E "^ *[0-9]+ +python3? .*(test_traffic|scrapper_prometheus)" \
    | grep -v grep | awk '{print $1}' | while read -r p; do kill -9 "$p" 2>/dev/null; done
  sleep 2
}

for p in $(pgrep -f "[h]ealth_monitor" 2>/dev/null); do kill -9 "$p" 2>/dev/null; done
nohup bash "$EXP_DIR/health_monitor.sh" "$HEALTH_LOG" 60 >/dev/null 2>&1 &
HEALTH_PID=$!
trap 'kill -9 $HEALTH_PID 2>/dev/null; kill_brokers' EXIT

log "====================================================================="
log "EXP 4 SWEEP (stable) -- topologies: $TOPOLOGIES"
log "  phases: warmup ${WARMUP}s | normal ${NORMAL}s | stress ${STRESS}s"
log "  health log: $HEALTH_LOG"
log "====================================================================="

TOTAL_OK=0; TOTAL_RUN=0

for N in $TOPOLOGIES; do
  TAG="br${N}du"
  MAP="$DATA_DIR/ue_du_map_${TAG}.json"
  SPEC="$EXP_DIR/brokers_${TAG}.txt"
  OUT="${OUT_PREFIX:-test_csv_broker}_1cu${N}du_11gb"
  PCIS="$(seq -s, 1 "$N")"
  NUE=$(python3 -c "import json;print(len(json.load(open('$MAP'))))")
  mkdir -p "$DATA_DIR/$OUT"

  ENTITIES="srscu0"; for i in $(seq 0 $((N-1))); do ENTITIES="$ENTITIES srsdu$i"; done
  NEXP=$(( (N+1) * 3 ))

  log ""
  log "#####################################################################"
  log "TOPOLOGY 1CU+${N}DU -> $OUT   ($NEXP experiments, $NUE UEs on $N cell(s))"
  log "#####################################################################"

  IDX=0
  for ENT in $ENTITIES; do
    for ST in 1 2 3; do
      IDX=$((IDX+1)); TOTAL_RUN=$((TOTAL_RUN+1))
      SNAME=$([ "$ST" = 1 ] && echo CPU || { [ "$ST" = 2 ] && echo MEM || echo NET; })
      TARGET="$DATA_DIR/$OUT/test_${ENT}_${SNAME}_rep1.csv"

      if [ -f "$TARGET" ]; then
        log "  [$IDX/$NEXP] $ENT/$SNAME already present -- skipping"
        TOTAL_OK=$((TOTAL_OK+1)); continue
      fi

      log "  [$IDX/$NEXP] $ENT / $SNAME -- restarting stack"
      kill_procs; kill_brokers

      if ! TAG="$TAG" COMPOSE_PROJECT="$PROJ" BROKER_KIND="${BROKER_KIND:-c}" GR_HWM="${GR_HWM:-64}" bash "$EXP_DIR/start_setup_broker.sh" \
            >> "$DATA_DIR/bringup_${TAG}.log" 2>&1; then
        log "  !! bring-up FAILED for $ENT/$SNAME -- tearing down and retrying once"
        kill_procs; kill_brokers
        OLDC=$(docker ps -aq); [ -n "$OLDC" ] && docker rm -f $OLDC >/dev/null 2>&1
        sleep 5
        if ! TAG="$TAG" COMPOSE_PROJECT="$PROJ" BROKER_KIND="${BROKER_KIND:-c}" GR_HWM="${GR_HWM:-64}" bash "$EXP_DIR/start_setup_broker.sh" \
              >> "$DATA_DIR/bringup_${TAG}.log" 2>&1; then
          log "  !! bring-up FAILED TWICE -- aborting sweep"
          exit 1
        fi
      fi

      export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:?INFLUXDB_TOKEN must be exported}"
      UE_DU_MAP="$MAP" nohup python3 "$EXP_DIR/test_traffic_varue.py" \
          > "$DATA_DIR/traffic_${TAG}.log" 2>&1 &
      TGPID=$!
      sleep 20

      NO_RESTART=1 STACK_ALREADY_UP=1 COOLDOWN_SEC=0 \
      WARMUP_SEC="$WARMUP" NORMAL_SEC="$NORMAL" STRESS_SEC="$STRESS" \
      TEST_OUT_DIR="$OUT" \
      STRESS_TYPES="$ST" \
      TARGET_ENTITIES="$ENT" \
      EXPECTED_PCIS="$PCIS" \
      TRAFFIC_FIXED_GB=11.0 \
      RNTI_FILTER=any \
      UE_DU_MAP="$MAP" \
      CU_STRESS_IFACE=eth0 \
      NET_LOSS_BASE=4.0 NET_LOSS_SCALE=0.0 \
      NET_LOSS_BASE_CU=4.0 NET_LOSS_SCALE_CU=0.0 \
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

      if [ ! -f "$TARGET" ]; then
        log "  !! [$IDX/$NEXP] $ENT/$SNAME produced NO FILE (rc=$RC) -- aborting"
        exit 1
      fi
      if ! python3 "$EXP_DIR/check_has_radio.py" "$DATA_DIR/$OUT" >> "$MASTER_LOG" 2>&1; then
        log "  !! [$IDX/$NEXP] $ENT/$SNAME HAS NO RADIO DATA -- aborting"
        exit 1
      fi
      TOTAL_OK=$((TOTAL_OK+1))
      log "  [$IDX/$NEXP] $ENT/$SNAME OK  ($TOTAL_OK/$TOTAL_RUN good so far)"
    done
  done

  log "  TOPOLOGY 1CU+${N}DU done: $(ls "$DATA_DIR/$OUT"/*.csv 2>/dev/null | wc -l)/$NEXP files"
done

kill_procs; kill_brokers
log ""
log "====================================================================="
log "EXP 4 SWEEP FINISHED -- $TOTAL_OK/$TOTAL_RUN windows good"
for N in $TOPOLOGIES; do
  d="$DATA_DIR/test_csv_broker_1cu${N}du_11gb"
  log "  1CU+${N}DU : $(ls "$d"/*.csv 2>/dev/null | wc -l)/$(( (N+1)*3 )) files"
done
log "====================================================================="
