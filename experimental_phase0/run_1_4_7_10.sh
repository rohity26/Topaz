#!/usr/bin/env bash
# =====================================================================
# Exp 2 -- 1/4/7/10-DU topology sweep, no-restart format (2026-10-24)
# =====================================================================
# Runs FOUR topologies back to back. Within each topology the stack is
# brought up once and every entity/stress runs without restarting any
# CU or DU -- only the cooldown separates experiments, exactly as the
# 4-CU no-restart collection did. Between topologies the stack must
# change, so there is a full teardown there (unavoidable: it IS the
# variable under test).
#
# Why four runs instead of one 22-DU stack:
#   22 DUs needs ~90 cores / ~85 GiB; this box has 56 / 62.
#   PCIs would also run to 22 while the pinned schema stops at PCI-10.
#
# Per-DU load is identical in all four topologies: the scrapper divides
# TRAFFIC_FIXED_GB by a FIXED NUM_UES=10, so every UE gets 1.2222 Mbps
# whatever the DU count. Only the CU aggregate scales with N.
set -u

BASE_DIR="$(cd "$(dirname "$0")/.." && pwd)"
EXP_DIR="$BASE_DIR/experimental_phase0"
DATA_DIR="$EXP_DIR/data_fs_plane"
PROJ="topaz-latest"
SCHEMA="$DATA_DIR/train_normal_dl_udp_50h.csv"
MASTER_LOG="$DATA_DIR/sweep_1_4_7_10.log"

TOPOLOGIES="${TOPOLOGIES:-1 4 7 10}"

log() { echo "[$(date '+%F %T')] $*" | tee -a "$MASTER_LOG"; }

teardown() {
  log "  teardown: removing every container"
  for k in ue du cu; do
    for t in 1 4 7 10; do
      docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-${k}-1cu${t}du.yaml" down --remove-orphans >/dev/null 2>&1
    done
    docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-${k}++.yaml"  down --remove-orphans >/dev/null 2>&1
    docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-${k}.yaml"    down --remove-orphans >/dev/null 2>&1
  done
  [ -n "$(docker ps -aq)" ] && docker rm -f $(docker ps -aq) >/dev/null 2>&1
  sleep 5
  log "  teardown done ($(docker ps -aq | wc -l) containers left)"
}

kill_procs() {
  ps -eo pid,cmd --no-headers \
    | grep -E "^ *[0-9]+ +python3? .*(test_traffic|scrapper_prometheus)" \
    | grep -v grep | awk '{print $1}' \
    | while read -r p; do kill -9 "$p" 2>/dev/null; done
  sleep 2
}

log "====================================================================="
log "SWEEP START -- topologies: $TOPOLOGIES"
log "====================================================================="

for N in $TOPOLOGIES; do
  LAST=$((N-1))
  ENTS="srscu0"; for i in $(seq 0 $LAST); do ENTS="$ENTS,srsdu$i"; done
  PCIS="$(seq -s, 1 "$N")"
  OUT="test_csv_1cu${N}du_norestart_11gb"
  NEXP=$(( (N+1) * 3 ))

  log ""
  log "---------------------------------------------------------------------"
  log "TOPOLOGY 1 CU + $N DU   ->  $OUT   ($NEXP experiments)"
  log "---------------------------------------------------------------------"

  kill_procs
  teardown

  log "  bringing up 1cu${N}du ..."
  if ! bash "$EXP_DIR/start_setup_1cu${N}du.sh" >> "$DATA_DIR/bringup_1cu${N}du.log" 2>&1; then
    log "  !! BRING-UP FAILED for 1cu${N}du -- see bringup_1cu${N}du.log; SKIPPING this topology"
    continue
  fi
  log "  bring-up OK (all $N DUs attached, checks passed)"

  export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:?INFLUXDB_TOKEN must be exported before running this script}"

  log "  starting traffic generator"
  nohup python3 "$EXP_DIR/test_traffic.py" > "$DATA_DIR/traffic_1cu${N}du_norestart.log" 2>&1 &
  TGPID=$!
  sleep 20

  log "  starting collection: NO_RESTART=1 COOLDOWN=180s entities=$ENTS"
  NO_RESTART=1 COOLDOWN_SEC=180 \
  WARMUP_SEC=300 NORMAL_SEC=600 STRESS_SEC=300 \
  TEST_OUT_DIR="$OUT" \
  STRESS_TYPES=1,2,3 \
  TARGET_ENTITIES="$ENTS" \
  EXPECTED_PCIS="$PCIS" \
  TRAFFIC_FIXED_GB=11.0 \
  CU_STRESS_IFACE=eth0 \
  NET_LOSS_BASE_CU=1.6 NET_LOSS_SCALE_CU=1.0 \
  COMPOSE_PROJECT="$PROJ" \
  COMPOSE_CU="docker-compose-cu-1cu${N}du.yaml" \
  COMPOSE_DU="docker-compose-du-1cu${N}du.yaml" \
  COMPOSE_UE="docker-compose-ue-1cu${N}du.yaml" \
  python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated --fault-reps 1 \
      --schema-from "$SCHEMA" \
      >> "$DATA_DIR/scrapper_1cu${N}du_norestart.log" 2>&1
  RC=$?

  kill -9 "$TGPID" 2>/dev/null
  kill_procs

  NFILES=$(ls "$DATA_DIR/$OUT"/*.csv 2>/dev/null | wc -l)
  if [ "$RC" -eq 0 ] && [ "$NFILES" -eq "$NEXP" ]; then
    log "  TOPOLOGY 1CU+${N}DU COMPLETE -- $NFILES/$NEXP files"
  else
    log "  !! TOPOLOGY 1CU+${N}DU ENDED rc=$RC with $NFILES/$NEXP files -- continuing to next"
  fi
done

kill_procs
log ""
log "====================================================================="
log "SWEEP FINISHED"
for N in $TOPOLOGIES; do
  d="$DATA_DIR/test_csv_1cu${N}du_norestart_11gb"
  log "  1CU+${N}DU : $(ls "$d"/*.csv 2>/dev/null | wc -l)/$(( (N+1)*3 )) files"
done
log "====================================================================="
