#!/usr/bin/env bash
# =====================================================================
# Exp 3 -- varying UEs per DU, RESTART format (2026-10-25)
# =====================================================================
# Four topologies, each a separate stack and a separate output folder:
#
#   1CU+1DU   UEs per DU [2]          2 UEs    6 experiments
#   1CU+2DU              [2,3]        5 UEs    9
#   1CU+3DU              [1,2,3]      6 UEs   12
#   1CU+4DU              [1,2,3,4]   10 UEs   15
#                                            ----
#                                              42
#
# RESTART format: NO_RESTART is deliberately NOT set, so the scrapper runs
# restart_full_stack() before EVERY experiment -- the way every test_csv_*
# set before the 4-CU no-restart run was collected. Each experiment is
# therefore restart (~2-3 min) + 300 s warmup + 600 s NORMAL + 300 s STRESS.
# There is no cooldown; the restart replaces it.
#
# Traffic: TRAFFIC_FIXED_GB=11.0 pins the rate for the whole run. The scrapper
# publishes P = 11.0*1000/900/10 = 1.2222 Mbps -- the PER-DU load used in Exp 1
# and Exp 2 -- and test_traffic_varue.py splits P among each DU's UEs, so a DU
# with k UEs gives each P/k and every DU still carries exactly P.
#
# Subscribers: docker-compose-cu-varue.yaml seeds all 18 from
# subscriber_db_varue.csv at every core start, so they survive all 42 restarts.
set -u

BASE_DIR="$(cd "$(dirname "$0")/.." && pwd)"
EXP_DIR="$BASE_DIR/experimental_phase0"
DATA_DIR="$EXP_DIR/data_fs_plane"
PROJ="topaz-latest"
SCHEMA="$DATA_DIR/train_normal_dl_udp_50h.csv"
MASTER_LOG="$DATA_DIR/sweep_varue.log"

TOPOLOGIES="${TOPOLOGIES:-1 2 3 4}"

log() { echo "[$(date '+%F %T')] $*" | tee -a "$MASTER_LOG"; }

teardown() {
  log "  teardown: removing every container"
  for k in ue du; do
    for t in 1 2 3 4; do
      docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-${k}-varue${t}du.yaml" down --remove-orphans >/dev/null 2>&1
    done
  done
  docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-cu-varue.yaml" down --remove-orphans >/dev/null 2>&1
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

: "${INFLUXDB_TOKEN:?INFLUXDB_TOKEN must be exported before running this script}"
export INFLUXDB_TOKEN

log "====================================================================="
log "EXP 3 SWEEP START -- varying UEs per DU, RESTART format"
log "  topologies: $TOPOLOGIES"
log "====================================================================="

for N in $TOPOLOGIES; do
  LAST=$((N-1))
  ENTS="srscu0"; for i in $(seq 0 $LAST); do ENTS="$ENTS,srsdu$i"; done
  # one PCI per CELL, not per DU: a DU with k UEs runs k cells
  PCIS=$(python3 -c "
import json;m=json.load(open('$DATA_DIR/ue_du_map_varue${N}du.json'))
print(','.join(str(p) for p in sorted(d['pci'] for d in m.values())))")
  MAP="$DATA_DIR/ue_du_map_varue${N}du.json"
  OUT="test_csv_varue_1cu${N}du_11gb"
  NEXP=$(( (N+1) * 3 ))
  NUE=$(python3 -c "import json;print(len(json.load(open('$MAP'))))")

  log ""
  log "---------------------------------------------------------------------"
  log "TOPOLOGY 1CU+${N}DU  ->  $OUT   ($NEXP experiments, $NUE UEs)"
  python3 -c "
import json,collections
m=json.load(open('$MAP')); b=collections.defaultdict(list)
for u,d in m.items(): b[d['du']].append(u)
for du in sorted(b):
    pc=sorted(m[u]['pci'] for u in b[du])
    print(f'  {du}: {len(b[du])} cell(s) PCI {pc} -> {1.22222/len(b[du]):.4f} Mbps per UE')" | tee -a "$MASTER_LOG"
  log "---------------------------------------------------------------------"

  kill_procs
  teardown

  log "  bringing up varue${N}du ..."
  if ! bash "$EXP_DIR/start_setup_varue.sh" "$N" >> "$DATA_DIR/bringup_varue${N}du.log" 2>&1; then
    log "  !! BRING-UP FAILED for varue${N}du -- see bringup_varue${N}du.log; SKIPPING this topology"
    continue
  fi
  log "  bring-up OK ($N DUs attached, $NUE UEs, checks passed)"

  log "  starting DU-aware traffic generator"
  UE_DU_MAP="$MAP" \
  nohup python3 "$EXP_DIR/test_traffic_varue.py" > "$DATA_DIR/traffic_varue${N}du.log" 2>&1 &
  TGPID=$!
  sleep 20
  if ! kill -0 "$TGPID" 2>/dev/null; then
    log "  !! traffic generator died immediately -- see traffic_varue${N}du.log; SKIPPING"
    continue
  fi

  log "  starting collection: RESTART-per-experiment, entities=$ENTS, PCIs=$PCIS"
  WARMUP_SEC=300 NORMAL_SEC=600 STRESS_SEC=300 \
  TEST_OUT_DIR="$OUT" \
  STRESS_TYPES=1,2,3 \
  TARGET_ENTITIES="$ENTS" \
  EXPECTED_PCIS="$PCIS" \
  TRAFFIC_FIXED_GB=11.0 \
  RNTI_FILTER=any \
  CU_STRESS_IFACE=eth0 \
  NET_LOSS_BASE_CU=1.6 NET_LOSS_SCALE_CU=1.0 \
  COMPOSE_PROJECT="$PROJ" \
  COMPOSE_CU="docker-compose-cu-varue.yaml" \
  COMPOSE_DU="docker-compose-du-varue${N}du.yaml" \
  COMPOSE_UE="docker-compose-ue-varue${N}du.yaml" \
  python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated --fault-reps 1 \
      --schema-from "$SCHEMA" \
      >> "$DATA_DIR/scrapper_varue${N}du.log" 2>&1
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
log "EXP 3 SWEEP FINISHED"
for N in $TOPOLOGIES; do
  d="$DATA_DIR/test_csv_varue_1cu${N}du_11gb"
  log "  1CU+${N}DU : $(ls "$d"/*.csv 2>/dev/null | wc -l)/$(( (N+1)*3 )) files"
done
log "====================================================================="
