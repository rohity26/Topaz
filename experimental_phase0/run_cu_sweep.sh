#!/usr/bin/env bash
# CU-only recollection with a recorded RECOVERY phase.
#
# Why this run exists: in every earlier collection the stress ended exactly when
# the recording ended, so the return to baseline happened inside the cooldown
# where nothing is collected. Residue could only be inferred from the NEXT
# window's opening. Here each window records 180s AFTER the stress, tagged
# phase=RECOVERY / is_cooldown=1, so the recovery is in the data.
#
# Scope: srscu0 only, CPU/MEM/NET, four topologies. 12 windows.
# Traffic: fixed 11 Gb/window. NET loss: code defaults (4.4-4.8% CU and DU).
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
D="$EXP_DIR/data_fs_plane"
SW="$D/sweep_cu_recovery.log"
HE="$D/health_cu_recovery.log"
TOPOS="${TOPOS:-1 4 7 10}"
# Order matters: the CPU stress leaves ~1.27 MB behind permanently, so whichever
# file is collected AFTER it carries the offset. Putting CPU last gives every file
# a clean baseline. "3,2,1" = NET, MEM, CPU.
STRESS_ORDER="${STRESS_ORDER:-1,2,3}"
OUT_PREFIX="${OUT_PREFIX:-test_csv_cu_recovery}"

# Required by the scrapper; it raises immediately without it. Exported here so
# every topology in the sweep runs with the same credentials.
export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:-605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b}"

# Preflight: fail loudly now rather than after a bring-up.
python3 - <<'PRE' || { echo "PREFLIGHT FAILED"; exit 1; }
import os, sys
for v in ("INFLUXDB_TOKEN",):
    if not os.environ.get(v):
        sys.exit(f"missing {v}")
PRE

log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$SW"; }

# Minute-by-minute stack health, so a stall is visible in the log without
# touching the live system.
health_monitor(){
  while :; do
    n=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srs' || true)
    ue=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srsue' || true)
    cu=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -c '^srscu0$' || true)
    ip=$(docker exec open5gs_5gc ps -eo args 2>/dev/null | grep -c '[i]perf -c' || true)
    echo "[$(date -u '+%F %H:%M:%S')] srs_containers=$n ue=$ue cu0=$cu iperf_flows=$ip" >> "$HE"
    [ "$cu" = "0" ] && echo "[$(date -u '+%F %H:%M:%S')] WARN srscu0 MISSING" >> "$HE"
    sleep 60
  done
}

# append, never truncate: a rerun must not destroy the first run's log
touch "$SW" "$HE"
log "====================================================================="
log "CU RECOVERY SWEEP START -- topologies: $TOPOS"
log "  target entity : srscu0 only"
log "  stress types  : CPU,MEM,NET          (3 windows per topology, 12 total)"
log "  window        : 600 NORMAL + 300 ANOMALY + 180 RECOVERY + 180 cooldown"
log "  traffic       : fixed 11 Gb/window"
log "  NET loss      : code defaults (4.4-4.8%)"
log "====================================================================="

health_monitor & HPID=$!
trap 'kill $HPID 2>/dev/null' EXIT

for n in $TOPOS; do
  OUT="${OUT_PREFIX}_1cu${n}du_11gb"
  log ""
  log "---------------------------------------------------------------------"
  log "TOPOLOGY 1 CU + ${n} DU   ->  ${OUT}   (3 experiments)"
  log "---------------------------------------------------------------------"

  log "  teardown: removing every container"
  docker rm -f $(docker ps -aq) >/dev/null 2>&1
  sleep 5
  log "  teardown done ($(docker ps -aq | wc -l) containers left)"

  BU_OK=0
  for attempt in 1 2 3; do
    log "  bringing up 1cu${n}du (attempt ${attempt}/3) ..."
    if bash "$EXP_DIR/start_setup_1cu${n}du.sh" --clean > "$D/bringup_cu_recovery_1cu${n}du.log" 2>&1; then
      BU_OK=1; break
    fi
    log "  bring-up attempt ${attempt} FAILED: $(grep -E 'RNTI not uniform|F1 MISSING|attached' "$D/bringup_cu_recovery_1cu${n}du.log" | tail -2 | tr '\n' ' ')"
    cp "$D/bringup_cu_recovery_1cu${n}du.log" "$D/bringup_cu_recovery_1cu${n}du.attempt${attempt}.log"
    [ "$attempt" -lt 3 ] && { log "  retrying after 30s"; sleep 30; }
  done
  if [ "$BU_OK" -ne 1 ]; then
    log "  bring-up FAILED 3x for 1cu${n}du -- see bringup_cu_recovery_1cu${n}du.attempt*.log; skipping topology"
    continue
  fi
  log "  bring-up OK (all ${n} DUs attached, checks passed)"

  log "  starting traffic generator"
  nohup python3 "$EXP_DIR/test_traffic.py" > "$D/traffic_cu_recovery_1cu${n}du.log" 2>&1 &
  TG=$!
  sleep 20

  # verify_pci_coverage() defaults to expecting PCI 1-10. On a smaller stack it
  # waits for cells that do not exist, burns its retry budget, then "recovers"
  # by bouncing the UE layer -- which destroys the one real attach and leaves
  # the whole topology collecting with a dead radio. This is what ruined the
  # 12:07 run of cu1/cu4/cu7. Tell it how big the stack actually is.
  PCIS=$(seq -s, 1 "$n")
  log "  EXPECTED_PCIS=${PCIS}"

  # Radio guard: a DU with a live ZMQ link carries ~85-160 MB/s of I/Q. A dead
  # one reads single-digit B/s. Check before committing 60 minutes to a window.
  DUTX=$(curl -s "http://localhost:9090/api/v1/query?query=rate(container_network_transmit_bytes_total%7Bname=%22srsdu0%22,interface=%22eth0%22%7D%5B1m%5D)" \
         | python3 -c "import sys,json;d=json.load(sys.stdin)['data']['result'];print(int(float(d[0]['value'][1])) if d else 0)" 2>/dev/null || echo 0)
  log "  radio check: srsdu0 eth0 tx = ${DUTX} B/s (need > 10000000)"
  if [ "${DUTX:-0}" -lt 10000000 ]; then
    log "  RADIO DEAD on 1cu${n}du -- refusing to collect. Skipping topology."
    kill $TG 2>/dev/null
    continue
  fi

  log "  starting collection: entities=srscu0 STRESS_TYPES=${STRESS_ORDER} (1=CPU 2=MEM 3=NET) RECOVERY=180s"
  T_START=$(date +%s)
  COMPOSE_CU="docker-compose-cu-1cu${n}du.yaml" \
  COMPOSE_DU="docker-compose-du-1cu${n}du.yaml" \
  COMPOSE_UE="docker-compose-ue-1cu${n}du.yaml" \
  TEST_OUT_DIR="$OUT" \
  TARGET_ENTITIES="srscu0" \
  EXPECTED_PCIS="$PCIS" \
  STRESS_TYPES="$STRESS_ORDER" \
  TRAFFIC_FIXED_GB="11" \
  NO_RESTART="1" STACK_ALREADY_UP="1" \
  RECOVERY_SEC="180" COOLDOWN_SEC="180" \
  python3 "$EXP_DIR/scrapper_prometheus_backup.py" --mode isolated \
    > "$D/scrapper_cu_recovery_1cu${n}du.log" 2>&1
  RC=$?
  EL=$(( $(date +%s) - T_START ))

  kill $TG 2>/dev/null
  # A window is ~21 min, so a topology cannot legitimately finish in minutes.
  # Dying fast means a crash (missing env, bad compose, import error): stop the
  # whole sweep instead of burning through the remaining topologies silently.
  if [ "$EL" -lt 300 ]; then
    log "  SCRAPPER DIED AFTER ${EL}s (rc=$RC) -- this is a crash, not a run."
    log "  last 15 lines of scrapper_cu_recovery_1cu${n}du.log:"
    tail -15 "$D/scrapper_cu_recovery_1cu${n}du.log" | sed 's/^/      /' | tee -a "$SW"
    log "ABORTING SWEEP."
    exit 1
  fi
  C=$(ls "$D/$OUT"/*.csv 2>/dev/null | wc -l)
  if [ "$C" -eq 3 ]; then
    log "  OK  (1CU+${n}DU COMPLETE -- 3/3 files)"
  else
    log "  TOPOLOGY 1CU+${n}DU INCOMPLETE -- ${C}/3 files (scrapper rc=$RC)"
  fi
  for f in "$D/$OUT"/*.csv; do
    [ -f "$f" ] || continue
    R=$(($(wc -l < "$f") - 1))
    REC=$(grep -c "RECOVERY" "$f" || true)
    PCI=$(python3 - "$f" <<'EOP' 2>/dev/null || echo "?"
import csv,sys
r=csv.reader(open(sys.argv[1])); h=next(r); rows=list(r)
c=[i for i,x in enumerate(h) if x.startswith("PCI-")]
print(sum(1 for i in c if any(x[i] not in ("","nan","0","0.0") for x in rows)))
EOP
)
    log "  [check] $(basename "$f"): ${R} rows, ${REC} RECOVERY, ${PCI} live PCI cols"
  done
done

log ""
log "====================================================================="
log "CU RECOVERY SWEEP COMPLETE"
for n in $TOPOS; do
  log "  1cu${n}du: $(ls "$D/${OUT_PREFIX}_1cu${n}du_11gb"/*.csv 2>/dev/null | wc -l)/3 files"
done
log "====================================================================="
