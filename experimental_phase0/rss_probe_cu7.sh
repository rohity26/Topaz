#!/bin/bash
# Validate container_memory_rss vs usage-cache on a FRESH 1CU+7DU stack.
# No CSV collection. Output: scratchpad only. Mirrors scrapper stress exactly.
set -u
EXP=/home/oran4/topaz/topaz-latest/experimental_phase0
SP=/tmp/claude-1001/-home-oran4-topaz-topaz-latest/70e340cf-48c6-4c47-a5fb-876576280115/scratchpad
LOG=$SP/rss_probe_cu7.log
CSV=$SP/rss_probe_cu7.csv
log(){ echo "[$(date +%H:%M:%S)] $*" | tee -a $LOG; }

log "===== RSS PROBE on 1CU+7DU -- validation only, no dataset ====="
log "PHASE: teardown"
docker rm -f $(docker ps -aq) >/dev/null 2>&1; sleep 5
log "  containers left: $(docker ps -aq | wc -l)"

BU=0
for a in 1 2 3; do
  log "PHASE: bring-up 1cu7du attempt $a/3"
  if bash $EXP/start_setup_1cu7du.sh --clean > $SP/bringup_cu7.log 2>&1; then BU=1; break; fi
  log "  attempt $a FAILED: $(grep -E 'RNTI not uniform|F1 MISSING|attached' $SP/bringup_cu7.log | tail -2 | tr '\n' ' ')"
  cp $SP/bringup_cu7.log $SP/bringup_cu7.attempt$a.log
  [ $a -lt 3 ] && sleep 30
done
[ $BU -ne 1 ] && { log "BRING-UP FAILED 3x -- aborting"; exit 1; }
log "  bring-up OK"

log "PHASE: traffic generator"
nohup python3 $EXP/test_traffic.py > $SP/traffic_cu7.log 2>&1 &
TG=$!; sleep 20

DUTX=$(curl -s "http://localhost:9090/api/v1/query?query=rate(container_network_transmit_bytes_total%7Bname=%22srsdu0%22,interface=%22eth0%22%7D%5B1m%5D)" \
  | python3 -c "import sys,json;d=json.load(sys.stdin)['data']['result'];print(int(float(d[0]['value'][1])) if d else 0)" 2>/dev/null || echo 0)
log "  radio check: srsdu0 eth0 tx = ${DUTX} B/s (need >10000000)"
[ "${DUTX:-0}" -lt 10000000 ] && { log "RADIO DEAD -- aborting"; kill $TG 2>/dev/null; exit 1; }

CGID=$(docker inspect -f '{{.Id}}' srscu0)
CG=/sys/fs/cgroup/system.slice/docker-$CGID.scope
log "PHASE: probe start  cgroup=$CG"
echo "ts,phase,anon,file,slab_r,slab_u,pgtbl,kstk,sock,mem_current,usage_minus_cache,rss" > $CSV

PHASE="BASELINE"
sample(){
  local st=$CG/memory.stat
  local anon file sr su pt ks sk cur
  anon=$(awk '$1=="anon"{print $2}' $st); file=$(awk '$1=="file"{print $2}' $st)
  sr=$(awk '$1=="slab_reclaimable"{print $2}' $st); su=$(awk '$1=="slab_unreclaimable"{print $2}' $st)
  pt=$(awk '$1=="pagetables"{print $2}' $st); ks=$(awk '$1=="kernel_stack"{print $2}' $st)
  sk=$(awk '$1=="sock"{print $2}' $st); cur=$(cat $CG/memory.current)
  echo "$(date +%s),$PHASE,$anon,$file,$sr,$su,$pt,$ks,$sk,$cur,$((cur-file)),$anon" >> $CSV
}
run_phase(){ PHASE=$1; local secs=$2; log "  phase $PHASE (${secs}s)"; for ((i=0;i<secs;i+=2)); do sample; sleep 2; done; }

run_phase BASELINE 180
log "  >>> CPU stress: stress-ng --cpu 4 --cpu-load 90 --timeout 300s"
docker exec srscu0 stress-ng --cpu 4 --cpu-load 90 --timeout 300s >/dev/null 2>&1 &
run_phase CPU_STRESS 300
wait %2 2>/dev/null
run_phase POST_CPU 180
log "  >>> MEM stress: stress-ng --vm 1 --vm-bytes 460M --timeout 300s"
docker exec srscu0 stress-ng --vm 1 --vm-bytes 460M --timeout 300s >/dev/null 2>&1 &
run_phase MEM_STRESS 300
wait %2 2>/dev/null
run_phase POST_MEM 180

kill $TG 2>/dev/null
log "PHASE: done. rows=$(wc -l < $CSV)  csv=$CSV"
