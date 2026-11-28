#!/usr/bin/env bash
# Does the CPU-stress memory leak SATURATE or ACCUMULATE?
#
# Every collection shows srscu0 gaining ~1.27 MB that it never returns, right
# after its own CPU stress window. Across 42 windows it then stays flat -- but
# no entity has ever been CPU-stressed twice (FAULT_REPS=1), so "flat" could
# just mean "never provoked again".
#
# If it SATURATES  -> one warm-up stress at run start removes the step from
#                     every collected window, permanently.
# If it ACCUMULATES -> no collection-side fix works; only a variance floor on
#                     mem_bytes on the model side.
#
# Same stress parameters as the real injection, so the answer transfers:
#   stress-ng --cpu 4 --cpu-load 90 --timeout 300s
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
D="$EXP_DIR/data_fs_plane"
LOG="$D/${TAG:-saturation}_test.log"
SAMPLES="$D/${TAG:-saturation}_samples.csv"
TOPO="${TOPO:-4}"
SETUP="${SETUP:-start_setup_1cu${TOPO}du.sh}"
TAG="${TAG:-saturation}"
ROUNDS="${ROUNDS:-3}"
SETTLE="${SETTLE:-180}"
STRESS="${STRESS:-300}"
OBS="${OBS:-300}"

log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$LOG"; }

mem(){   # working set MB for one container, straight from Prometheus
  curl -s "http://localhost:9090/api/v1/query?query=(container_memory_usage_bytes%7Bname=%22$1%22%7D-container_memory_cache%7Bname=%22$1%22%7D)/1000000" \
  | python3 -c "import sys,json;d=json.load(sys.stdin)['data']['result'];print('%.4f'%float(d[0]['value'][1]) if d else '')" 2>/dev/null
}
observe(){  # sample both containers for $OBS seconds, tag with a label
  local label="$1" end=$(( $(date +%s) + OBS ))
  while [ "$(date +%s)" -lt "$end" ]; do
    echo "$(date -u '+%F %H:%M:%S'),$label,$(mem srscu0),$(mem srsdu0)" >> "$SAMPLES"
    sleep 5
  done
}
avg(){ awk -F, -v L="$1" '$2==L && $3!=""{s+=$3;n++} END{if(n)printf "%.4f",s/n}' "$SAMPLES"; }
avgdu(){ awk -F, -v L="$1" '$2==L && $4!=""{s+=$4;n++} END{if(n)printf "%.4f",s/n}' "$SAMPLES"; }

: > "$LOG"; echo "ts,label,srscu0_mb,srsdu0_mb" > "$SAMPLES"
log "====================================================================="
log "CPU-STRESS SATURATION TEST"
log "  topology : 1CU+${TOPO}DU   entity: srscu0 (stressed ${ROUNDS}x)"
log "  stress   : stress-ng --cpu 4 --cpu-load 90 --timeout ${STRESS}s"
log "  settle   : ${SETTLE}s after each stress     observe: ${OBS}s"
log "====================================================================="

log "teardown"
docker rm -f $(docker ps -aq) >/dev/null 2>&1; sleep 5
log "bringing up 1cu${TOPO}du"
if ! bash "$EXP_DIR/$SETUP" --clean > "$D/bringup_${TAG}.log" 2>&1; then
  log "bring-up FAILED -- see bringup_${TAG}.log"; exit 1
fi
log "bring-up OK"
log "  allocator env inside srscu0: $(docker exec srscu0 sh -c 'tr "\\0" " " < /proc/1/environ | tr " " "\\n" | grep -E 'MALLOC|GLIBC_TUNABLES' || echo NONE' 2>/dev/null | tr "\n" " ")"
nohup python3 "$EXP_DIR/test_traffic.py" > "$D/traffic_${TAG}.log" 2>&1 &
TG=$!
trap 'kill $TG 2>/dev/null' EXIT
sleep 30
log "traffic up; settling 120s before the first baseline"
sleep 120

log "--- observing BASELINE (never stressed) ---"
observe "M0"
log "    M0  srscu0 = $(avg M0) MB   srsdu0 = $(avgdu M0) MB"

PREV=$(avg M0)
for r in $(seq 1 "$ROUNDS"); do
  log "--- round $r: CPU stress ${STRESS}s ---"
  docker exec srscu0 stress-ng --cpu 4 --cpu-load 90 --timeout ${STRESS}s >/dev/null 2>&1
  log "    stress done; settling ${SETTLE}s"
  sleep "$SETTLE"
  log "--- observing M$r ---"
  observe "M$r"
  CUR=$(avg "M$r")
  log "    M$r  srscu0 = ${CUR} MB   srsdu0 = $(avgdu M$r) MB   step vs M$((r-1)) = $(python3 -c "print('%+.3f'%(${CUR}-${PREV}))") MB"
  PREV="$CUR"
done

log ""
log "====================================================================="
log "RESULT"
B=$(avg M0)
for r in $(seq 1 "$ROUNDS"); do
  V=$(avg "M$r")
  log "  M$r - M0 = $(python3 -c "print('%+.3f'%(${V}-${B}))") MB     (srscu0 = ${V})"
done
log ""
S1=$(python3 -c "print(float('$(avg M1)')-float('$B'))")
S2=$(python3 -c "print(float('$(avg M2)')-float('$(avg M1)'))")
log "  step 1 (M0->M1) = $(printf '%+.3f' "$S1") MB"
log "  step 2 (M1->M2) = $(printf '%+.3f' "$S2") MB"
log ""
log "$(python3 -c "
s1,s2=$S1,$S2
if abs(s2) < 0.3*abs(s1) or abs(s2) < 0.3:
    print('  VERDICT: SATURATES -- the growth is one-time. A warm-up CPU stress')
    print('           at run start removes the step from every collected window.')
else:
    print('  VERDICT: ACCUMULATES -- every CPU stress adds more. No collection-side')
    print('           fix works; only a variance floor on mem_bytes, model side.')
")"
log "====================================================================="
