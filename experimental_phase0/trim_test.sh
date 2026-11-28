#!/usr/bin/env bash
# TEST 3: can malloc_trim(0) give back the ~1.27 MB the CU gains under stress?
#
# TEST 1 (MALLOC_ARENA_MAX, mxfast) and TEST 2 (jemalloc + background reclaim)
# both failed - all four configurations produced the same +1.27 MB. That points
# at the memory being genuinely IN USE rather than freed-but-retained. This test
# settles it: malloc_trim(0) returns everything the allocator considers free,
# including middle-of-heap holes. If it recovers nothing, the memory is live and
# no allocator-level fix exists.
#
#   M0 -> stress -> settle -> M1 -> malloc_trim -> M2
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
D="$EXP_DIR/data_fs_plane"
LOG="$D/trim_test.log"; SAMPLES="$D/trim_samples.csv"
OBS="${OBS:-120}"; STRESS="${STRESS:-300}"; SETTLE="${SETTLE:-180}"
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$LOG"; }
mem(){ curl -s "http://localhost:9090/api/v1/query?query=(container_memory_usage_bytes%7Bname=%22srscu0%22%7D-container_memory_cache%7Bname=%22srscu0%22%7D)/1000000" \
  | python3 -c "import sys,json;d=json.load(sys.stdin)['data']['result'];print('%.4f'%float(d[0]['value'][1]) if d else '')" 2>/dev/null; }
observe(){ local l="$1" e=$(( $(date +%s)+OBS )); while [ "$(date +%s)" -lt "$e" ]; do
  echo "$(date -u '+%F %H:%M:%S'),$l,$(mem)" >> "$SAMPLES"; sleep 5; done; }
avg(){ awk -F, -v L="$1" '$2==L && $3!=""{s+=$3;n++} END{if(n)printf "%.4f",s/n}' "$SAMPLES"; }

: > "$LOG"; echo "ts,label,srscu0_mb" > "$SAMPLES"
log "====================================================================="
log "TEST 3 -- malloc_trim(0) via LD_PRELOAD + SIGUSR1"
log "====================================================================="
log "teardown"; docker rm -f $(docker ps -aq) >/dev/null 2>&1; sleep 5
log "bringing up 1cu4du with trim.so preloaded"
bash "$EXP_DIR/start_setup_1cu4du_trim.sh" --clean > "$D/bringup_trim.log" 2>&1 || { log "bring-up FAILED"; exit 1; }
log "bring-up OK"
log "  LD_PRELOAD: $(docker exec srscu0 sh -c 'tr "\0" "\n" < /proc/1/environ | grep LD_PRELOAD' 2>/dev/null)"
log "  trim.so mapped: $(docker exec srscu0 sh -c 'grep -c trim.so /proc/1/maps' 2>/dev/null)"
log "  handler installed: $(docker logs srscu0 2>&1 | grep -c 'SIGUSR1 handler installed')"
nohup python3 "$EXP_DIR/test_traffic.py" > "$D/traffic_trim.log" 2>&1 & TG=$!
trap 'kill $TG 2>/dev/null' EXIT
sleep 30; log "traffic up; settling 120s"; sleep 120

log "--- M0 baseline ---"; observe M0; log "    M0 = $(avg M0) MB"
log "--- CPU stress ${STRESS}s ---"
docker exec srscu0 stress-ng --cpu 4 --cpu-load 90 --timeout ${STRESS}s >/dev/null 2>&1
log "    stress done; settling ${SETTLE}s"; sleep "$SETTLE"
log "--- M1 after stress ---"; observe M1; log "    M1 = $(avg M1) MB   step = $(python3 -c "print('%+.3f'%(float('$(avg M1)')-float('$(avg M0)')))") MB"

log "--- calling malloc_trim(0) ---"
docker exec srscu0 kill -USR1 1
sleep 10
log "    process said: $(docker logs --tail 5 srscu0 2>&1 | grep '\[trim\]' | tail -1)"
log "--- M2 after trim ---"; observe M2; log "    M2 = $(avg M2) MB"

log ""
log "====================================================================="
log "RESULT"
log "  M0 baseline         = $(avg M0) MB"
log "  M1 after stress     = $(avg M1) MB   ($(python3 -c "print('%+.3f'%(float('$(avg M1)')-float('$(avg M0)')))") MB)"
log "  M2 after malloc_trim= $(avg M2) MB   ($(python3 -c "print('%+.3f'%(float('$(avg M2)')-float('$(avg M1)')))") MB vs M1)"
log ""
log "$(python3 -c "
m0,m1,m2=float('$(avg M0)'),float('$(avg M1)'),float('$(avg M2)')
rec=m1-m2; gained=m1-m0
if rec > 0.5*gained:
    print('  VERDICT: malloc_trim RECOVERED %.3f MB of the %.3f MB gained.'%(rec,gained))
    print('           The memory was free-but-held. Call it in the cooldown.')
else:
    print('  VERDICT: malloc_trim recovered only %.3f MB of the %.3f MB gained.'%(rec,gained))
    print('           The memory is GENUINELY IN USE by srsRAN. No allocator fix exists.')
")"
log "====================================================================="
