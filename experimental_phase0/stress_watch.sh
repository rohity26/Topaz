#!/usr/bin/env bash
# Watches what actually happens during each stress injection.
#
# Answers three questions the CSV cannot, straight from the log:
#   #2  is the requested CPU/memory actually being given?   -> cpu% and mem vs cap each poll
#   #3  is the stress OOM-killed before it finishes?        -> cgroup memory.events oom_kill
#       did it finish at all?                               -> START/END with elapsed seconds
#
# dmesg is not root-readable here, so OOM detection uses each container's
# cgroup memory.events. oom_kill rises even when the container's MAIN process
# survives -- that is the case that matters: stress-ng killed part-way through
# while the rows are still labelled stress.
set -u
D="$(cd "$(dirname "$0")/data_fs_plane" && pwd)"
LOG="$D/stress_cu_recovery.log"
INT="${WATCH_POLL_SEC:-5}"
EXPECT="${STRESS_SEC:-300}"
declare -A KILL OOMC RUNNING T0
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" >> "$LOG"; }

log "----- watcher (re)started -----"
log "stress watcher started (poll ${INT}s, expected stress duration ${EXPECT}s)"
log "columns while a stress runs: procs=stress-ng processes  cpu=% of one core (cap 300)  mem=used/cap"

( docker events --filter event=oom --format '{{.Actor.Attributes.name}}' 2>/dev/null \
  | while read -r n; do log "DOCKER-EVENT oom on container: $n"; done ) &
trap 'kill %1 2>/dev/null' EXIT

while :; do
  for c in $(docker ps --format '{{.Names}}' 2>/dev/null | grep '^srs[cd]'); do
    id=$(docker inspect -f '{{.Id}}' "$c" 2>/dev/null); [ -z "$id" ] && continue
    ev="/sys/fs/cgroup/system.slice/docker-${id}.scope/memory.events"

    # --- OOM counters -------------------------------------------------
    if [ -r "$ev" ]; then
      k=$(awk '/^oom_kill /{print $2}' "$ev"); o=$(awk '/^oom /{print $2}' "$ev")
      k=${k:-0}; o=${o:-0}; pk=${KILL[$c]:-0}; po=${OOMC[$c]:-0}
      [ "$k" -gt "$pk" ] && log "*** OOM-KILL  $c  oom_kill ${pk}->${k}  -- a process in this container was SIGKILLed"
      [ "$o" -gt "$po" ] && log "*** OOM-PRESSURE $c  oom ${po}->${o}  -- allocation failed, reclaim insufficient"
      KILL[$c]=$k; OOMC[$c]=$o
    fi
    [ "$(docker inspect -f '{{.State.OOMKilled}}' "$c" 2>/dev/null)" = "true" ] \
      && log "*** CONTAINER-OOMKILLED $c (main process killed)"

    # --- is a stress running, and what is it getting? -------------------
    procs=$(docker exec "$c" ps -eo args 2>/dev/null | grep -c '[s]tress-ng')
    netem=$(docker exec "$c" tc qdisc show dev eth0 2>/dev/null | grep -c netem)
    now=$(date +%s)
    if [ "${procs:-0}" -gt 0 ] || [ "${netem:-0}" -gt 0 ]; then
      kind="CPU/MEM"; [ "${netem:-0}" -gt 0 ] && kind="NET"
      if [ "${RUNNING[$c]:-0}" = "0" ]; then
        RUNNING[$c]=1; T0[$c]=$now
        log "START $c $kind stress detected"
      fi
      s=$(docker stats --no-stream --format '{{.CPUPerc}} {{.MemUsage}}' "$c" 2>/dev/null)
      log "  $c $kind t+$((now-${T0[$c]}))s procs=${procs} netem=${netem} cpu/mem=${s}"
    else
      if [ "${RUNNING[$c]:-0}" = "1" ]; then
        el=$((now-${T0[$c]}))
        if [ "$el" -lt $((EXPECT-15)) ]; then
          log "*** EARLY-EXIT $c stress ended after ${el}s, expected ~${EXPECT}s -- check OOM-KILL lines above"
        else
          log "END   $c stress ended normally after ${el}s"
        fi
        RUNNING[$c]=0
      fi
    fi
  done
  sleep "$INT"
done
