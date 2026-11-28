#!/usr/bin/env bash
# Continuous health record for a collection run.
#
# Written because a 7-hour sweep produced 17 well-formed but completely empty
# CSVs: the brokers never relaunched after the first stack restart, so no UE was
# ever attached, and nothing in the existing logs made that visible while it was
# happening. One line a minute, so a glance at the tail shows whether the run is
# actually recording anything.
OUT="${1:?usage: health_monitor.sh <logfile> [interval]}"
INT="${2:-60}"
echo "# ts | brokers | ue_attached/ue_total | containers | current_experiment" >> "$OUT"
while true; do
  # Count BOTH multiplexers: the C broker runs under its own name, the GNU Radio
  # one runs as python3 so pgrep -x never matched it and the log read NO BROKER
  # through an entire healthy collection.
  NB=$(( $(pgrep -x zmq_broker_sync 2>/dev/null | wc -l) + $(ps -eo pid,cmd --no-headers | grep "[g]nuradio_broker" | wc -l) ))
  TOT=0; ATT=0
  for c in $(docker ps --filter "name=srsue" --format '{{.Names}}' 2>/dev/null); do
    TOT=$((TOT+1))
    if docker exec "$c" ip -br addr show tun_srsue >/dev/null 2>&1; then ATT=$((ATT+1)); fi
  done
  NC=$(docker ps -q 2>/dev/null | wc -l)
  EXP=$(grep -h "EXPERIMENT START" "$(dirname "$OUT")"/scrapper_br*du.log 2>/dev/null | tail -1 | sed 's/.*Entity=/​/;s/ ===//' | tr -d '\n')
  FLAG=""
  [ "$TOT" -gt 0 ] && [ "$ATT" -lt "$TOT" ] && FLAG="  <-- UE MISSING"
  [ "$NB" -eq 0 ] && FLAG="$FLAG  <-- NO BROKER"
  printf "%s | brokers=%s | ue=%s/%s | containers=%s | %s%s\n" \
     "$(date '+%F %T')" "$NB" "$ATT" "$TOT" "$NC" "${EXP:-(between experiments)}" "$FLAG" >> "$OUT"
  sleep "$INT"
done
