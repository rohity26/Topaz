#!/usr/bin/env bash
# Bring up one broker-multiplexed topology and verify it before collection.
#
# Differs from start_setup_varue.sh in one way: each DU runs a SINGLE cell and
# zmq_broker_sync multiplexes it across that DU's UEs, so UEs share a cell and
# contend for the same PRBs. Exp 3 instead gave each UE its own cell, which cost
# ~296 MB and ~18% of a core per UE and swamped the per-UE effect; on a shared
# cell the cost is ~28 MB and ~0%.
set -u
TAG="${TAG:?TAG must be set, e.g. br4du}"
BASE_DIR="$(cd "$(dirname "$0")/.." && pwd)"
EXP_DIR="$BASE_DIR/experimental_phase0"
PROJ="${COMPOSE_PROJECT:-topaz-latest}"
# BROKER_KIND picks the cell multiplexer: the C broker (default) or the GNU
# Radio flowgraph. Both implement the same dataflow -- one downlink duplicated
# to every UE, their uplinks summed back -- so only the command and the way we
# find its process differ.
#
# GNU Radio needs hwm >= 8: at 1 the flowgraph deadlocks on its downlink fanout
# and the sample stream stops dead (measured 0 MB/s, UEs attach then go silent).
# Throughput is flat at ~110 MB/s for hwm 8..128, so the value is about
# stability, not rate.
BROKER_KIND="${BROKER_KIND:-c}"
GR_HWM="${GR_HWM:-64}"
if [ "$BROKER_KIND" = "gnuradio" ]; then
  BROKER="python3 $EXP_DIR/gnuradio_broker.py"
  BROKER_EXTRA="--hwm $GR_HWM"
  broker_pids() { ps -eo pid,cmd --no-headers | grep "[g]nuradio_broker" | awk '{print $1}'; }
else
  BROKER="$EXP_DIR/zmq_broker_sync"
  BROKER_EXTRA=""
  broker_pids() { ps -eo pid,comm --no-headers | awk '$2=="zmq_broker_sync"{print $1}'; }
fi
broker_count() { broker_pids | wc -l; }
SPEC="$EXP_DIR/brokers_${TAG}.txt"
MAP="$EXP_DIR/data_fs_plane/ue_du_map_${TAG}.json"

NDU=$(wc -l < "$SPEC")
NUE=$(python3 -c "import json;print(len(json.load(open('$MAP'))))")

c()  { printf "\033[32m[%s]\033[0m %s\n" "$(date '+%T')" "$*"; }
err(){ printf "\033[31m[%s]\033[0m %s\n" "$(date '+%T')" "$*"; }

c "bring-up $TAG: $NDU DU (one cell each), $NUE UE"

# Wait for every stray broker to actually die before starting new ones.
# A single survivor makes the count check below fail, which previously made the
# orchestrator retry the bring-up while the first one was still running -- and
# the retry's teardown then destroyed the stack the first had just built.
for attempt in 1 2 3 4 5; do
  for p in $(broker_pids); do kill -9 "$p" 2>/dev/null; done
  sleep 1
  [ "$(broker_count)" = "0" ] && break
done
if [ "$(broker_count)" != "0" ]; then
  err "could not clear stray brokers"; exit 1
fi

OLD=$(docker ps -aq)
[ -n "$OLD" ] && docker rm -f $OLD >/dev/null 2>&1
sleep 4

# Telemetry the collection depends on. Without cAdvisor and Prometheus the ~569
# container-metric columns are empty; without metrics_server and influxdb (in
# the UE compose) there is no per-PCI radio data at all and the PCI check never
# passes. Started exactly as start_setup_varue.sh does.
for n in oran-intel telemetry-net core-net; do
  docker network inspect "$n" >/dev/null 2>&1 || docker network create "$n" >/dev/null 2>&1
done
c "Prometheus + cAdvisor"
if ! docker ps --format '{{.Names}}' | grep -q '^cadvisor$'; then
  docker run -d --name cadvisor --network oran-intel -p 8080:8080 \
    -v /:/rootfs:ro -v /var/run:/var/run:rw -v /sys:/sys:ro -v /var/lib/docker/:/var/lib/docker:ro \
    gcr.io/cadvisor/cadvisor:latest >/dev/null || { err "cadvisor failed"; exit 1; }
fi
if ! docker ps --format '{{.Names}}' | grep -q '^prometheus$'; then
  docker run -d --name prometheus --network oran-intel -p 9090:9090 \
    -v "$BASE_DIR/setup/prometheus:/prometheus-data" \
    prom/prometheus:latest --config.file=/prometheus-data/prometheus.yml >/dev/null || { err "prometheus failed"; exit 1; }
fi
sleep 5

c "CU + core"
docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-cu-varue.yaml" up -d >/dev/null 2>&1
sleep 28

c "DU layer"
docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-du-${TAG}.yaml" up -d >/dev/null 2>&1
sleep 14

c "brokers (one per DU, kind=$BROKER_KIND)"
# Brokers start one at a time. Launched together, four flowgraphs negotiate
# their ZMQ handshakes in the same instant and contend for the same cores; the
# 3-UE ones (most buffer stages) lose that race and come up deadlocked at 0 CPU.
# This only changes startup -- hwm, and so the steady-state fronthaul rate, is
# untouched, which keeps the collected window comparable with the others.
BPIDS="$EXP_DIR/data_fs_plane/broker_pids_${TAG}.txt"
: > "$BPIDS"
i=0
while read -r args; do
  [ -z "$args" ] && continue
  nohup $BROKER $args $BROKER_EXTRA --stats-sec 60 > "$EXP_DIR/data_fs_plane/broker_run_du$i.log" 2>&1 &
  echo "$!" >> "$BPIDS"
  i=$((i+1))
  sleep 4
done < "$SPEC"
sleep 6
NB=$(broker_count)
if [ "$NB" -ne "$NDU" ]; then
  err "expected $NDU broker(s), found $NB -- clearing and retrying once"
  for p in $(broker_pids); do kill -9 "$p" 2>/dev/null; done
  sleep 2
  : > "$BPIDS"
  i=0
  while read -r args; do
    [ -z "$args" ] && continue
    nohup $BROKER $args $BROKER_EXTRA --stats-sec 60 > "$EXP_DIR/data_fs_plane/broker_run_du$i.log" 2>&1 &
    echo "$!" >> "$BPIDS"
    i=$((i+1))
  done < "$SPEC"
  sleep 6
  NB=$(broker_count)
  [ "$NB" -eq "$NDU" ] || { err "still $NB/$NDU brokers"; exit 1; }
fi
c "brokers up: $NB/$NDU"

c "UE layer"
docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-ue-${TAG}.yaml" up -d >/dev/null 2>&1
sleep 55

c "injecting tc / pkill / stress-ng into stress targets"
# Containers are recreated from the image on every restart, so these tools are
# lost each time and must be re-injected. stress-ng comes from the offline .deb
# cache; tc and pkill are copied straight off the host.
TC=$(readlink -f "$(which tc)"); PK=$(readlink -f "$(which pkill)")
for t in srscu0 $(seq -f "srsdu%g" 0 $((NDU-1))); do
  for d in /usr/sbin/tc /usr/bin/tc /bin/tc; do docker cp "$TC" "$t:$d" >/dev/null 2>&1; done
  for d in /usr/bin/pkill /bin/pkill;         do docker cp "$PK" "$t:$d" >/dev/null 2>&1; done
  docker exec -u 0 "$t" chmod +x /usr/sbin/tc /usr/bin/tc /bin/tc /usr/bin/pkill /bin/pkill >/dev/null 2>&1
  if ! docker exec "$t" which stress-ng >/dev/null 2>&1; then
    docker exec -u 0 "$t" mkdir -p /tmp/pkgs >/dev/null 2>&1
    docker cp "$EXP_DIR/offline_packages/." "$t:/tmp/pkgs/" >/dev/null 2>&1
    docker exec -u 0 "$t" dpkg -iR /tmp/pkgs/ >/dev/null 2>&1
    docker exec -u 0 "$t" rm -rf /tmp/pkgs >/dev/null 2>&1
  fi
done

echo "================= VERIFICATION ================="
FAIL=0
echo "  containers running : $(docker ps -q | wc -l)"
echo "  brokers running    : $(broker_count)  (kind=$BROKER_KIND)"

echo "  --- F1: every DU attached to srscu0 ---"
for d in $(seq 0 $((NDU-1))); do
  if docker logs "srsdu$d" 2>&1 | grep -q "Connection to CU-CP"; then
    echo "    srsdu$d   F1 OK"
  else
    err "    srsdu$d   F1 MISSING"; FAIL=1
  fi
done

echo "  --- ONE cell per DU ---"
for d in $(seq 0 $((NDU-1))); do
  n=$(docker logs "srsdu$d" 2>&1 | grep -c "^Cell pci=")
  if [ "$n" -eq 1 ]; then echo "    srsdu$d   1 cell  OK"; else err "    srsdu$d   $n cells (expected 1)"; FAIL=1; fi
done

# Retry any UE that did not come up. On a shared cell a dropped UE is invisible
# to a PCI check (its cell still reports via the others), so it must be caught
# here. Seen: a third UE reaching "RRC Connected" then "Received RRC Release".
# A broker that is alive but burning no CPU is a deadlocked flowgraph: it has
# stopped pumping, so its cell's UEs see no downlink and never sync. Seen on
# srsdu2 in the 1CU+4DU topology -- its broker sat at 0% while the other three
# ran at 158-245%, and no amount of restarting UEs could fix it. Measured from
# /proc, since ps %cpu is an average over the process's whole life.
broker_busy() {   # $1 = DU index; 0 = pumping, 1 = stalled
  local pid t0 t1
  pid=$(sed -n "$(($1+1))p" "$BPIDS" 2>/dev/null)
  [ -z "$pid" ] || [ ! -d "/proc/$pid" ] && return 1
  t0=$(awk '{print $14+$15}' "/proc/$pid/stat" 2>/dev/null) || return 1
  sleep 2
  t1=$(awk '{print $14+$15}' "/proc/$pid/stat" 2>/dev/null) || return 1
  [ $((t1-t0)) -ge 20 ]   # >= 10% of one core over 2s
}

# Rebuilding a stalled cell means restarting the DU as well, in bring-up order.
# srsRAN's ZMQ tx channel is a ZMQ_REP socket: once its REQ peer (the broker)
# dies mid-transaction the DU is left wedged -- measured at 0 MB/s tx while its
# siblings ran at 102-128 -- and relaunching the broker alone never recovers it.
# Order is DU (binds REP) -> broker (connects REQ) -> UEs, same as a cold start.
relaunch_broker() {   # $1 = DU index
  local pid args
  pid=$(sed -n "$(($1+1))p" "$BPIDS" 2>/dev/null)
  [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null
  sleep 1
  docker restart "srsdu$1" >/dev/null 2>&1
  sleep 12
  args=$(grep -v '^$' "$SPEC" | sed -n "$(($1+1))p")
  nohup $BROKER $args $BROKER_EXTRA --stats-sec 60 > "$EXP_DIR/data_fs_plane/broker_run_du$1.log" 2>&1 &
  sed -i "$(($1+1))s/.*/$!/" "$BPIDS"
  sleep 4
}

# A UE counts as up only if it has a tun AND the core can reach it: seen on a
# 3-UE cell, a UE gets a tun and a C-RNTI but no working data path, which the
# tun check alone lets through.
#
# Restarts are staggered, one UE at a time. Restarting every UE of a shared
# cell at once makes them all PRACH into the same slot -- they take the same
# C-RNTI, collide, and the cell ends up with fewer UEs than before the retry.
for try in 1 2 3 4; do
  MISS=""
  for c_ in $(docker ps --filter "name=srsue" --format '{{.Names}}' | sort -V); do
    ip_=$(docker exec "$c_" ip -br addr show tun_srsue 2>/dev/null | awk '{print $3}' | cut -d/ -f1)
    if [ -z "$ip_" ] || ! docker exec open5gs_5gc ping -c 2 -W 2 "$ip_" >/dev/null 2>&1; then
      MISS="$MISS $c_"
    fi
  done
  [ -z "$MISS" ] && break
  # Restart every UE of an affected cell, not only the broken ones. The broker
  # sums the uplink of all N UEs on a cell in lockstep, so a UE that is down
  # stalls that adder and drags its siblings out of sync -- restarting one at a
  # time on a 3-UE cell knocks out the two that were still fine, and the retry
  # never converges. Seen on srsdu2 in the 1CU+4DU topology.
  GRP=$(python3 - "$MAP" $MISS <<'PYEOF'
import json, sys
m = json.load(open(sys.argv[1]))
dus = {m[u]["du"] for u in sys.argv[2:] if u in m}
print(" ".join(sorted((u for u, v in m.items() if v["du"] in dus),
                      key=lambda x: int(x.replace("srsue", "")))))
PYEOF
)
  [ -z "$GRP" ] && GRP="$MISS"
  for d in $(seq 0 $((NDU-1))); do
    if ! broker_busy "$d"; then
      err "    broker for srsdu$d is stalled (0 CPU) -- relaunching it"
      relaunch_broker "$d"
      GRP=$(python3 - "$MAP" "$d" <<'PYEOF'
import json, sys
m = json.load(open(sys.argv[1])); du = "srsdu" + sys.argv[2]
print(" ".join(sorted((u for u, v in m.items() if v["du"] == du),
                      key=lambda x: int(x.replace("srsue", "")))) )
PYEOF
)" $GRP"
    fi
  done
  GRP=$(echo $GRP | tr ' ' '\n' | grep -v '^$' | sort -u -V | tr '\n' ' ')
  c "retry $try: restarting cell group(s): $GRP"
  for c_ in $GRP; do
    docker restart "$c_" >/dev/null 2>&1
    sleep 10
  done
  sleep 30
done

echo "  --- UEs attached, distinct C-RNTI per cell ---"
OK=0
for c_ in $(docker ps --filter "name=srsue" --format '{{.Names}}' | sort -V); do
  r=$(docker logs "$c_" 2>&1 | grep -oE "c-rnti=0x[0-9a-f]+" | tail -1)
  t=$(docker exec "$c_" ip -br addr show tun_srsue 2>/dev/null | awk '{print $3}')
  if [ -n "$r" ] && [ -n "$t" ]; then OK=$((OK+1)); printf "    %-8s %-14s %s\n" "$c_" "$r" "$t"
  else err "    $c_ NOT ATTACHED (${r:-no-rnti} ${t:-no-tun})"; FAIL=1; fi
done
echo "    $OK/$NUE attached"
[ "$OK" -eq "$NUE" ] || FAIL=1

echo "  --- distinct RNTIs within each cell ---"
# Read the C-RNTIs off the UEs: temp_crnti only appears in the DU log when PHY
# debug logging is on, which this run does not enable.
for d in $(seq 0 $((NDU-1))); do
  want=$(python3 -c "import json;m=json.load(open('$MAP'));print(sum(1 for v in m.values() if v['du']=='srsdu$d'))")
  got=$(python3 - "$MAP" "$d" <<'PYEOF'
import json, subprocess, sys
m = json.load(open(sys.argv[1])); du = "srsdu" + sys.argv[2]
r = set()
for ue, v in m.items():
    if v["du"] != du: continue
    out = subprocess.run(f"docker logs {ue} 2>&1 | grep -oE 'c-rnti=0x[0-9a-f]+' | tail -1",
                         shell=True, capture_output=True, text=True).stdout.strip()
    if out: r.add(out)
print(len(r))
PYEOF
)
  if [ "$got" -eq "$want" ]; then echo "    srsdu$d   $got/$want distinct RNTI(s) on one cell  OK"
  else err "    srsdu$d   $got/$want distinct RNTI(s) -- UEs collided"; FAIL=1; fi
done

echo "  --- data path: ping every UE from the core ---"
for c_ in $(docker ps --filter "name=srsue" --format '{{.Names}}' | sort -V); do
  ip=$(docker exec "$c_" ip -br addr show tun_srsue 2>/dev/null | awk '{print $3}' | cut -d/ -f1)
  [ -z "$ip" ] && continue
  if docker exec open5gs_5gc ping -c 2 -W 2 "$ip" >/dev/null 2>&1; then
    echo "    $c_  $ip  OK"
  else err "    $c_  $ip  UNREACHABLE"; FAIL=1; fi
done

echo "  --- telemetry stack ---"
for t in cadvisor prometheus influxdb metrics_server; do
  if docker ps --format '{{.Names}}' | grep -qx "$t"; then echo "    $t  OK"
  else err "    $t  MISSING"; FAIL=1; fi
done

echo "  --- tc / stress-ng present in every target ---"
MISS=""
for t in srscu0 $(seq -f "srsdu%g" 0 $((NDU-1))); do
  docker exec "$t" which tc        >/dev/null 2>&1 || MISS="$MISS $t:tc"
  docker exec "$t" which stress-ng >/dev/null 2>&1 || MISS="$MISS $t:stress-ng"
done
echo "    missing:${MISS:- none}"
[ -n "$MISS" ] && FAIL=1

if [ "$FAIL" -eq 0 ]; then c "ALL CHECKS PASSED - stack ready"; exit 0
else err "CHECKS FAILED"; exit 1; fi
