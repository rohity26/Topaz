#!/usr/bin/env bash
# 1-CU / 10-DU topology bring-up, SPLIT-INTERFACE (fronthaul) variant.
# Same as start_setup_4cu.sh, but DUs and UEs come from docker-compose-du-1cu10du-fh.yaml /
# docker-compose-ue-fh.yaml: ZMQ I/Q runs on fronthaul-net (177.53.0.0/16, DU eth2),
# so DU eth0 carries F1 to the CU only. The CU layer is unchanged.
#
#   --clean   remove every container first
#   --build   build all images before bringing anything up (first run on a host)
set -u
BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJ="$(basename "$BASE_DIR")"          # compose project = directory name
COMPOSE_CU="$BASE_DIR/docker-compose-cu-1cu10du.yaml"
COMPOSE_DU="$BASE_DIR/docker-compose-du-1cu10du-fh.yaml"
COMPOSE_UE="$BASE_DIR/docker-compose-ue-fh.yaml"
CUS=(srscu0)
DUS=(srsdu0 srsdu1 srsdu2 srsdu3 srsdu4 srsdu5 srsdu6 srsdu7 srsdu8 srsdu9)
UES=(srsue0 srsue1 srsue2 srsue3 srsue4 srsue5 srsue6 srsue7 srsue8 srsue9)
N_TARGETS=$(( ${#CUS[@]} + ${#DUS[@]} ))
log(){ echo -e "\e[32m[$(date +%H:%M:%S)]\e[0m $*"; }
err(){ echo -e "\e[31m[$(date +%H:%M:%S)]\e[0m $*"; }

for a in "$@"; do
  case "$a" in
    --clean|--build) ;;
    *) err "Unknown argument: $a"; exit 1 ;;
  esac
done

if [[ " $* " == *" --clean "* ]]; then
  log "Tearing down every container"
  docker rm -f $(docker ps -aq) >/dev/null 2>&1
  sleep 3
fi

log "Step 1/6: networks"
# The compose files pin static addresses, so each network needs an explicit subnet
# that contains them: redis sits at 175.24.0.1 and metrics-server at 171.40.1.4,
# hence /8 for the first two. Without --subnet docker picks its own range and every
# container with a fixed IP fails to start.
declare -A SUBNET=([oran-intel]=175.0.0.0/8 [telemetry-net]=171.0.0.0/8 [core-net]=176.53.0.0/16 [fronthaul-net]=177.53.0.0/16)
for n in oran-intel telemetry-net core-net fronthaul-net; do
  docker network inspect "$n" >/dev/null 2>&1 || \
    docker network create --subnet="${SUBNET[$n]}" "$n" >/dev/null || exit 1
done

if [[ " $* " == *" --build "* ]]; then
  log "Building images (srsRAN takes a long time on first build)"
  docker compose -p "$PROJ" -f "$COMPOSE_CU" build || exit 1
  docker compose -p "$PROJ" -f "$COMPOSE_UE" build || exit 1
fi

log "Step 2/6: Prometheus + cAdvisor"
# This host is also a Kubernetes node: unrestricted, cAdvisor exports every pod
# cgroup (~150 MB, ~10 s per scrape), so the 1 s Prometheus scrape always times out
# and every container column is written as 0.0. Limit it to docker containers and
# to the metric groups new_allPromQuery.txt reads (cpu_user, memory usage/cache,
# network bytes/drops, fs read/write bytes), and drop the per-series container_label_*
# copies of every pod label on the host (~5 kB per line; the queries use only name/id).
# Values for our containers are unchanged.
if ! docker ps --format '{{.Names}}' | grep -q '^cadvisor$'; then
  docker run -d --name cadvisor --network oran-intel -p 8080:8080 \
    -v /:/rootfs:ro -v /var/run:/var/run:rw -v /sys:/sys:ro -v /var/lib/docker/:/var/lib/docker:ro \
    gcr.io/cadvisor/cadvisor:latest \
    --docker_only=true --store_container_labels=false \
    --enable_metrics=cpu,memory,network,diskIO >/dev/null || exit 1
fi
if ! docker ps --format '{{.Names}}' | grep -q '^prometheus$'; then
  docker run -d --name prometheus --network oran-intel -p 9090:9090 \
    -v "$BASE_DIR/setup/prometheus:/prometheus-data" \
    prom/prometheus:latest --config.file=/prometheus-data/prometheus.yml >/dev/null || exit 1
fi
sleep 5

log "Step 3/6: 5GC + 4 CUs"
docker compose -p "$PROJ" -f "$COMPOSE_CU" up -d || exit 1
sleep 20

log "Step 4/6: ${#DUS[@]} DUs"
docker compose -p "$PROJ" -f "$COMPOSE_DU" up -d || exit 1
# 10 DUs on a loaded host need longer than the 4-CU script's 25 s to finish F1
# setup and open their ZMQ sockets. A UE that attaches to a DU which is not
# ready yet fails and retries, and the retry lands on c-rnti 0x4602/0x4603 --
# which the scrapper's RNTI_FILTER=4601 then drops, writing 30 zero columns for
# that PCI for the whole run. That is what the first bring-up produced (6/10
# wrong). Settle long enough that every UE attaches on its first attempt.
sleep 75

log "Step 5/6: ${#UES[@]} UEs + telemetry"
docker compose -p "$PROJ" -f "$COMPOSE_UE" up -d || exit 1
sleep 75

log "Step 6/6: injecting tc / pkill / stress-ng into all $N_TARGETS stress targets"
TC=$(readlink -f "$(which tc)"); PK=$(readlink -f "$(which pkill)")
for c in "${CUS[@]}" "${DUS[@]}"; do
  for d in /usr/sbin/tc /usr/bin/tc /bin/tc; do docker cp "$TC" "$c:$d" >/dev/null 2>&1; done
  for d in /usr/bin/pkill /bin/pkill;             do docker cp "$PK" "$c:$d" >/dev/null 2>&1; done
  docker exec -u 0 "$c" chmod +x /usr/sbin/tc /usr/bin/tc /bin/tc /usr/bin/pkill /bin/pkill >/dev/null 2>&1
  if ! docker exec "$c" which stress-ng >/dev/null 2>&1; then
    docker exec -u 0 "$c" mkdir -p /tmp/pkgs >/dev/null 2>&1
    docker cp "$BASE_DIR/experimental_phase0/offline_packages/." "$c:/tmp/pkgs/" >/dev/null 2>&1
    docker exec -u 0 "$c" dpkg -iR /tmp/pkgs/ >/dev/null 2>&1
    docker exec -u 0 "$c" rm -rf /tmp/pkgs >/dev/null 2>&1
  fi
done

echo; log "================= VERIFICATION ================="
fail=0
echo "  containers running : $(docker ps -q | wc -l)"

echo "  --- F1: all ${#DUS[@]} DUs attached to their CU ---"
for d in "${DUS[@]}"; do
  if docker logs "$d" 2>&1 | grep -q "F1-C: Connection to CU-CP.*completed"; then
    printf "    %-8s F1 OK\n" "$d"
  else printf "    %-8s \e[31mF1 NOT ESTABLISHED\e[0m\n" "$d"; fail=1; fi
done

echo "  --- UEs attached (tun_srsue up) ---"
n=0; for u in "${UES[@]}"; do
  docker exec "$u" ip -4 addr show tun_srsue >/dev/null 2>&1 && n=$((n+1)) || printf "    %-8s \e[31mno PDU session\e[0m\n" "$u"
done
echo "    $n/${#UES[@]} attached"; [ "$n" -eq "${#UES[@]}" ] || fail=1

echo "  --- c-rnti (all must be 0x4601) ---"
r=$(for u in "${UES[@]}"; do docker logs "$u" 2>&1 | grep -o 'c-rnti=0x[0-9a-f]*' | tail -1; done | sort -u | tr '\n' ' ')
echo "    $r"; [ "$r" = "c-rnti=0x4601 " ] || { err "    RNTI not uniform"; fail=1; }

echo "  --- CU interfaces ---"
for c in "${CUS[@]}"; do
  printf "    %s eth0=%s eth2=%s\n" "$c" \
    "$(docker exec "$c" ip -4 -o addr show eth0 2>/dev/null | awk '{print $4}' | head -1)" \
    "$(docker exec "$c" ip -4 -o addr show eth2 2>/dev/null | awk '{print $4}')"
done

echo "  --- DU interfaces (eth0 = F1 175.x, eth2 = fronthaul 177.x) ---"
for d in "${DUS[@]}"; do
  e0=$(docker exec "$d" ip -4 -o addr show eth0 2>/dev/null | awk '{print $4}' | head -1)
  e2=$(docker exec "$d" ip -4 -o addr show eth2 2>/dev/null | awk '{print $4}' | head -1)
  printf "    %-8s eth0=%-16s eth2=%s\n" "$d" "$e0" "$e2"
  [[ "$e0" == 175.* && "$e2" == 177.* ]] || fail=1
done

echo "  --- tc / stress-ng in all $N_TARGETS targets ---"
m=""; for c in "${CUS[@]}" "${DUS[@]}"; do
  docker exec "$c" tc -V >/dev/null 2>&1 || m="$m $c(tc)"
  docker exec "$c" which stress-ng >/dev/null 2>&1 || m="$m $c(sng)"
done
echo "    missing:${m:- none}"; [ -z "$m" ] || fail=1

echo
if [ "$fail" -eq 0 ]; then log "ALL CHECKS PASSED - stack ready"; else err "CHECKS FAILED - do not start collection"; fi
exit $fail
