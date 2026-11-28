#!/usr/bin/env bash
# Exp 3 bring-up: 1 CU + N DUs with a VARYING number of UEs per DU.
#
#   usage: start_setup_varue.sh <1|2|3|4> [--clean]
#
#   N=1  UEs per DU [2]          2 UEs
#   N=2              [2,3]       5 UEs
#   N=3              [1,2,3]     6 UEs
#   N=4              [1,2,3,4]  10 UEs
#
# Nothing in the original tree is touched: this drives the *-varue{N}du compose
# files and the ue_varue_du*_s*.conf configs.
#
# Differs from start_setup_1cu*du.sh in one important way: with several UEs on a
# cell the c-rnti values are 0x4601, 0x4602, ... so a "every UE is on 0x4601"
# check is wrong. What must hold instead is that EACH CELL has exactly one UE on
# 0x4601 -- that is the UE the 300 radio columns are filtered to -- and that the
# RNTIs within a cell are distinct.
set -u
N="${1:-}"
case "$N" in 1|2|3|4) ;; *) echo "usage: $0 <1|2|3|4> [--clean]"; exit 2;; esac

BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EXP_DIR="$BASE_DIR/experimental_phase0"
PROJ="$(basename "$BASE_DIR")"
MAP="$EXP_DIR/data_fs_plane/ue_du_map_varue${N}du.json"

log(){ echo -e "\e[32m[$(date +%H:%M:%S)]\e[0m $*"; }
err(){ echo -e "\e[31m[$(date +%H:%M:%S)]\e[0m $*"; }

[ -f "$MAP" ] || { err "missing $MAP"; exit 1; }

CUS=(srscu0)
mapfile -t DUS < <(python3 -c "print('\n'.join(f'srsdu{i}' for i in range($N)))")
mapfile -t UES < <(python3 -c "
import json;m=json.load(open('$MAP'))
print('\n'.join(sorted(m,key=lambda x:int(x[5:]))))")
NUE=${#UES[@]}
NTGT=$(( ${#CUS[@]} + ${#DUS[@]} ))

log "Topology 1CU+${N}DU : ${#DUS[@]} DU, ${NUE} UE"
python3 -c "
import json,collections;m=json.load(open('$MAP'))
b=collections.defaultdict(list)
for u,d in m.items(): b[d['du']].append(u)
for du in sorted(b): print(f'    {du}: {len(b[du])} UE  ({\" \".join(sorted(b[du]))})')"

if [[ "${2:-}" == "--clean" ]]; then
  log "Tearing down every container"
  docker rm -f $(docker ps -aq) >/dev/null 2>&1
  sleep 3
fi

log "Step 1/7: networks"
for n in oran-intel telemetry-net core-net; do
  docker network inspect "$n" >/dev/null 2>&1 || docker network create "$n" >/dev/null 2>&1
done

log "Step 2/7: Prometheus + cAdvisor"
if ! docker ps --format '{{.Names}}' | grep -q '^cadvisor$'; then
  docker run -d --name cadvisor --network oran-intel -p 8080:8080 \
    -v /:/rootfs:ro -v /var/run:/var/run:rw -v /sys:/sys:ro -v /var/lib/docker/:/var/lib/docker:ro \
    gcr.io/cadvisor/cadvisor:latest >/dev/null || exit 1
fi
if ! docker ps --format '{{.Names}}' | grep -q '^prometheus$'; then
  docker run -d --name prometheus --network oran-intel -p 9090:9090 \
    -v "$BASE_DIR/setup/prometheus:/prometheus-data" \
    prom/prometheus:latest --config.file=/prometheus-data/prometheus.yml >/dev/null || exit 1
fi
sleep 5

log "Step 3/7: 5GC + the single CU (subscriber DB seeded from subscriber_db_varue.csv)"
docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-cu-varue.yaml" up -d || exit 1
sleep 20

log "Step 4/7: verifying the 18 subscribers were seeded"
NSUB=0
for i in $(seq 1 30); do
  NSUB=$(docker exec open5gs_5gc mongosh --quiet open5gs \
           --eval 'db.subscribers.countDocuments({})' 2>/dev/null | tr -dc '0-9')
  [ "${NSUB:-0}" -ge 18 ] && break
  sleep 2
done
echo "    subscribers in open5gs: ${NSUB:-0} (need >= 18)"
if [ "${NSUB:-0}" -lt 18 ]; then
  err "subscriber DB was not seeded -- the extra UEs cannot attach"
  err "check: docker logs open5gs_5gc 2>&1 | grep SUBSCRIBER_DB"
  exit 1
fi

log "Step 5/7: ${#DUS[@]} DU(s) (all F1 -> 175.53.1.11)"
docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-du-varue${N}du.yaml" up -d || exit 1
sleep 25

log "Step 6/7: ${NUE} UE(s) + telemetry"
docker compose -p "$PROJ" -f "$BASE_DIR/docker-compose-ue-varue${N}du.yaml" up -d || exit 1
sleep 30

log "Step 7/7: injecting tc / pkill / stress-ng into all ${NTGT} stress targets"
TC=$(readlink -f "$(which tc)"); PK=$(readlink -f "$(which pkill)")
for c in "${CUS[@]}" "${DUS[@]}"; do
  for d in /usr/sbin/tc /usr/bin/tc /bin/tc; do docker cp "$TC" "$c:$d" >/dev/null 2>&1; done
  for d in /usr/bin/pkill /bin/pkill;             do docker cp "$PK" "$c:$d" >/dev/null 2>&1; done
  docker exec -u 0 "$c" chmod +x /usr/sbin/tc /usr/bin/tc /bin/tc /usr/bin/pkill /bin/pkill >/dev/null 2>&1
  if ! docker exec "$c" which stress-ng >/dev/null 2>&1; then
    docker exec -u 0 "$c" mkdir -p /tmp/pkgs >/dev/null 2>&1
    docker cp "$EXP_DIR/offline_packages/." "$c:/tmp/pkgs/" >/dev/null 2>&1
    docker exec -u 0 "$c" dpkg -iR /tmp/pkgs/ >/dev/null 2>&1
    docker exec -u 0 "$c" rm -rf /tmp/pkgs >/dev/null 2>&1
  fi
done

echo; log "================= VERIFICATION ================="
fail=0
echo "  containers running : $(docker ps -q | wc -l)"

echo "  --- F1: all ${#DUS[@]} DU(s) attached to srscu0 ---"
for d in "${DUS[@]}"; do
  if docker logs "$d" 2>&1 | grep -q "F1-C: Connection to CU-CP.*completed"; then
    printf "    %-8s F1 OK\n" "$d"
  else printf "    %-8s \e[31mF1 NOT ESTABLISHED\e[0m\n" "$d"; fail=1; fi
done

echo "  --- UEs attached (tun_srsue up) ---"
n=0; for u in "${UES[@]}"; do
  if docker exec "$u" ip -4 addr show tun_srsue >/dev/null 2>&1; then n=$((n+1))
  else printf "    %-8s \e[31mno PDU session\e[0m\n" "$u"; fi
done
echo "    $n/${NUE} attached"; [ "$n" -eq "$NUE" ] || fail=1

echo "  --- c-rnti per DU (RNTIs are per-DU: 0x4601, 0x4602, ... one per cell) ---"
for du in "${DUS[@]}"; do
  mapfile -t cellues < <(python3 -c "
import json;m=json.load(open('$MAP'))
print('\n'.join(sorted((u for u,d in m.items() if d['du']=='$du'),key=lambda x:int(x[5:]))))")
  rn=""
  for u in "${cellues[@]}"; do
    v=$(docker logs "$u" 2>&1 | grep -o 'c-rnti=0x[0-9a-f]*' | tail -1 | cut -d= -f2)
    rn="$rn ${v:-NONE}"
  done
  cnt=${#cellues[@]}
  uniq=$(echo $rn | tr ' ' '\n' | sort -u | wc -l)
  none=$(echo $rn | tr ' ' '\n' | grep -c '^NONE$')
  printf "    %-8s %d cell/UE ->%s" "$du" "$cnt" "$rn"
  if [ "$uniq" -eq "$cnt" ] && [ "$none" -eq 0 ]; then echo "   OK"
  else echo -e "   \e[31mBAD (distinct=$uniq/$cnt, missing=$none)\e[0m"; fail=1; fi
done

echo "  --- cells up on each DU (one per UE) ---"
for du in "${DUS[@]}"; do
  nc=$(docker logs "$du" 2>&1 | grep -c "^Cell pci=")
  want=$(python3 -c "
import json;m=json.load(open('$MAP'))
print(sum(1 for d in m.values() if d['du']=='$du'))")
  printf "    %-8s %s/%s cells started\n" "$du" "$nc" "$want"
  [ "$nc" -eq "$want" ] || fail=1
done

echo "  --- CU interfaces ---"
printf "    srscu0 eth0=%s eth2=%s\n" \
  "$(docker exec srscu0 ip -4 -o addr show eth0 2>/dev/null | awk '{print $4}' | head -1)" \
  "$(docker exec srscu0 ip -4 -o addr show eth2 2>/dev/null | awk '{print $4}')"

echo "  --- tc / stress-ng in all ${NTGT} targets ---"
m=""; for c in "${CUS[@]}" "${DUS[@]}"; do
  docker exec "$c" tc -V >/dev/null 2>&1 || m="$m $c(tc)"
  docker exec "$c" which stress-ng >/dev/null 2>&1 || m="$m $c(sng)"
done
echo "    missing:${m:- none}"; [ -z "$m" ] || fail=1

echo
if [ "$fail" -eq 0 ]; then log "ALL CHECKS PASSED - stack ready"; else err "CHECKS FAILED - do not start collection"; fi
exit $fail
