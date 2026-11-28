#!/usr/bin/env bash
# Port-flapping FEASIBILITY PROBE (not a data collection).
#
# Question: how long can 100% packet loss be held on a container's eth0 before
# the UEs drop RRC / PCIs disappear?  That ceiling decides whether port
# flapping is collectable at our 1.54 s telemetry resolution.
#
# Sweeps down-duration 1,2,3,5,8,12 s on srscu0 (F1-only) then srsdu9
# (ZMQ + F1). Stops a sweep at the first PCI loss. Fully reversible: every
# netem rule is deleted after use and the final state is verified clean.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$EXP_DIR")"
D="$EXP_DIR/data_fs_plane"
LOG="$D/portflap_probe.log"
export INFLUXDB_TOKEN="${INFLUXDB_TOKEN:-605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b}"
: > "$LOG"
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$LOG"; }

ALL_C="srscu0 srscu1 srscu2 srscu3 srsdu0 srsdu1 srsdu2 srsdu3 srsdu4 srsdu5 srsdu6 srsdu7 srsdu8 srsdu9"

pci_count(){
python3 - <<'PY'
import urllib.request,csv,io,os
TOK=os.environ["INFLUXDB_TOKEN"]
f=('from(bucket: "srsran") |> range(start: -30s) '
   '|> filter(fn: (r) => r["_measurement"] == "ue_info") '
   '|> filter(fn: (r) => r["rnti"] == "4601") |> last() '
   '|> keep(columns:["pci"])')
try:
    rq=urllib.request.Request("http://localhost:8086/api/v2/query?org=srs",data=f.encode(),
        headers={"Authorization":f"Token {TOK}","Content-Type":"application/vnd.flux","Accept":"application/csv"})
    t=rq and urllib.request.urlopen(rq,timeout=25).read().decode()
    rows=list(csv.reader(io.StringIO(t)))
    hdr=next((r for r in rows if 'pci' in r),None)
    if not hdr: print(0); raise SystemExit
    i=hdr.index('pci')
    print(len({int(r[i]) for r in rows if len(r)>i and r[i].strip().isdigit()}))
except Exception:
    print(-1)
PY
}

log "===================== PORT-FLAP PROBE START ====================="

# ---------- 1. clean slate ----------
log "[1/5] killing stray processes"
pkill -f "python3 .*test_traffic.py" 2>/dev/null || true
docker exec open5gs_5gc pkill -9 iperf  >/dev/null 2>&1 || true
docker exec open5gs_5gc pkill -9 ping   >/dev/null 2>&1 || true
for c in $ALL_C; do docker exec "$c" tc qdisc del dev eth0 root >/dev/null 2>&1 || true; done
sleep 2

# ---------- 2. stack restart (NO --remove-orphans: it killed prometheus once) ----------
log "[2/5] tearing stack down"
docker compose -p topaz-latest -f "$ROOT/docker-compose-ue++.yaml" down >/dev/null 2>&1
docker compose -p topaz-latest -f "$ROOT/docker-compose-du.yaml"   down >/dev/null 2>&1
docker compose -p topaz-latest -f "$ROOT/docker-compose-cu++.yaml" down >/dev/null 2>&1
sleep 5
log "      booting CU layer";  docker compose -p topaz-latest -f "$ROOT/docker-compose-cu++.yaml" up -d >/dev/null 2>&1; sleep 10
log "      booting DU layer";  docker compose -p topaz-latest -f "$ROOT/docker-compose-du.yaml"   up -d >/dev/null 2>&1; sleep 15
log "      booting UE layer";  docker compose -p topaz-latest -f "$ROOT/docker-compose-ue++.yaml" up -d >/dev/null 2>&1; sleep 45
N=$(docker ps --format '{{.Names}}' | grep -c '^srs' || true)
log "      containers up: ${N}/24"
[ "$N" -lt 24 ] && { log "FATAL: stack did not come up"; exit 1; }

# tc is not in the images; the collector injects it. Do the same here.
log "      injecting tc where missing"
REAL_TC=$(readlink -f "$(which tc)")
for c in $ALL_C; do
  if ! docker exec "$c" which tc >/dev/null 2>&1; then
    docker cp "$REAL_TC" "$c:/usr/sbin/tc" >/dev/null 2>&1 || true
  fi
done

# ---------- 3. traffic ----------
log "[3/5] starting traffic (11 Gb/window -> 1.222 Mbps/UE)"
python3 - <<'PY'
import json,os,time
p=os.path.join(os.path.dirname(os.path.abspath("x")),"data_fs_plane","traffic_slot.json")
p="/home/oran4/topaz/topaz-latest/experimental_phase0/data_fs_plane/traffic_slot.json"
json.dump({"epoch":0,"gb_window":11.0,"mbps_per_ue":round(11*1000/900/10,4),
           "label":"portflap_probe","set_at":time.strftime("%Y-%m-%d %H:%M:%S")},open(p,"w"))
print("slot published:",p)
PY
nohup python3 "$EXP_DIR/test_traffic.py" >> "$D/traffic_portflap_probe.log" 2>&1 &
sleep 60

# ---------- 4. baseline health ----------
log "[4/5] baseline health"
for i in 1 2 3 4 5 6; do
  P=$(pci_count)
  log "      PCI on RNTI-4601: ${P}/10 (attempt $i)"
  [ "$P" = "10" ] && break
  sleep 20
done
[ "$(pci_count)" = "10" ] || { log "FATAL: baseline is not 10/10 PCIs -- aborting before any flap"; exit 1; }
BASE_TX=$(python3 -c "
import urllib.request,urllib.parse,json
q='sum(irate(container_network_transmit_bytes_total{name=\"srscu0\",interface=\"eth0\"}[5m]))'
u='http://localhost:9090/api/v1/query?query='+urllib.parse.quote(q)
r=json.load(urllib.request.urlopen(u,timeout=10))['data']['result']
print(f\"{float(r[0]['value'][1]):.0f}\" if r else 0)")
log "      srscu0 eth0 tx baseline: ${BASE_TX} B/s"

# ---------- 5. the sweep ----------
log "[5/5] flap sweep"
for TARGET in srscu0 srsdu9; do
  log "  ---- target $TARGET ----"
  for DOWN in 1 2 3 5 8 12; do
    docker exec "$TARGET" tc qdisc replace dev eth0 root netem loss 100% >/dev/null 2>&1
    sleep "$DOWN"
    docker exec "$TARGET" tc qdisc del dev eth0 root >/dev/null 2>&1
    sleep 25
    P=$(pci_count)
    log "      down=${DOWN}s -> PCI ${P}/10"
    if [ "$P" != "10" ]; then
      log "      *** PCI LOST at down=${DOWN}s on $TARGET -- ceiling found ***"
      log "      waiting 60s to see if it self-recovers"
      sleep 60
      log "      after 60s: PCI $(pci_count)/10"
      break
    fi
  done
  docker exec "$TARGET" tc qdisc del dev eth0 root >/dev/null 2>&1 || true
done

log "  final qdisc state:"
for c in srscu0 srsdu9; do log "      $c: $(docker exec $c tc qdisc show dev eth0 2>&1 | head -1)"; done
log "  final PCI: $(pci_count)/10"
log "===================== PORT-FLAP PROBE DONE ====================="
