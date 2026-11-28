#!/usr/bin/env bash
# NORMAL (training) collection on a SPLIT-INTERFACE stack with UPLINK + DOWNLINK traffic.
# The stack must already be up and verified (e.g. start_setup_4cu_fh.sh).
#
#   ./run_train_fh.sh <topology> <hours> [out_name]
#     topology : 4cu      (srscu0-3 with 2/1/3/4 DUs; compose cu++ / du-fh / ue-fh)
#                1cu10du  (srscu0 with srsdu0-9; cu-1cu10du / du-1cu10du-fh / ue-fh)
#     hours    : e.g. 1 for a sample, 50 for the full run
#     out_name : default train_normal_<topology>_fh_bidir_<hours>h.csv
#
# Traffic: test_traffic_bidir.py, downlink unchanged from the downlink-only sets plus
# uplink at the same per-UE rate (DL_FACTOR = UL_FACTOR = 1), 25-slot curve, 900 s
# slots, staggered 60 s transitions in both directions.
# Columns: new_allPromQuery_fh.txt (old 541 queries + DU eth2 tx/rx), pinned to
# schema_fh_894.csv so every split-interface collection has the same 894 columns.
set -u
BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EXP="$BASE_DIR/experimental_phase0"
DATA="$EXP/data_fs_plane"
TOPO="${1:?topology (4cu)}"; HOURS="${2:?hours}"
OUT="${3:-train_normal_${TOPO}_fh_bidir_${HOURS}h.csv}"
SCHEMA="$DATA/schema_fh_894.csv"

case "$TOPO" in
  4cu)
    export COMPOSE_CU=docker-compose-cu++.yaml COMPOSE_DU=docker-compose-du-fh.yaml COMPOSE_UE=docker-compose-ue-fh.yaml
    export N_UES=10
    export TARGET_ENTITIES="srscu0,srscu1,srscu2,srscu3,srsdu0,srsdu1,srsdu2,srsdu3,srsdu4,srsdu5,srsdu6,srsdu7,srsdu8,srsdu9"
    ;;
  1cu10du)
    # One CU (srscu0) with srsdu0-9. DU compose mounts du_1cu10du_fh_N.conf --
    # NOT du_fh_N.conf, which points at the four CUs of the 4-CU topology.
    # UE compose is shared: ue_fh_N.conf is byte-identical to the 1cu10du UE
    # configs and the UEs live only on fronthaul-net.
    export COMPOSE_CU=docker-compose-cu-1cu10du.yaml COMPOSE_DU=docker-compose-du-1cu10du-fh.yaml COMPOSE_UE=docker-compose-ue-fh.yaml
    export N_UES=10
    export TARGET_ENTITIES="srscu0,srsdu0,srsdu1,srsdu2,srsdu3,srsdu4,srsdu5,srsdu6,srsdu7,srsdu8,srsdu9"
    ;;
  *) echo "unknown topology '$TOPO' (defined: 4cu, 1cu10du)"; exit 1 ;;
esac

[ -f "$SCHEMA" ] || { echo "schema file missing: $SCHEMA"; exit 1; }
[ -e "$DATA/$OUT" ] && { echo "$DATA/$OUT already exists -- move it first"; exit 1; }

export INFLUXDB_TOKEN="605bc59413b7d5457d181ccf20f9fda15693f81b068d70396cc183081b264f3b"
export RATE_UES=10                 # per-UE rate identical to the earlier collections
export DL_FACTOR=1.0 UL_FACTOR=1.0
export PROM_QUERY_FILE=new_allPromQuery_fh.txt
export TRAFFIC_OWNS_CORE_SERVERS=1 # test_traffic_bidir.py runs the core-side UDP servers

for pat in test_traffic.py test_traffic_bidir.py scrapper_prometheus_backup.py; do
  for p in $(ps -eo pid,args | awk -v s="$pat" '$2 ~ /python3/ && $3 ~ s"$" {print $1}'); do kill "$p"; done
done
docker exec open5gs_5gc pkill -9 -f iperf 2>/dev/null
# Pre-publish slot 0 so traffic is already at that rate through the scrapper's settle.
python3 - "$DATA/traffic_slot.json" "$RATE_UES" <<'EOF'
import json, sys
gb = 11.0   # TRAFFIC_DISTRIBUTION[0]
json.dump({"epoch": 0, "gb_window": gb, "mbps_per_ue": round(gb * 1000 / 900 / int(sys.argv[2]), 4),
           "label": "normal_slot0_11.0Gb", "set_at": "pre-start"}, open(sys.argv[1], "w"))
EOF
sleep 2

TAG="${OUT%.csv}"
nohup python3 "$EXP/test_traffic_bidir.py" > "$DATA/traffic_gen_${TAG}.log" 2>&1 &
echo "traffic generator PID $!  -> $DATA/traffic_gen_${TAG}.log"
nohup python3 "$EXP/scrapper_prometheus_backup.py" --mode normal \
  --normal-hours "$HOURS" --normal-out "$OUT" --schema-from "$SCHEMA" \
  > "$DATA/scrapper_${TAG}.log" 2>&1 &
SP=$!
sleep 5
kill -0 "$SP" 2>/dev/null || { echo "scrapper died:"; tail -20 "$DATA/scrapper_${TAG}.log"; exit 1; }
echo "scrapper PID $SP  -> $DATA/scrapper_${TAG}.log"
echo "output: $DATA/$OUT  (${HOURS} h; rows start ~2 min from now)"
