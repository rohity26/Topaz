#!/usr/bin/env bash
# BOTH-direction queue sweep (RLC tx queue-size AND du_ue_data_executor_queue_size = N). Queue-size sweep on a FRESH 1cu1du stack (srscu0/srsdu0/srsue0), DL UDP only.
# Stack is torn down and rebuilt for every queue size. Logs: data_fs_plane/qtune_both.log, qtune_both_results.csv
set -u
R=/home/oran4/topaz/topaz-latest; D=$R/experimental_phase0/data_fs_plane
LOG=$D/qtune_both.log; RES=$D/qtune_both_results.csv
SIZES="${SIZES:-4096 256 64 16 8 4 2 1}"; RATES="${RATES:-1.22 5 20 40 70}"; DUR=${DUR:-15}
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a $LOG; }
up(){ docker compose -p topaz-latest "$@" >/dev/null 2>&1; }
fresh(){ docker rm -f $(docker ps -aq --filter "name=^srs") >/dev/null 2>&1; sleep 3; }
: > $LOG; echo "queue_size,offered_mbps,recv_mbps,loss_pct,lost,total" > $RES
trap 'log "cleanup: removing srs containers"; fresh' EXIT
for N in $SIZES; do
  CONF=$R/RAN/du_qtboth_$N.conf
  cp $R/RAN/du_1cu10du_0.conf $CONF
  cat >> $CONF <<Q

qos:
  -
    five_qi: 9
    rlc:
      mode: am
      am:
        tx:
          sn: 18
          t-poll-retransmit: 80
          max-retx-threshold: 4
          poll-pdu: 4
          poll-byte: 25
          queue-size: $N
        rx:
          sn: 18
          t-reassembly: 80
          t-status-prohibit: 10
    f1u_du:
      backoff_timer: 10

expert_execution:
  queues:
    du_ue_data_executor_queue_size: $N
Q
  log "=== queue-size $N: fresh 1cu1du stack"
  fresh
  up -f $R/docker-compose-cu-1cu1du.yaml up -d --no-deps cu0; sleep 12
  QT_CONF=$CONF up -f $R/docker-compose-du-1cu1du.yaml -f $R/docker-compose-du-1cu1du-qt.yaml up -d --no-deps du0; sleep 25
  up -f $R/docker-compose-ue-1cu1du.yaml up -d --no-deps ue0
  IP=""; for i in $(seq 1 36); do sleep 5
    IP=$(docker exec srsue0 ip -o -4 addr show tun_srsue 2>/dev/null | awk '{print $4}' | cut -d/ -f1); [ -n "$IP" ] && break; done
  [ -z "$IP" ] && { log "  UE did not attach for size $N"; echo "$N,NA,NA,NA,NA,NA" >> $RES; continue; }
  log "  UE up $IP"
  docker exec -d srsue0 ping -i 2 10.45.1.1 >/dev/null 2>&1
  for B in $RATES; do
    docker exec srsue0 pkill -f 'iperf -s' >/dev/null 2>&1; docker exec srsue0 rm -f /tmp/qs.log
    docker exec -d srsue0 sh -c "iperf -s -u -B $IP -p 5301 -i $DUR -y C > /tmp/qs.log 2>&1"; sleep 1
    docker exec open5gs_5gc iperf -c $IP -u -b ${B}M -t $DUR -p 5301 >/dev/null 2>&1; sleep 2
    L=""; for w in $(seq 1 15); do L=$(docker exec srsue0 grep -E ',0\.0-1[0-9]\.' /tmp/qs.log 2>/dev/null | tail -n 1); [ -n "$L" ] && break; sleep 2; done
    V=$(echo "$L" | awk -F, 'NF>=13{printf "%.2f,%s,%s,%s",$9/1e6,$13,$11,$12}'); [ -z "$V" ] && V="NA,NA,NA,NA"
    echo "$N,$B,$V" >> $RES; log "  size=$N offered=${B}M -> recv,loss%,lost,total = $V"
  done
done
log "=== DONE ==="
