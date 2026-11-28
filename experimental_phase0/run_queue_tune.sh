#!/usr/bin/env bash
# Short queue-size sweep on srsdu2/srsue2 (4-CU stack, DL UDP only). Logs: data_fs_plane/qtune.log, qtune_results.csv
set -u
R=/home/oran4/topaz/topaz-latest; D=$R/experimental_phase0/data_fs_plane
LOG=$D/qtune.log; RES=$D/qtune_results.csv
SIZES="${SIZES:-4096 256 64 16 8 4 2 1}"; RATES="${RATES:-1.22 5 20 40 70}"; DUR=${DUR:-15}
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a $LOG; }
DC="docker compose -p topaz-latest -f $R/docker-compose-du.yaml"
echo "queue_size,offered_mbps,recv_mbps,loss_pct,lost,total" > $RES
restore(){ log "restoring srsdu2 to original conf"; $DC up -d --no-deps --force-recreate du2 >/dev/null 2>&1; sleep 25; docker restart srsue2 >/dev/null 2>&1; }
trap restore EXIT
for N in $SIZES; do
  CONF=$R/RAN/du_qt_$N.conf
  cp $R/RAN/du_zmq_2.conf $CONF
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
Q
  log "=== queue-size $N: recreate srsdu2"
  QT_CONF=$CONF $DC -f $R/docker-compose-du-qt.yaml up -d --no-deps --force-recreate du2 >/dev/null 2>&1
  sleep 25; docker restart srsue2 >/dev/null 2>&1
  IP=""; for i in $(seq 1 30); do sleep 5
    IP=$(docker exec srsue2 ip -o -4 addr show tun_srsue 2>/dev/null | awk '{print $4}' | cut -d/ -f1); [ -n "$IP" ] && break; done
  [ -z "$IP" ] && { log "  UE did not attach for size $N"; echo "$N,NA,NA,NA,NA,NA" >> $RES; continue; }
  log "  UE up $IP"
  for B in $RATES; do
    docker exec srsue2 pkill -f 'iperf -s' >/dev/null 2>&1; docker exec srsue2 rm -f /tmp/qs.log
    docker exec -d srsue2 sh -c "iperf -s -u -B $IP -p 5301 -i $DUR -y C > /tmp/qs.log 2>&1"
    sleep 1
    docker exec open5gs_5gc iperf -c $IP -u -b ${B}M -t $DUR -p 5301 >/dev/null 2>&1; sleep 2
    L=$(docker exec srsue2 tail -n 1 /tmp/qs.log 2>/dev/null)
    # CSV: ts,srcip,sport,dstip,dport,id,interval,bytes,bps,jitter,lost,total,pct,ooo
    V=$(echo "$L" | awk -F, 'NF>=13{printf "%.2f,%s,%s,%s",$9/1e6,$13,$11,$12}')
    [ -z "$V" ] && V="NA,NA,NA,NA"
    echo "$N,$B,$V" >> $RES; log "  size=$N offered=${B}M -> recv,loss%,lost,total = $V"
  done
done
log "=== DONE ==="
