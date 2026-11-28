#!/bin/bash
# DU entrypoint for the split-interface (fronthaul) stacks.
# Interfaces are named by subnet, the same way the CU entrypoints do it, so the
# names do not depend on the order docker attaches the networks:
#   eth0 = oran-intel    (175.x)  F1 to the CU (midhaul) -- NET stress goes here
#   eth1 = telemetry-net (171.x)  metrics
#   eth2 = fronthaul-net (177.x)  ZMQ I/Q samples to the UE
IFACE=$(ip -o addr show | grep "175\." | awk '{print $2}' | head -1)
IFACE2=$(ip -o addr show | grep "171\." | awk '{print $2}' | head -1)
IFACE3=$(ip -o addr show | grep "177\." | awk '{print $2}' | head -1)

ip link set dev ${IFACE} down
ip link set dev ${IFACE2} down
ip link set dev ${IFACE3} down

# Temp names first to avoid "File exists" when names need swapping
ip link set dev ${IFACE} name tmp_oran
ip link set dev ${IFACE2} name tmp_tel
ip link set dev ${IFACE3} name tmp_fh
ip link set dev tmp_oran name eth0
ip link set dev tmp_tel name eth1
ip link set dev tmp_fh name eth2

ip link set dev eth0 up
ip link set dev eth1 up
ip link set dev eth2 up

exec "$@"
