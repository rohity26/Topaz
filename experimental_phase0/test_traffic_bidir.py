"""Uplink + downlink UDP traffic with a bounded, staggered rate change.

Same design as test_traffic.py (downlink only), extended to both directions.

Streams
-------
Every UE carries SUBFLOWS downlink and SUBFLOWS uplink streams:

  downlink  client in the core  ->  server in the UE  (bound to tun_srsue, ports 5001-5004)
  uplink    client in the UE    ->  server in the core (bound to 10.45.1.1, one port per
            stream: 6000 + 10*ue_index + k, so every uplink stream can be killed,
            checked and restarted on its own)

The uplink client binds to the UE's tun_srsue address, so the bytes go through the
radio (UE -> DU -> CU -> core) and load DU eth0 egress / CU eth0 ingress / CU eth2
egress -- the reverse of the downlink path.

Rates
-----
The scrapper publishes Mbps per UE for the current slot. Downlink gets DL_FACTOR x
that, uplink UL_FACTOR x that (defaults 1.0 / 1.0: downlink identical to the
downlink-only collections, plus uplink at the same per-UE rate).

Rate change
-----------
As in test_traffic.py: one stream at a time, KILL THEN START, spread over
TRANSITION_WINDOW. The order is round-robin with sub-flow index outer and UE inner,
and each UE's downlink and uplink stream of the same index are adjacent, so every
UE -- and both directions -- move in lockstep. With k of N streams moved, each
direction's offered load is a weighted average of the old and new rate; at most
one stream (1/N of the load) is briefly down, and neither direction ever drops to
zero.
"""

import json
import os
import re
import signal
import subprocess
import sys
import time

CORE = "open5gs_5gc"
CORE_IP = "10.45.1.1"

SUBFLOWS          = 4
TRANSITION_WINDOW = 60.0     # seconds to walk from the old rate to the new one
CLIENT_DURATION   = 1500     # outlives a 900 s slot; cut at the boundary anyway
POLL_SEC          = 3
DL_PORTS          = [5001, 5002, 5003, 5004]
DL_FACTOR         = float(os.environ.get("DL_FACTOR", 1.0))
UL_FACTOR         = float(os.environ.get("UL_FACTOR", 1.0))

SLOT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                         "data_fs_plane", "traffic_slot.json")


def sh(cmd):
    return subprocess.run(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def out(cmd):
    try:
        return subprocess.check_output(cmd, shell=True, text=True, stderr=subprocess.DEVNULL)
    except Exception:
        return None


def ue_ids():
    o = out("docker ps --filter 'name=srsue' --format '{{.Names}}'") or ""
    return sorted((x for x in o.split() if re.fullmatch(r"srsue\d+", x)),
                  key=lambda n: int(n[5:]))


def ue_ip(ue):
    o = out(f"docker exec {ue} ip -o -4 addr show tun_srsue")
    try:
        return o.split()[3].split("/")[0]
    except Exception:
        return None


def ul_port(ue, s):
    return 6000 + 10 * int(ue[5:]) + s + 1


# ---- one stream = (direction, ue, sub-flow index) ---------------------------------
def streams(ue_map):
    """Round-robin: sub-flow outer, UE inner, DL and UL of the same UE adjacent."""
    return [(d, ue, s) for s in range(SUBFLOWS) for ue in ue_map for d in ("DL", "UL")]


def start_stream(d, ue, s, ue_map, mbps_per_ue):
    ip = ue_map[ue]
    if d == "DL":
        rate = mbps_per_ue * DL_FACTOR / SUBFLOWS
        sh(f"docker exec -d {CORE} iperf -c {ip} -u -b {rate:.4f}M -p {DL_PORTS[s]} -t {CLIENT_DURATION}")
    else:
        rate = mbps_per_ue * UL_FACTOR / SUBFLOWS
        sh(f"docker exec -d {ue} iperf -c {CORE_IP} -u -B {ip} -b {rate:.4f}M "
           f"-p {ul_port(ue, s)} -t {CLIENT_DURATION}")


def kill_stream(d, ue, s, ue_map):
    if d == "DL":
        sh(f"docker exec {CORE} pkill -9 -f 'iperf -c {ue_map[ue]} .*-p {DL_PORTS[s]}( |$)'")
    else:
        sh(f"docker exec {ue} pkill -9 -f 'iperf -c {CORE_IP} .*-p {ul_port(ue, s)}( |$)'")


# ---- servers ------------------------------------------------------------------------
def start_dl_servers(ue, ip, ports=DL_PORTS):
    for p in ports:
        sh(f"docker exec -d {ue} iperf -s -u -B {ip} -p {p}")


def start_ul_servers(ue_map, ports=None):
    for p in (ports if ports is not None else [ul_port(u, s) for u in ue_map for s in range(SUBFLOWS)]):
        sh(f"docker exec -d {CORE} iperf -s -u -B {CORE_IP} -p {p}")


def start_keepalive(ue):
    sh(f"docker exec {ue} pkill -f 'ping -i 2'")
    sh(f"docker exec -d {ue} ping -i 2 {CORE_IP}")


def ports_in(ps_text, role):
    """Ports of iperf processes in a `ps -eo args` dump. role: ' -s' or ' -c'."""
    res = {}
    for ln in (ps_text or "").splitlines():
        if "iperf" not in ln or role not in ln:
            continue
        t = ln.split()
        try:
            p = int(t[t.index("-p") + 1])
            peer = t[t.index("-c") + 1] if role == " -c" else None
            res.setdefault(p, set()).add(peer)
        except (ValueError, IndexError):
            pass
    return res


# ---- cold start / transition / heal ------------------------------------------------
def arm_all(ue_map, mbps):
    for d, ue, s in streams(ue_map):
        start_stream(d, ue, s, ue_map, mbps)
    return len(streams(ue_map))


def transition(ue_map, mbps):
    flows = streams(ue_map)
    step = TRANSITION_WINDOW / len(flows)
    t0 = time.time()
    for i, (d, ue, s) in enumerate(flows):
        kill_stream(d, ue, s, ue_map)          # old stream down first
        start_stream(d, ue, s, ue_map, mbps)   # replacement up immediately after
        rest = t0 + (i + 1) * step - time.time()
        if rest > 0:
            time.sleep(rest)
    print(f"[TrafficGen]   transition done in {time.time()-t0:.1f}s over {len(flows)} streams "
          f"(DL {mbps*DL_FACTOR:.4f} / UL {mbps*UL_FACTOR:.4f} Mbps per UE)", flush=True)


def heal(ue_map, mbps):
    """Restart whatever died: DL clients + UL servers (core), UL clients + DL servers +
    keepalive (each UE). One `ps` per container per poll."""
    core_ps = out(f"docker exec {CORE} ps -eo args")
    if core_ps is not None:
        dl_live = ports_in(core_ps, " -c")
        ul_srv = ports_in(core_ps, " -s")
        for ue, ip in ue_map.items():
            for s in range(SUBFLOWS):
                if ip not in dl_live.get(DL_PORTS[s], set()):
                    start_stream("DL", ue, s, ue_map, mbps)
                    print(f"[TrafficGen]   DL {ue}:{DL_PORTS[s]} died -- restarted", flush=True)
        miss = [ul_port(u, s) for u in ue_map for s in range(SUBFLOWS) if ul_port(u, s) not in ul_srv]
        if miss:
            start_ul_servers(ue_map, miss)
            print(f"[TrafficGen]   UL servers restarted in core on ports {miss}", flush=True)
    for ue, ip in ue_map.items():
        ps = out(f"docker exec {ue} ps -eo args")
        if ps is None:
            continue                               # container mid-restart; next poll
        ul_live = ports_in(ps, " -c")
        dl_srv = ports_in(ps, " -s")
        for s in range(SUBFLOWS):
            if ul_port(ue, s) not in ul_live:
                start_stream("UL", ue, s, ue_map, mbps)
                print(f"[TrafficGen]   UL {ue}:{ul_port(ue, s)} died -- restarted", flush=True)
        miss = [p for p in DL_PORTS if p not in dl_srv]
        if miss:
            start_dl_servers(ue, ip, miss)
            print(f"[TrafficGen]   DL servers restarted on {ue} ports {miss}", flush=True)
        if "ping -i 2" not in ps:
            sh(f"docker exec -d {ue} ping -i 2 {CORE_IP}")


def read_slot():
    try:
        with open(SLOT_FILE) as f:
            d = json.load(f)
        return int(d["epoch"]), float(d["mbps_per_ue"]), d.get("label", "")
    except Exception:
        return None


def cleanup(*_):
    print("\n[TrafficGen] cleaning up...", flush=True)
    sh(f"docker exec {CORE} pkill -9 -f 'iperf'")
    for ue in ue_ids():
        sh(f"docker exec {ue} pkill -9 -f 'iperf'")
        sh(f"docker exec {ue} pkill -f 'ping -i 2'")
    sys.exit(0)


def main():
    signal.signal(signal.SIGINT, cleanup)
    signal.signal(signal.SIGTERM, cleanup)

    ue_map = {u: ip for u in ue_ids() for ip in [ue_ip(u)] if ip}
    n = len(ue_map) * SUBFLOWS
    print(f"[TrafficGen] UPLINK+DOWNLINK UDP, {len(ue_map)} UEs x {SUBFLOWS} sub-flows x 2 directions "
          f"= {2*n} streams (DL {n}, UL {n}); DL_FACTOR {DL_FACTOR} UL_FACTOR {UL_FACTOR}; "
          f"transition window {TRANSITION_WINDOW:.0f}s", flush=True)
    if not ue_map:
        print("[TrafficGen] no attached UEs found -- exiting", flush=True)
        return

    for ue, ip in ue_map.items():
        start_dl_servers(ue, ip)
        start_keepalive(ue)
    start_ul_servers(ue_map)
    time.sleep(2)

    cur_epoch = None
    while True:
        slot = read_slot()
        if slot is None:
            time.sleep(POLL_SEC)
            continue

        # A stack restart can recreate the UEs and hand out new tun addresses.
        for ue in list(ue_map):
            now_ip = ue_ip(ue)
            if now_ip and now_ip != ue_map[ue]:
                print(f"[TrafficGen]   {ue} ip {ue_map[ue]} -> {now_ip}", flush=True)
                ue_map[ue] = now_ip
                start_dl_servers(ue, now_ip)
        epoch, mbps, label = slot

        if cur_epoch is None:
            k = arm_all(ue_map, mbps)
            print(f"[TrafficGen] slot {epoch} ({label}): cold start, {k} streams, "
                  f"DL {mbps*DL_FACTOR:.4f} / UL {mbps*UL_FACTOR:.4f} Mbps per UE", flush=True)
            cur_epoch = epoch
        else:
            heal(ue_map, mbps)

        if epoch != cur_epoch:
            print(f"[TrafficGen] slot {epoch} ({label}): staggered change to "
                  f"DL {mbps*DL_FACTOR:.4f} / UL {mbps*UL_FACTOR:.4f} Mbps per UE "
                  f"over {TRANSITION_WINDOW:.0f}s", flush=True)
            transition(ue_map, mbps)
            cur_epoch = epoch

        time.sleep(POLL_SEC)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        cleanup()
