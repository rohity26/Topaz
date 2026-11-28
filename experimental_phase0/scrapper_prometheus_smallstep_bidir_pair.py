#!/usr/bin/env python3
"""
O-RAN srsRAN FALCON - Automated Data Collection Pipeline (Isolated Runs Mode)
=============================================================================
Performs isolated experiment runs:
  1. Restarts full stack (Containers + UEs)
  2. 5-minute setup stabilization phase (NO data collected)
  3. 10-minute NORMAL baseline collection
  4. 5-minute STRESS injection collection (CPU / MEM / NET)
  5. Saves output into dedicated per-fault CSV files: test_<target>_<fault>_rep<N>.csv

Usage:
    python3 scrapper_prometheus_backup.py [--fault-reps 1]
"""

import aiohttp
import asyncio
import time
from datetime import datetime
import logging
from aiohttp import ClientTimeout
from typing import Dict, List, Optional
import pandas as pd
import csv
import json
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync
import os
import random
import subprocess
import threading
import signal
import sys
import re
import argparse

# =====================================================================
# 1. CONFIGURATION
# =====================================================================
parser = argparse.ArgumentParser(description="O-RAN FALCON automated isolated data collection pipeline")
parser.add_argument("--normal-hours", type=float, default=0.0,
                    help="NORMAL mode: hours of continuous fault-free data to collect")
parser.add_argument("--mode", choices=["isolated", "normal"], default="isolated",
                    help="isolated = per-fault test windows; normal = one continuous fault-free stream (training data)")
parser.add_argument("--normal-out", default="train_normal_tcp.csv", help="NORMAL mode output filename")
parser.add_argument("--schema-from", default=None,
                    help="Pin the CSV header to an existing file's header, so train and test share one column set")
parser.add_argument("--fault-reps", type=int, default=1, help="Number of times to repeat ALL faults on ALL containers (default: 1)")
parser.add_argument("--anomaly-only", action="store_true", help="Kept for compatibility")
args = parser.parse_args()

FAULT_REPS = args.fault_reps
# Phase durations, overridable from the environment so a change of collection
# design does not need a code edit -- and so the command line records exactly
# what a given dataset was collected with.
WARMUP_DURATION = int(os.environ.get("WARMUP_SEC", 300))   # discarded, lets the stack settle
NORMAL_DURATION = int(os.environ.get("NORMAL_SEC", 600))   # fault-free baseline, saved
STRESS_DURATION = int(os.environ.get("STRESS_SEC", 300))   # fault injected, saved
# Recorded AFTER the stress ends, so the return to baseline is in the data
# instead of happening unobserved inside the cooldown. Rows carry
# phase=RECOVERY and is_cooldown=1; set RECOVERY_SEC=0 to switch it off and
# reproduce the old 600+300 windows exactly.
RECOVERY_DURATION = int(os.environ.get("RECOVERY_SEC", 180))  # post-stress settle, saved
FETCH_INTERVAL = float(os.environ.get("FETCH_INTERVAL", 1.0))
# Slab drop: retry until the worst container is under the floor.
# The whole drop_caches intervention exists for NO_RESTART mode, where the
# cgroup survives between windows and the docker-exec dentry/inode slab
# accumulates. In RESTART mode the cgroup is destroyed and recreated for every
# window, so the slab cannot carry over and the drop is redundant -- while
# still being a host-wide eviction that perturbs the box mid-run. Set
# SLAB_DROP_ENABLED=0 to switch it (and its settle wait) off.
SLAB_DROP_ENABLED = int(os.environ.get("SLAB_DROP_ENABLED", 1))
SLAB_FLOOR_MB = float(os.environ.get("SLAB_FLOOR_MB", 0.6))
SLAB_DROP_PASSES = int(os.environ.get("SLAB_DROP_PASSES", 8))
SLAB_DROP_WAIT = float(os.environ.get("SLAB_DROP_WAIT", 5.0))
SLAB_SETTLE_SEC = float(os.environ.get("SLAB_SETTLE_SEC", 15.0))

# Synchronization & State
experiment_complete = threading.Event()
global_stress_data: Dict[str, List[int]] = {}
stress_lock = threading.Lock()

# Paths
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXP_DIR = os.path.join(BASE_DIR, "experimental_phase0")
DATA_DIR = os.path.join(EXP_DIR, "data_fs_plane")
os.makedirs(DATA_DIR, exist_ok=True)

# Per-fault CSVs go in their own folder so a new run never overwrites the previous
# collection. test_csv/ holds the older UDP-traffic dataset — do not write into it.
OUT_DIR = os.path.join(DATA_DIR, os.environ.get("TEST_OUT_DIR", "test_csv_tcp_all"))
os.makedirs(OUT_DIR, exist_ok=True)

INPUT_FILE = os.path.join(BASE_DIR, "dataScrapper",
                          os.environ.get("PROM_QUERY_FILE", "new_allPromQuery.txt"))
PROMETHEUS_URL = "http://localhost:9090"
influxDB_Token = os.environ.get("INFLUXDB_TOKEN")
if not influxDB_Token:
    raise RuntimeError("INFLUXDB_TOKEN env var required. Export it before running this script.")
org = "srs"

NUM_WORKERS = 50
# Concurrency cap for the per-tick Prometheus fan-out. 0 = unlimited.
PROM_CONN_LIMIT = int(os.environ.get("PROM_CONN_LIMIT", NUM_WORKERS))
TIMEOUT = 10
RETRY_ATTEMPTS = 3
# The RRC check shells out to `docker logs --tail 100` once per UE. With 10 UEs
# that measured 0.60 s on this box -- half of a 1.2 s tick -- and it ran
# SYNCHRONOUSLY inside the collection loop, blocking the event loop. It is now
# (a) run in a worker thread concurrently with the Prometheus/Influx fetch so
# its cost overlaps instead of adding, and (b) sampled every Nth tick. An RRC
# release is a sticky latched flag, so sampling cannot lose one.
RRC_CHECK_EVERY = int(os.environ.get("RRC_CHECK_EVERY", 10))
# Phases were bounded purely by wall clock, so row count was duration/cadence:
# at 1.0 s/row a 600 s NORMAL gave 600 rows, but when the tick degraded to 3.3 s
# the SAME 600 s gave 182 -- too few for a model whose windows are row counts.
# With ROW_BOUND_PHASES=1 a phase instead runs until it has collected its row
# target, capped at PHASE_MAX_STRETCH x the nominal duration so a wedged stack
# still terminates. Row targets default to duration/FETCH_INTERVAL, i.e. exactly
# what the wall-clock bound used to yield at the intended cadence.
ROW_BOUND_PHASES = int(os.environ.get("ROW_BOUND_PHASES", 1))
PHASE_MAX_STRETCH = float(os.environ.get("PHASE_MAX_STRETCH", 3.0))
# Explicit per-phase row targets win over the duration/FETCH_INTERVAL estimate,
# so the row count is decoupled from the cadence: 600 NORMAL + 300 ANOMALY = the
# 900-row files produced before, at whatever s/row the box sustains.
PHASE_ROW_TARGETS = {
    "NORMAL":   int(os.environ.get("NORMAL_ROWS", 0)),
    "ANOMALY":  int(os.environ.get("ANOMALY_ROWS", 0)),
    "RECOVERY": int(os.environ.get("RECOVERY_ROWS", 0)),
}
# Emit a cadence line every N rows so "where is it now / how fast" is answerable
# from the log alone.
TICK_LOG_EVERY = int(os.environ.get("TICK_LOG_EVERY", 100))

# Containers
UE_CONTAINERS = [f"srsue{i}" for i in range(10)]
rrc_release_flags: Dict[str, bool] = {ue: False for ue in UE_CONTAINERS}
rrc_lock = threading.Lock()

# Override with TARGET_ENTITIES="srscu0,srscu1,srscu2,srscu3" to rerun a subset.
_default_targets = [f"srscu{i}" for i in range(4)] + [f"srsdu{i}" for i in range(10)]
TARGET_CONTAINERS = [c.strip() for c in os.environ["TARGET_ENTITIES"].split(",") if c.strip()] \
    if os.environ.get("TARGET_ENTITIES") else _default_targets

log_file = os.path.join(DATA_DIR, "experiment_run.log")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(message)s',
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler()
    ]
)

# Global query state
raw_queries = []
actual_queries = []
influx_headers = []
stress_headers = []
extra_headers = ["phase", "is_cooldown", "rrc_release_detected", "any_stress_active", "traffic_transition"]

# Rows collected within this many seconds of a slot change carry
# traffic_transition=1. The traffic generator walks the rate across every
# stream one at a time, so the offered load is unsettled for that window;
# flagging rather than deleting keeps the raw file honest and lets the
# dataset builder drop them.
TRANSITION_FLAG_SEC = float(os.environ.get("TRANSITION_FLAG_SEC", 90))
# Which RNTI the 300 radio columns are taken from. "4601" reproduces every
# collection up to Exp 2. "any" is required when a DU runs several cells.
RNTI_FILTER = os.environ.get("RNTI_FILTER", "4601")

# zmq_broker_sync multiplexes ONE DU cell across several UEs, so that a DU can
# serve 1-3 UEs on a single cell instead of one cell per UE. BROKER_SPEC names a
# file with one broker argument line per DU; empty means no brokers (every
# earlier collection).
BROKER_SPEC = os.environ.get("BROKER_SPEC", "")
UE_DU_MAP_FILE = os.environ.get("UE_DU_MAP", "")
BROKER_BIN  = os.environ.get("BROKER_BIN",
                             os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                          "zmq_broker_sync"))
_last_slot_change = [0.0]
# The rate most recently published to the generator. Only a CHANGE of this
# value unsettles the offered load, so only a change restarts the window
# above -- see set_traffic_slot().
_last_gb = [None]
headers = []
cnames = []

# =====================================================================
# 2. TRAFFIC SLOT CONTROL
# =====================================================================
# The traffic generator no longer runs its own 15-minute clock. This process
# picks one rate per experiment and publishes it; test_traffic.py holds that
# rate for the entire experiment and only changes it when the epoch changes.
# Result: the offered load is CONSTANT across a window's 600s normal + 300s
# stress, so no traffic step can be mistaken for a fault -- while still
# varying between experiments.
SLOT_FILE = os.path.join(DATA_DIR, "traffic_slot.json")

# SMALL-STEP COPY: first 8 slots overridden (pairs 11.0>11.9 5.6>5.5 2.7>2.8 3.0>2.9).
# Same 25-value daily curve test_traffic.py used, in Gb per 15-minute window.
TRAFFIC_DISTRIBUTION = [
    11.0, 11.2, 5.6, 5.4, 2.7, 2.8, 3.0, 2.9, 7.1, 11.1, 11.2, 11.9,
    12.4, 12.3, 13.0, 13.1, 12.9, 12.7, 12.4, 12.2, 12.0, 13.0, 14.0, 15.0, 14.0
]
NUM_UES = 10
SLOT_SECONDS = 900   # 15 minutes per slot, as in the previous training collection
# VARYING TRAFFIC in isolated mode (2026-11-18).
# --mode normal already walks TRAFFIC_DISTRIBUTION on a free-running clock;
# isolated mode pinned one rate per window instead. TRAFFIC_VARY=1 starts the
# same free-running walk for an isolated sweep, so the rate changes INSIDE a
# window and the transition lands in the collected rows. The clock does NOT
# pause for restart_full_stack(): traffic keeps flowing exactly as in the 50 h
# training run, and whatever slot is current when the stack comes back is what
# the next window starts on.
TRAFFIC_VARY = os.environ.get("TRAFFIC_VARY", "0") == "1"
_slot_stop   = threading.Event()
# TRAFFIC_HALF=1: each window uses TWO slots of TRAFFIC_DISTRIBUTION, the first
# for the first half of the collected rows and the second for the rest, with the
# change walked by test_traffic.py's staggered 40-flow handover so the offered
# load stays BETWEEN the two rates and never reaches zero. Window N therefore
# runs CURVE[2N % 25] -> CURVE[(2N+1) % 25], so consecutive windows take a
# different pair and an entity lands on a different part of the curve for each
# of its stress types. No traffic is generated during the stack restart.
TRAFFIC_HALF      = os.environ.get("TRAFFIC_HALF", "0") == "1"
TRAFFIC_SPLIT_ROW = int(os.environ.get("TRAFFIC_SPLIT_ROW", 450))
_win_row   = [0]      # rows written in THIS window, across phases
_win_slot_b= [None]   # second slot index for this window; None once applied
# Pin every experiment to one rate instead of advancing through the curve by
# exporting TRAFFIC_FIXED_GB (e.g. 12.0) -- gives all entities an identical
# baseline at the cost of any load variation.
TRAFFIC_FIXED_GB = os.environ.get("TRAFFIC_FIXED_GB")

# ---------------------------------------------------------------------
# NO-RESTART MODE (Exp 1, 2026-10-23)
# ---------------------------------------------------------------------
# Default behaviour tears the whole stack down before every experiment, so each
# window starts from a cold RAN. NO_RESTART=1 instead brings the stack up ONCE
# and then walks every entity/stress back to back, separated only by a cooldown
# in which no data is collected. CU and DU containers are never bounced; if a
# UE drops off RNTI-4601 the UE layer alone is restarted by verify_pci_coverage().
NO_RESTART   = os.environ.get("NO_RESTART", "0") == "1"
# Set when the caller has already brought the stack up and verified it, so
# NO_RESTART mode's one initial restart_full_stack() is skipped.
STACK_ALREADY_UP = os.environ.get("STACK_ALREADY_UP", "0") == "1"
COOLDOWN_SEC = int(os.environ.get("COOLDOWN_SEC", 180))


def set_traffic_slot(index: int, label: str) -> float:
    """Publish this experiment's fixed traffic rate and return Mbps per UE."""
    gb = float(TRAFFIC_FIXED_GB) if TRAFFIC_FIXED_GB else \
        TRAFFIC_DISTRIBUTION[index % len(TRAFFIC_DISTRIBUTION)]
    mbps_per_ue = (gb * 1000) / 900 / NUM_UES
    payload = {
        "epoch": index,
        "gb_window": gb,
        "mbps_per_ue": round(mbps_per_ue, 4),
        "label": label,
        "set_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    tmp = SLOT_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(payload, f)
    os.replace(tmp, SLOT_FILE)
    # Re-publishing the SAME rate moves nothing, so it is not a transition.
    # Stamping unconditionally flagged the first TRANSITION_FLAG_SEC of every
    # experiment even when TRAFFIC_FIXED_GB pinned the rate for the whole run;
    # with NO_RESTART there is no 300s warmup left to absorb that window, so
    # those rows landed inside the collected data.
    if _last_gb[0] is None or gb != _last_gb[0]:
        _last_slot_change[0] = time.time()
        _last_gb[0] = gb
    logging.info(f"[TRAFFIC] slot {index} for {label}: {gb} Gb/window "
                 f"-> {mbps_per_ue:.2f} Mbps/UE, held for the whole experiment")
    return mbps_per_ue


def ensure_iperf_server():
    """Re-establish the iperf server in the core.

    open5gs_5gc lives in docker-compose-cu++.yaml, so restart_full_stack()
    destroys it every experiment. Under TCP a missing server means every UE
    client fails to connect and NO user traffic flows -- which is exactly how
    the first TCP collection ended up with empty CU windows.
    """
    # Server mode must match test_traffic.py exactly. If the two disagree they
    # fight over the server and every handover leaves a traffic gap in the rows.
    # IPERF_MODE=udp expects 'iperf -s -u'; tcp expects 'iperf -s' with no -u.
    if os.environ.get("TRAFFIC_OWNS_CORE_SERVERS") == "1":
        # test_traffic_bidir.py runs and heals its own UDP servers in the core
        # (one per uplink stream, 6000 + 10*ue + k). The mode check below would
        # see them as the wrong mode and kill every one of them, which silently
        # removes all uplink traffic. Stay out of it.
        logging.info("[TRAFFIC] core iperf servers are managed by the traffic generator")
        return True
    want_udp = (IPERF_MODE == "udp")
    try:
        ps = subprocess.check_output("docker exec open5gs_5gc ps -eo args",
                                     shell=True, text=True, stderr=subprocess.DEVNULL)
    except Exception:
        ps = ""
    srv = [l for l in ps.splitlines() if "iperf" in l and " -s" in l]
    good = [l for l in srv if ((" -u" in l) == want_udp)]
    if good:
        logging.info(f"[TRAFFIC] {IPERF_MODE.upper()} iperf server already up in open5gs_5gc")
        return True
    if srv:
        logging.warning(f"[TRAFFIC] wrong-mode iperf server in core (need {IPERF_MODE}) -- removing it")
        subprocess.run("docker exec open5gs_5gc pkill -9 -f 'iperf -s'",
                       shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(1)
    subprocess.run(f"docker exec -d open5gs_5gc iperf -s{IPERF_SRV_FLAG} -B 10.45.1.1",
                   shell=True, stderr=subprocess.DEVNULL)
    time.sleep(2)
    ok = subprocess.run("docker exec open5gs_5gc pgrep -f 'iperf -s'",
                        shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
    logging.info("[TRAFFIC] iperf server started in open5gs_5gc" if ok
                 else "[TRAFFIC] FAILED to start iperf server in open5gs_5gc!")
    return ok


# =====================================================================
# 3. CORE UTILITIES & STACK RESTART
# =====================================================================
def nuclear_cleanup():
    try:
        cmd = "docker ps --format '{{.ID}}'"
        container_ids = subprocess.check_output(cmd, shell=True).decode().splitlines()
        for cid in container_ids:
            subprocess.run(f"docker exec {cid} pkill -9 stress-ng", shell=True, stderr=subprocess.DEVNULL)
            tc_del_all(cid)
    except Exception:
        pass

def signal_handler(sig, frame):
    logging.info("Received termination signal. Cleaning up...")
    nuclear_cleanup()
    experiment_complete.set()
    sys.exit(0)

def auto_install_offline_dependencies():
    logging.info("=== AUTOMATED OFFLINE PACKAGE VERIFICATION ===")
    host_pkg_dir = os.path.join(EXP_DIR, "offline_packages")
    if not os.path.exists(host_pkg_dir):
        logging.error(f"[AUTO-INSTALL] Host package directory not found at {host_pkg_dir}!")
        return False

    # tc is NOT in offline_packages (no iproute2 .deb) -- it only ever arrives by
    # docker cp from the host. Since restart_full_stack() does a down/up that
    # recreates containers from the image, tc is lost on every inter-window
    # restart unless it is re-injected here. Without it NET stress silently
    # fails to apply. Always re-inject; it is cheap and idempotent.
    try:
        real_tc = subprocess.check_output("readlink -f $(which tc)", shell=True, text=True).strip()
        real_pkill = subprocess.check_output("readlink -f $(which pkill)", shell=True, text=True).strip()
    except Exception as e:
        logging.error(f"[AUTO-INSTALL] cannot locate host tc/pkill: {e}")
        real_tc = real_pkill = None

    if real_tc:
        for container in TARGET_CONTAINERS:
            try:
                for dest in ("/usr/sbin/tc", "/usr/bin/tc", "/bin/tc"):
                    subprocess.run(f"docker cp {real_tc} {container}:{dest}",
                                   shell=True, check=False,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                for dest in ("/usr/bin/pkill", "/bin/pkill"):
                    subprocess.run(f"docker cp {real_pkill} {container}:{dest}",
                                   shell=True, check=False,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                subprocess.run(
                    f"docker exec -u 0 {container} chmod +x "
                    f"/usr/sbin/tc /usr/bin/tc /bin/tc /usr/bin/pkill /bin/pkill",
                    shell=True, check=False,
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                ok = subprocess.run(f"docker exec {container} tc -V", shell=True,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
                logging.info(f"  {container:8s} -> tc/pkill injected {'[OK]' if ok else '[FAILED]'}")
            except Exception as e:
                logging.error(f"  {container:8s} -> tc/pkill injection failed: {e}")

    for container in TARGET_CONTAINERS:
        try:
            check_cmd = f"docker exec {container} which stress-ng"
            if subprocess.run(check_cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                continue
            logging.warning(f"  {container:8s} -> stress-ng MISSING. Deploying offline assets...")
            subprocess.run(f"docker exec -u 0 {container} mkdir -p /tmp/pkgs", shell=True, check=True)
            subprocess.run(f"docker cp {host_pkg_dir}/. {container}:/tmp/pkgs/", shell=True, check=True)
            subprocess.run(f"docker exec -u 0 {container} dpkg -iR /tmp/pkgs/", shell=True, capture_output=True, text=True)
            subprocess.run(f"docker exec -u 0 {container} rm -rf /tmp/pkgs", shell=True, check=True)
        except Exception as e:
            logging.error(f"  {container:8s} -> Auto-install failure: {e}")
    logging.info("=== END OFFLINE PACKAGE VERIFICATION ===")

def get_container_full_id(container_name: str) -> Optional[str]:
    try:
        return subprocess.check_output(
            f"docker inspect --format '{{{{.Id}}}}' {container_name}",
            shell=True, stderr=subprocess.DEVNULL
        ).decode().strip()
    except Exception:
        return None

def get_container_name(container_id: str) -> Optional[str]:
    try:
        return subprocess.check_output(
            f"docker inspect --format '{{{{.Name}}}}' {container_id}",
            shell=True, stderr=subprocess.DEVNULL
        ).decode().strip().lstrip('/')
    except Exception:
        return None

# docker compose derives the project name from the directory when -p is absent,
# which is what start_setup.sh does -- so the project is basename(BASE_DIR), e.g.
# "topaz-latest". Hardcoding "topaz" here only matched when the checkout happened
# to be named that: anywhere else `down` targets an empty project and `up` then
# collides with the already-running containers, so restart_full_stack() logs a
# failure and every experiment silently runs on a stack that was never reset.
COMPOSE_PROJECT = os.environ.get("COMPOSE_PROJECT", os.path.basename(BASE_DIR.rstrip("/")))

# restart_full_stack() rebuilds the RAN before every experiment. The compose files
# were hardcoded to the 4-CU stack, so running any other topology would silently
# tear it down and bring the 4-CU one back. Overridable per layer.
COMPOSE_CU = os.environ.get("COMPOSE_CU", "docker-compose-cu++.yaml")
COMPOSE_DU = os.environ.get("COMPOSE_DU", "docker-compose-du.yaml")
COMPOSE_UE = os.environ.get("COMPOSE_UE", "docker-compose-ue++.yaml")

CU_STRESS_IFACE = os.environ.get("CU_STRESS_IFACE", "eth0")

# netem loss = NET_LOSS_BASE + NET_LOSS_SCALE * intensity/100, intensity 85-95.
# Defaults 1.0/4.0 -> 4.4-4.8%. e.g. 0.5/1.0 -> 1.35-1.45%.
NET_LOSS_BASE  = float(os.environ.get("NET_LOSS_BASE", 1.0))
NET_LOSS_SCALE = float(os.environ.get("NET_LOSS_SCALE", 4.0))
# PORT FLAPPING (stress type 4). Alternates 100% loss / no loss on the same
# interface NET stress uses. Probe 2026-11-11: both srscu0 and srsdu9 held
# 12 s of total loss with zero RRC releases, and tx only reaches 0 B/s once
# the down-phase is >=3 s (1 s and 2 s merely dip, because cAdvisor publishes
# one sample every ~1.54 s). 5/5 is inside that band.
FLAP_DOWN_SEC = float(os.environ.get("FLAP_DOWN_SEC", 5.0))
FLAP_UP_SEC   = float(os.environ.get("FLAP_UP_SEC", 5.0))
# Set per window by run_isolated_experiment so the flap injector can drop a
# sidecar next to the CSV. The CSV itself stays at exactly 874 columns -- the
# ground truth for which rows were down lives OUTSIDE it, so the schema that
# matches test_csv_4cu_restart_noslab_11gb is never broken.
_current_csv = [None]
# A CU and a DU react very differently to the same loss: on a 1-CU/10-DU stack
# 4.6% on the CU's F1 egress suppresses ingress into the CU and collapses the
# offered load by a third, while the same rate on a DU stays contained. These
# let the CU be stressed at its own rate; unset, they follow the global pair.
NET_LOSS_BASE_CU  = float(os.environ.get("NET_LOSS_BASE_CU",  NET_LOSS_BASE))
NET_LOSS_SCALE_CU = float(os.environ.get("NET_LOSS_SCALE_CU", NET_LOSS_SCALE))
IPERF_MODE      = os.environ.get("IPERF_MODE", "tcp").lower()   # tcp | udp
IPERF_SRV_FLAG  = " -u" if IPERF_MODE == "udp" else ""


def net_iface_for(container: str) -> str:
    """Interface that carries this container's stressable egress.

    Traffic is downlink-only, so a CU's user plane enters on eth2 (from the core)
    and leaves on eth0 (F1, to the DU). eth0 egress is therefore the whole
    payload -- ~316 kB/s on srscu0 -- and is where NET stress belongs. Because
    netem sits at the root qdisc, above the netdev byte counter, a dropped packet
    never increments eth0_tx while eth2_rx still counts it: the loss shows up as
    a fall in eth0_tx/eth2_rx from its 1.0044 baseline.

    (Under the previous uplink-only traffic this was reversed and stress went on
    eth2; eth0 egress was idle then. Do not move it back without also moving the
    traffic direction.)

    DUs are unchanged: their single eth0 carries both ZMQ and F1.
    """
    name = get_container_name(container) or container
    return CU_STRESS_IFACE if name.startswith("srscu") else "eth0"


# 1cu10du fronthaul topology: netem is egress-only, so stress BOTH interfaces of every
# target (CU eth0=DU side / eth2=core side, DU eth0=F1 / eth2=fronthaul to UE).
NET_STRESS_IFACES = [i for i in os.environ.get("NET_STRESS_IFACES", "eth0,eth2").split(",") if i]

def tc_del_all(cid):
    for _i in NET_STRESS_IFACES:
        subprocess.run(f"docker exec {cid} tc qdisc del dev {_i} root", shell=True, stderr=subprocess.DEVNULL)


def fix_queries_with_ids(queries: List[str]) -> List[str]:
    fixed_queries = []
    name_pattern = re.compile(r'name="([^"]+)"')
    for q in queries:
        match = name_pattern.search(q)
        if match:
            cname = match.group(1)
            cid = get_container_full_id(cname)
            if cid and cname not in ['cadvisor', 'node-exporter', 'prometheus', 'open5gs_5gc']:
                fixed_queries.append(q.replace(f'name="{cname}"', f'id=~".*{cid}.*"'))
            else:
                fixed_queries.append(q)
        else:
            fixed_queries.append(q)
    return fixed_queries

def verify_pci_coverage(retries: int = 6, wait: int = 20) -> bool:
    """Confirm all 10 PCIs report on RNTI-4601 after a stack restart.

    fetch_influx_data() filters on rnti == "4601" and builds its column names
    from it, so a UE that comes up on any other RNTI does not produce different
    columns -- its 30 PCI columns simply write 0.0 for the whole experiment.
    That is silent, and it is what invalidated three earlier collections, so it
    is checked here rather than discovered afterwards. restart_full_stack() runs
    before every isolated experiment, which is 42 chances per run.
    """
    # Which PCIs must report. Defaults to 1-10; a smaller topology sets
    # EXPECTED_PCIS (e.g. "1,2,3,4,5,6,7") so the guard does not spend its
    # whole retry budget waiting for cells that do not exist.
    _env = os.environ.get("EXPECTED_PCIS", "")
    expected = {int(x) for x in _env.split(",") if x.strip()} or set(range(1, 11))
    for attempt in range(1, retries + 1):
        try:
            df = asyncio.run(fetch_influx_data())
            seen = {int(m.group(1)) for c in df.columns
                    for m in [re.match(r"PCI-(\d+)_RNTI-4601_", c)] if m}
        except Exception as e:
            logging.warning(f"[PCI-CHECK] influx query failed ({e}); retry {attempt}/{retries}")
            seen = set()
        missing = sorted(expected - seen)
        if not missing:
            logging.info(f"[PCI-CHECK] all {len(expected)} PCIs reporting on RNTI-4601 "
                         f"(attempt {attempt})")
            return True
        logging.warning(f"[PCI-CHECK] missing PCI {missing}; retry {attempt}/{retries}")
        time.sleep(wait)

    logging.error(f"[PCI-CHECK] PCI {missing} still absent -- bouncing the UE layer")
    subprocess.run(f"docker compose -p {COMPOSE_PROJECT} -f {BASE_DIR}/{COMPOSE_UE} restart",
                   shell=True, check=False)
    time.sleep(45)
    try:
        df = asyncio.run(fetch_influx_data())
        seen = {int(m.group(1)) for c in df.columns
                for m in [re.match(r"PCI-(\d+)_RNTI-4601_", c)] if m}
    except Exception:
        seen = set()
    missing = sorted(expected - seen)
    if missing:
        logging.error("=====================================================================")
        logging.error(f"[PCI-CHECK] CRITICAL: PCI {missing} not on RNTI-4601. Those DUs will "
                      f"log 0.0 for all 30 radio columns in this experiment.")
        logging.error("=====================================================================")
        return False
    logging.info("[PCI-CHECK] recovered after UE-layer bounce")
    return True


def verify_ues_attached(retries: int = 3, wait: int = 20) -> bool:
    """Make sure every UE really holds a PDU session, restarting those that do not.

    On a broker-shared cell this cannot be inferred from PCI coverage: several
    UEs sit behind ONE pci, so the cell still reports data when one of them has
    dropped and verify_pci_coverage() sees nothing wrong. A UE that lost its
    session would then contribute no traffic while its share of the per-DU rate
    still counted, quietly changing the offered load.

    Seen in practice: a third UE on a cell reaching "RRC Connected" and then
    "Received RRC Release" during attach contention.
    """
    if not UE_DU_MAP_FILE:
        return True
    try:
        with open(UE_DU_MAP_FILE) as fh:
            ues = sorted(json.load(fh).keys(), key=lambda u: int(u[5:]))
    except Exception as e:
        logging.warning(f"[UE-CHECK] cannot read {UE_DU_MAP_FILE}: {e}")
        return True

    for attempt in range(1, retries + 1):
        missing = []
        for ue in ues:
            r = subprocess.run(
                f"docker exec {ue} ip -br addr show tun_srsue 2>/dev/null | awk '{{print $3}}'",
                shell=True, capture_output=True, text=True)
            if not r.stdout.strip():
                missing.append(ue)
        if not missing:
            logging.info(f"[UE-CHECK] all {len(ues)} UEs hold a PDU session (attempt {attempt})")
            return True
        logging.warning(f"[UE-CHECK] not attached (attempt {attempt}): {missing}")
        if attempt == retries:
            break
        for ue in missing:
            subprocess.run(f"docker restart {ue}", shell=True, check=False,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(wait)

    logging.error(f"[UE-CHECK] giving up with {missing} unattached")
    return False


def restart_brokers():
    """Kill and relaunch one broker per DU.

    Brokers must be recycled on every stack restart. A broker holds the
    downlink generation state for its cell and keeps live REQ/REP sessions to
    the DU and to each UE; once those containers are recreated that state is
    stale, and a broker left running hands the new UEs samples from the old
    DU's stream. Relaunching after the DU is up but before the UEs start means
    the UEs find their downlink endpoint already bound.

    pgrep -x matches the process NAME only, so this never matches the python
    process running it (pkill -f would).
    """
    if not BROKER_SPEC:
        return True
    try:
        out = subprocess.run(f"pgrep -x {os.path.basename(BROKER_BIN)}",
                             shell=True, capture_output=True, text=True)
        for pid in out.stdout.split():
            subprocess.run(f"kill -9 {pid}", shell=True, check=False)
        time.sleep(1)

        with open(BROKER_SPEC) as fh:
            specs = [ln.strip() for ln in fh if ln.strip()]
        for i, args in enumerate(specs):
            log = os.path.join(EXP_DIR, "data_fs_plane", f"broker_run_du{i}.log")
            subprocess.Popen(f"nohup {BROKER_BIN} {args} --stats-sec 60 >> {log} 2>&1 &",
                             shell=True)
        time.sleep(3)
        alive = subprocess.run(f"pgrep -xc {os.path.basename(BROKER_BIN)}",
                               shell=True, capture_output=True, text=True).stdout.strip()
        logging.info(f"[BROKER] relaunched {alive}/{len(specs)} broker(s)")
        if alive != str(len(specs)):
            logging.error(f"[BROKER] expected {len(specs)} brokers, {alive} running")
            return False
        return True
    except Exception as e:
        logging.error(f"[BROKER] relaunch failed: {e}")
        return False


def restart_full_stack():
    """Tears down all containers and brings them back up cleanly for isolated test runs."""
    logging.info("=====================================================================")
    logging.info("[STACK RESTART] Performing full network topology reset...")
    logging.info("=====================================================================")
    if TRAFFIC_HALF:
        # No traffic at all while the stack is down. The UEs are about to be
        # destroyed, so leaving the generator running only makes it flail at
        # containers that no longer exist -- that is what killed it 10 times in
        # the 42-window run. It is restarted once the UEs are verified.
        subprocess.run("pkill -9 -f 'python3 .*test_traffic(_bidir)?.py'",
                       shell=True, stderr=subprocess.DEVNULL)
        logging.info("[TRAFFIC] generator stopped for the restart")
    try:
        nuclear_cleanup()
        subprocess.run(f"docker compose -p {COMPOSE_PROJECT} -f {BASE_DIR}/{COMPOSE_UE} down", shell=True, check=False)
        subprocess.run("docker exec open5gs_5gc pkill -9 iperf", shell=True, check=False)
        subprocess.run(f"docker compose -p {COMPOSE_PROJECT} -f {BASE_DIR}/{COMPOSE_DU} down", shell=True, check=False)
        subprocess.run(f"docker compose -p {COMPOSE_PROJECT} -f {BASE_DIR}/{COMPOSE_CU} down", shell=True, check=False)
        time.sleep(5)

        logging.info("[STACK RESTART] Booting CU Layer...")
        subprocess.run(f"docker compose -p {COMPOSE_PROJECT} -f {BASE_DIR}/{COMPOSE_CU} up -d", shell=True, check=True)
        time.sleep(5)

        logging.info("[STACK RESTART] Booting DU Layer...")
        subprocess.run(f"docker compose -p {COMPOSE_PROJECT} -f {BASE_DIR}/{COMPOSE_DU} up -d", shell=True, check=True)
        time.sleep(10)

        # Brokers go up RIGHT AFTER the DU, before anything slow.
        #
        # A DU whose transmit buffer nobody drains wedges its radio thread.
        # Starting the brokers after auto_install_offline_dependencies() left
        # that gap at tens of seconds -- it docker-cp's into every container --
        # and the broker then could not pull from the DU at all (bursts=6,
        # err=5), so no UE attached. The bring-up script leaves only ~14 s here
        # and works.
        if not restart_brokers():
            raise RuntimeError("brokers failed to start; refusing to collect")

        auto_install_offline_dependencies()

        logging.info("[STACK RESTART] Booting UE Layer...")
        subprocess.run(f"docker compose -p {COMPOSE_PROJECT} -f {BASE_DIR}/{COMPOSE_UE} up -d", shell=True, check=True)
        time.sleep(15)

        # On a shared cell a dropped UE is invisible to the PCI check, so verify
        # the UEs themselves before anything is measured.
        # A window with no attached UE has no radio and no traffic: it would be
        # written out as ordinary data that happens to be empty. Refuse to
        # continue instead -- 17 such files were produced before this check was
        # made fatal.
        if TRAFFIC_HALF:
            # Start the generator BEFORE the UEs are verified. It carries the
            # per-UE "ping -i 2" keepalive, and without it a UE with no uplink
            # traffic can idle-release between attaching and the PCI check --
            # which took dead-radio windows from 14% to 38% when the generator
            # was only started afterwards. Traffic is still absent for the whole
            # teardown and the CU/DU bring-up.
            _tg = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               "test_traffic_bidir.py")
            _log = os.path.join(DATA_DIR, "traffic_halfsplit.log")
            subprocess.Popen(f"nohup python3 {_tg} >> {_log} 2>&1 &",
                             shell=True, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
            logging.info("[TRAFFIC] generator started (keepalive) before UE verify")
            time.sleep(12)

        if not verify_ues_attached():
            raise RuntimeError("UEs did not attach after restart; refusing to collect")

        # The core was recreated with the CU layer, so its iperf server is gone.
        ensure_iperf_server()

        # Update Docker ID mappings for Prometheus
        global actual_queries
        actual_queries = fix_queries_with_ids(raw_queries)

        # Reset stress state
        with stress_lock:
            for c in cnames:
                global_stress_data[c] = [0, 0]

        # Reset RRC flags
        with rrc_lock:
            for ue in UE_CONTAINERS:
                rrc_release_flags[ue] = False

        verify_pci_coverage()

        logging.info("[STACK RESTART] Stack recovery completed successfully.")
    except Exception as e:
        logging.error(f"[STACK RESTART] Critical failure during stack reset: {e}")
        raise

# =====================================================================
# 3. RRC MONITORING
# =====================================================================
def check_rrc_release_once() -> Dict[str, bool]:
    results = {}
    for ue in UE_CONTAINERS:
        try:
            logs = subprocess.check_output(["docker", "logs", "--tail", "100", ue], text=True, stderr=subprocess.DEVNULL)
            found = "Received RRC Release" in logs
            results[ue] = found
            if found:
                with rrc_lock:
                    if not rrc_release_flags[ue]:
                        rrc_release_flags[ue] = True
                        logging.warning(f"RRC RELEASE detected in {ue}!")
        except Exception:
            results[ue] = False
    return results

# =====================================================================
# 4. TELEMETRY CLIENTS
# =====================================================================
class PrometheusClient:
    def __init__(self, base_url: str):
        self.base_url = base_url
        self.timeout = ClientTimeout(total=TIMEOUT)
        self.session = None

    async def __aenter__(self):
        # NUM_WORKERS (50) capped concurrency at 50 connections, but a tick
        # issues 541 queries -- so every scrape serialised into ~11 waves and
        # the tick floor became 2.5-3.0 s, far above FETCH_INTERVAL, which made
        # that setting a no-op and left the cadence latency-bound. Measured with
        # an unlimited connector the same 541 queries complete in 0.69-1.16 s.
        # PROM_CONN_LIMIT=0 means unlimited; the default keeps old behaviour.
        self.session = aiohttp.ClientSession(timeout=self.timeout,
                                             connector=aiohttp.TCPConnector(limit=PROM_CONN_LIMIT))
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()

    async def fetch_query(self, query: str) -> Optional[float]:
        for attempt in range(RETRY_ATTEMPTS):
            try:
                async with self.session.get(f"{self.base_url}/api/v1/query", params={"query": query}) as response:
                    result = await response.json()
                    if result.get('status') == 'success' and result.get('data', {}).get('result'):
                        return float(result['data']['result'][0]['value'][1])
                    return 0.0
            except Exception:
                if attempt == RETRY_ATTEMPTS - 1:
                    return 0.0
                await asyncio.sleep(0.1)

async def fetch_influx_data() -> pd.DataFrame:
    data = {}
    try:
        async with InfluxDBClientAsync(url="http://localhost:8086", token=influxDB_Token, org=org) as client:
            query_api = client.query_api()
            # RNTI_FILTER="4601" (default) keeps the historical behaviour: one UE
            # per cell, always the first to attach. RNTI_FILTER="any" drops the
            # filter, which is what a multi-CELL DU needs -- RNTIs are handed out
            # per DU, not per cell, so the UE on the DU's second cell comes up as
            # 4602 and a 4601-only filter silently writes 30 zero columns for it.
            # Each cell still has exactly ONE UE, so pci alone identifies it and
            # the column names below are unchanged: the 874-column schema holds.
            rnti_clause = ("" if RNTI_FILTER in ("", "any")
                           else f'|> filter(fn: (r) => r["rnti"] == "{RNTI_FILTER}") ')
            flux_query = (
                f'from(bucket: "srsran") |> range(start: -30s) '
                f'|> filter(fn: (r) => r["_measurement"] == "ue_info") '
                f'{rnti_clause}'
                f'|> last() '
                f'|> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")'
            )
            tables = await query_api.query(flux_query)

            # Collect every (pci, rnti) pair first, then give each one a COLUMN
            # SLOT. A broker-shared cell carries several UEs on ONE pci, so the
            # old "key on pci alone" rule made them collide into a single column
            # set and the last record silently won. Slots are assigned by sorted
            # (pci, rnti), which is stable across restarts because RNTIs are
            # handed out in attach order and the UEs are brought up in slot
            # order.
            #
            # When every pci carries exactly one rnti and the pcis are 1..N --
            # i.e. every earlier collection -- slot == pci, so the 874-column
            # schema and all historical column names are reproduced exactly.
            records = []
            pairs = set()
            for table in tables:
                for record in table.records:
                    pci = record.values.get("pci")
                    rnti = record.values.get("rnti")
                    records.append((pci, rnti, record))
                    pairs.add((pci, rnti))

            def _as_int(x):
                try:
                    return int(x)
                except (TypeError, ValueError):
                    return 0

            ordered = sorted(pairs, key=lambda pr: (_as_int(pr[0]), _as_int(pr[1])))
            per_pci = {}
            for pci, _r in ordered:
                per_pci[pci] = per_pci.get(pci, 0) + 1
            shared = {k: v for k, v in per_pci.items() if v > 1}

            if shared:
                slot_of = {pr: i + 1 for i, pr in enumerate(ordered)}
                if not getattr(fetch_influx_data, "_slot_logged", False):
                    logging.info(f"[INFLUX] shared cells {shared}: "
                                 f"mapping (pci,rnti) -> column slot "
                                 f"{ {f'{a}/{b}': v for (a, b), v in slot_of.items()} }")
                    fetch_influx_data._slot_logged = True
            else:
                # one UE per cell: slot IS the pci, byte-for-byte as before
                slot_of = {pr: _as_int(pr[0]) for pr in ordered}

            for pci, rnti, record in records:
                slot = slot_of.get((pci, rnti), _as_int(pci))
                for field, value in record.values.items():
                    if field in ['_start', '_stop', '_time', '_measurement', 'rnti', 'pci', 'testbed', 'result', 'table']:
                        continue
                    key = f"PCI-{slot}_RNTI-4601_{field}"
                    try:
                        data[key] = float(value) if value is not None and value != 'n/a' else 0.0
                    except (ValueError, TypeError):
                        data[key] = 0.0
    except Exception:
        pass
    return pd.DataFrame([data])

# =====================================================================
# 5. STRESS ENGINE
# =====================================================================
def verify_stress_applied(container_id: str, stress_type: int) -> bool:
    """Confirm the fault actually took effect inside the container before the rows
    are labelled ANOMALY. Ported from scrapper_prometheus_backup_ORIGINAL.py."""
    cname = get_container_name(container_id) or container_id
    active_id = get_container_full_id(cname) or container_id
    try:
        if stress_type == 4:   # PORT FLAP -- verified per-cycle in injectStress
            return True
        if stress_type in (1, 2):  # CPU or MEM
            result = subprocess.run(
                f"docker exec -u 0 {active_id} ps aux",
                shell=True, capture_output=True, text=True
            )
            st_name = "CPU" if stress_type == 1 else "MEM"
            if "stress-ng" in result.stdout:
                logging.info(f"  [VERIFY] {cname} {st_name} stress confirmed (stress-ng active in process tree)")
                return True
            logging.warning(f"  [VERIFY] {cname} {st_name} stress NOT detected!")
            return False

        elif stress_type == 3:  # NET
            _ok_all = True
            for _i in NET_STRESS_IFACES:
                _r = subprocess.run(
                    f"docker exec -u 0 {active_id} /bin/tc qdisc show dev {_i} 2>/dev/null "
                    f"|| docker exec -u 0 {active_id} tc qdisc show dev {_i}",
                    shell=True, capture_output=True, text=True
                )
                if "netem" not in _r.stdout:
                    _ok_all = False
            if _ok_all:
                logging.info(f"  [VERIFY] {cname} NET stress confirmed (netem rule active)")
                return True
            logging.warning(f"  [VERIFY] {cname} NET stress NOT detected!")
            return False
    except Exception as e:
        logging.warning(f"  [VERIFY] {cname} verification failed: {e}")
        return False
    return False


def injectStress(container_id: str, typeOfStress: int, duration: int):
    cname = get_container_name(container_id) or container_id
    intensity = random.randint(85, 95)
    net_applied = False

    try:
        if typeOfStress == 1:  # CPU
            cmd = f"docker exec {container_id} stress-ng --cpu 4 --cpu-load {intensity} --timeout {duration}s"
            proc = subprocess.Popen(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            time.sleep(2)
            if not verify_stress_applied(container_id, typeOfStress):
                logging.error(f"[FAULT-DROP] {cname} CPU stress did not apply; rows NOT labelled.")
                proc.kill()
                return
            with stress_lock:
                global_stress_data[cname] = [typeOfStress, intensity]
            proc.wait()

        elif typeOfStress == 2:  # MEM
            mb = int((intensity / 100.0) * 512)
            cmd = f"docker exec {container_id} stress-ng --vm 1 --vm-bytes {mb}M --timeout {duration}s"
            proc = subprocess.Popen(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            time.sleep(2)
            if not verify_stress_applied(container_id, typeOfStress):
                logging.error(f"[FAULT-DROP] {cname} MEM stress did not apply; rows NOT labelled.")
                proc.kill()
                return
            with stress_lock:
                global_stress_data[cname] = [typeOfStress, intensity]
            proc.wait()

        elif typeOfStress == 3:  # NET
            # Genuine packet loss on eth0 (egress). Faithful label: map intensity
            # 85-95 to 4.4%-4.8% loss, exactly as scrapper_prometheus_backup_ORIGINAL.py.
            # The rate-cap (netem rate) variant used for the CU-NET recollection is
            # gone: the team ruled bandwidth throttling out as a different class of
            # event from "network stress", so loss is the only NET fault here.
            # Base/scale are env-overridable so the loss rate can be lowered without
            # touching the label: intensity still varies 85-95 and is recorded in
            # stepStress. Defaults reproduce the original 4.4-4.8%.
            _is_cu = (cname or "").startswith("srscu")
            _b = NET_LOSS_BASE_CU  if _is_cu else NET_LOSS_BASE
            _s = NET_LOSS_SCALE_CU if _is_cu else NET_LOSS_SCALE
            loss = _b + (_s * intensity / 100.0)
            # loss = -7.0 + (20.0 * intensity / 100.0)   # intensity 85-95 -> 10%-12%
            # loss = 10.0 + (40.0 * intensity / 100.0)   # intensity 85-95 -> 44%-48%

            for _i in NET_STRESS_IFACES:
                subprocess.run(f"docker exec {container_id} tc qdisc replace dev {_i} root netem loss {loss:.2f}%",
                               shell=True, stderr=subprocess.DEVNULL)
            net_applied = True
            time.sleep(1)

            if not verify_stress_applied(container_id, typeOfStress):
                logging.error(f"[FAULT-DROP] {cname} NET stress did not apply; rows NOT labelled.")
                tc_del_all(container_id)
                net_applied = False
                return

            with stress_lock:
                global_stress_data[cname] = [typeOfStress, intensity]
            time.sleep(duration - 1)

        elif typeOfStress == 4:  # PORT FLAP: 100% loss <-> clean, repeating
            iface = ",".join(NET_STRESS_IFACES)
            add = "; ".join(f"docker exec {container_id} tc qdisc replace dev {_i} root netem loss 100%" for _i in NET_STRESS_IFACES)
            rm  = "; ".join(f"docker exec {container_id} tc qdisc del dev {_i} root" for _i in NET_STRESS_IFACES)
            t_end = time.time() + duration
            with stress_lock:
                global_stress_data[cname] = [typeOfStress, intensity]
            flaps = 0
            flap_log = []
            _stamp = lambda: datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            logging.info(f"[PORTFLAP] {cname} {iface}: {FLAP_DOWN_SEC:.0f}s down / "
                         f"{FLAP_UP_SEC:.0f}s up for {duration}s")
            while time.time() < t_end:
                subprocess.run(add, shell=True, stderr=subprocess.DEVNULL)
                net_applied = True
                _t_down = _stamp()
                if flaps == 0 and not verify_stress_applied(container_id, 3):
                    logging.error(f"[FAULT-DROP] {cname} port flap did not apply; rows NOT labelled.")
                    subprocess.run(rm, shell=True, stderr=subprocess.DEVNULL)
                    net_applied = False
                    return
                time.sleep(max(0.0, min(FLAP_DOWN_SEC, t_end - time.time())))
                subprocess.run(rm, shell=True, stderr=subprocess.DEVNULL)
                net_applied = False
                flap_log.append({"n": flaps + 1, "down": _t_down, "up": _stamp()})
                flaps += 1
                if time.time() >= t_end:
                    break
                time.sleep(max(0.0, min(FLAP_UP_SEC, t_end - time.time())))
            logging.info(f"[PORTFLAP] {cname} completed {flaps} flaps")
            if _current_csv[0]:
                side = _current_csv[0].replace(".csv", ".flaps.json")
                try:
                    with open(side, "w") as fh:
                        json.dump({"entity": cname, "iface": iface,
                                   "down_sec": FLAP_DOWN_SEC, "up_sec": FLAP_UP_SEC,
                                   "flaps": flap_log}, fh, indent=1)
                    logging.info(f"[PORTFLAP] wrote {os.path.basename(side)} "
                                 f"({len(flap_log)} intervals)")
                except Exception as e:
                    logging.error(f"[PORTFLAP] could not write flap sidecar: {e}")

    except Exception as e:
        logging.error(f"Stress injection failed on {cname}: {e}")
    finally:
        if typeOfStress in (3, 4) and net_applied:
            tc_del_all(container_id)
        with stress_lock:
            global_stress_data[cname] = [0, 0]

# =====================================================================
# 6. DATA COLLECTION ENGINE
# =====================================================================
_tick_count = [0]
_tick_cost = [0.0]

async def collect_data_for_duration(duration_sec: int, output_file: str, phase_label: str):
    """Logs metrics to output_file until the phase's row target (or time) is met."""
    start_time = time.time()
    _tick_count[0] = 0          # per-phase, so the cadence line stays truthful
    _tick_cost[0] = 0.0
    target_rows = 0
    if ROW_BOUND_PHASES:
        target_rows = (PHASE_ROW_TARGETS.get(phase_label, 0)
                       or int(round(duration_sec / FETCH_INTERVAL)))
    max_wall = duration_sec * PHASE_MAX_STRETCH if target_rows else duration_sec
    if target_rows:
        logging.info(f"[PHASE] {phase_label}: target {target_rows} rows "
                     f"({duration_sec}s @ {FETCH_INTERVAL:.2f}s/row), "
                     f"hard cap {max_wall:.0f}s")

    def _phase_done():
        if experiment_complete.is_set():
            return True
        if (time.time() - start_time) >= max_wall:
            return True
        if target_rows:
            return _tick_count[0] >= target_rows
        return False

    async with PrometheusClient(PROMETHEUS_URL) as client:
        while not _phase_done():
            loop_start = time.time()
            ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

            # Parallel Fetch. The RRC check rides along in a thread so its
            # ~0.6 s of docker-logs overlaps the ~0.6 s of Prometheus I/O.
            prom_task = asyncio.gather(*[client.fetch_query(aq) for aq in actual_queries])
            influx_task = fetch_influx_data()
            _tick_count[0] += 1
            if TRAFFIC_HALF and phase_label in ("NORMAL", "ANOMALY"):
                _win_row[0] += 1
                if _win_slot_b[0] is not None and _win_row[0] >= TRAFFIC_SPLIT_ROW:
                    b = _win_slot_b[0]
                    _win_slot_b[0] = None
                    set_traffic_slot(b, f"half2_slot{b}")
                    logging.info(f"[TRAFFIC] row {_win_row[0]}: switching to "
                                 f"{TRAFFIC_DISTRIBUTION[b]} Gb (60s staggered walk)")
            if RRC_CHECK_EVERY > 0 and (_tick_count[0] % RRC_CHECK_EVERY) == 1:
                rrc_task = asyncio.to_thread(check_rrc_release_once)
            else:
                rrc_task = asyncio.sleep(0)
            prom_results, current_influx_df, _ = await asyncio.gather(
                prom_task, influx_task, rrc_task)

            # Map Row
            row = {"Timestamp": ts}
            row.update(dict(zip(raw_queries, prom_results)))

            influx_vals = current_influx_df.iloc[0].to_dict() if not current_influx_df.empty else {}
            for h in influx_headers:
                row[h] = influx_vals.get(h, 0.0)

            with stress_lock:
                sc = global_stress_data.copy()
            for c in cnames:
                row[f"{c}_stressType"], row[f"{c}_stepStress"] = sc.get(c, [0, 0])

            any_stress = any(v[0] != 0 for v in sc.values())

            # Check RRC status (sampled above, in a thread; flags are sticky)
            with rrc_lock:
                any_rrc = any(rrc_release_flags.values())

            row["phase"] = phase_label
            row["is_cooldown"] = 1 if phase_label == "RECOVERY" else 0
            row["rrc_release_detected"] = 1 if any_rrc else 0
            row["any_stress_active"] = 1 if any_stress else 0
            row["traffic_transition"] = (
                1 if (time.time() - _last_slot_change[0]) < TRANSITION_FLAG_SEC else 0)

            filtered_row = {k: row[k] for k in headers if k in row}
            with open(output_file, "a", newline="") as f:
                csv.DictWriter(f, fieldnames=headers, extrasaction='ignore').writerow(filtered_row)

            elapsed = time.time() - loop_start
            _tick_cost[0] += elapsed
            if TICK_LOG_EVERY > 0 and (_tick_count[0] % TICK_LOG_EVERY) == 0:
                rows_so_far = _tick_count[0]
                wall = time.time() - start_time
                logging.info(
                    f"[CADENCE] {phase_label} row {rows_so_far} | "
                    f"tick work {_tick_cost[0]/TICK_LOG_EVERY:.2f}s avg | "
                    f"actual {wall/rows_so_far:.2f}s/row | target {FETCH_INTERVAL:.2f}s | "
                    f"projected rows this phase {duration_sec/(wall/rows_so_far):.0f}")
                _tick_cost[0] = 0.0
            await asyncio.sleep(max(0, FETCH_INTERVAL - elapsed))

        wall = time.time() - start_time
        short = target_rows and _tick_count[0] < target_rows
        logging.log(logging.WARNING if short else logging.INFO,
                    f"[PHASE-END] {phase_label}: {_tick_count[0]} rows"
                    + (f"/{target_rows} target" if target_rows else "")
                    + f" in {wall:.0f}s ({wall/max(1,_tick_count[0]):.2f}s/row)"
                    + (" -- SHORT, hit the time cap" if short else ""))

# Run-start memory level per container, filled on the first purge. A metric
# that never returns to it is residue no process check can see.
_mem_baseline = {}
MEM_RESIDUE_MB = float(os.environ.get("MEM_RESIDUE_MB", 0.5))


def _container_mem_mb(cid: str):
    """Working-set MB for one container, straight from its cgroup."""
    try:
        out = subprocess.check_output(
            f"docker stats --no-stream --format '{{{{.MemUsage}}}}' {cid}",
            shell=True, text=True, stderr=subprocess.DEVNULL).strip()
        val, unit = re.match(r"([\d.]+)\s*([A-Za-z]+)", out).groups()
        f = {"B": 1 / 1e6, "KIB": 1 / 1024, "MIB": 1.048576, "GIB": 1073.741824,
             "KB": 1e-3, "MB": 1.0, "GB": 1e3}.get(unit.upper())
        return float(val) * f if f else None
    except Exception:
        return None


def purge_residual_stress():
    """Belt-and-braces cleanup between back-to-back experiments.

    injectStress() already removes its own netem rule in a finally block and
    stress-ng self-terminates on --timeout, so this should find nothing. In
    NO_RESTART mode there is no teardown to paper over a leak, so a leftover
    qdisc or stress-ng process would silently contaminate the NEXT entity's
    NORMAL baseline. Cheap to run, and it logs whatever it had to clear.
    """
    cleared = []
    residue = []
    for cname in TARGET_CONTAINERS:
        cid = get_container_full_id(cname)
        if not cid:
            continue
        out = "".join(subprocess.run(f"docker exec {cid} tc qdisc show dev {_i}",
                             shell=True, capture_output=True, text=True).stdout for _i in NET_STRESS_IFACES)
        if "netem" in out:
            tc_del_all(cid)
            cleared.append(f"{cname}:netem")
        ps = subprocess.run(f"docker exec {cid} ps -eo args",
                            shell=True, capture_output=True, text=True).stdout
        if "stress-ng" in ps:
            subprocess.run(f"docker exec {cid} pkill -f stress-ng",
                           shell=True, stderr=subprocess.DEVNULL)
            cleared.append(f"{cname}:stress-ng")
        # Metric-level residue. The checks above only catch a leftover PROCESS
        # or QDISC; they cannot see a metric that never came back. stress-ng can
        # exit cleanly and still leave the RAN holding memory it grew while it
        # was starved. Compare against the level recorded at run start.
        mb = _container_mem_mb(cid)
        if mb is not None:
            base = _mem_baseline.setdefault(cname, mb)
            if abs(mb - base) > MEM_RESIDUE_MB:
                residue.append(f"{cname}:{mb - base:+.2f}MB")

    if cleared:
        logging.warning(f"[PURGE] residual stress cleared: {cleared}")
    else:
        logging.info("[PURGE] no residual stress found")
    if residue:
        logging.warning(f"[RESIDUE] memory has not returned to the run baseline: {residue}")


def _slab_kb(cname: str):
    """slab_reclaimable (bytes) for a container's cgroup, or None."""
    try:
        cid = subprocess.check_output(f"docker inspect -f '{{{{.Id}}}}' {cname}",
                                      shell=True, text=True).strip()
        stat = f"/sys/fs/cgroup/system.slice/docker-{cid}.scope/memory.stat"
        with open(stat) as f:
            for line in f:
                if line.startswith("slab_reclaimable "):
                    return int(line.split()[1])
    except Exception:
        return None
    return None


def drop_kernel_caches():
    """Clear the dentry/inode slab that `docker exec` leaves in every container.

    No-op when SLAB_DROP_ENABLED=0 (restart mode: teardown already wipes it).

    Root cause (PROJECT_STATE.md 6f): stress is injected with
    `docker exec <c> stress-ng ...`, which runs inside the target's cgroup.
    Loading the binary and its 15 shared libraries fills the kernel dentry and
    inode caches, charged to that cgroup as slab_reclaimable and never freed
    (no memory pressure -- ~430 MB headroom). The collected feature is
    `container_memory_usage_bytes - container_memory_cache`, which subtracts
    page cache but NOT slab, so the residue rides along as if it were srsRAN
    memory: +1.27 MB on the CU, permanent, saturating after the first stress.

    Measured on cu7 01 Nov 2026: srscu0 slab 298,328 -> 1,746,648 after one CPU
    stress -> 301,696 after this call. `anon` identical to the byte throughout
    (2,239,074,304), i.e. srsRAN is untouched by both the stress and the drop.

    drop_caches=2 releases only clean dentries/inodes. It is host-wide, which is
    what we want: purge_residual_stress() execs into EVERY container, so every
    container carries the residue. Takes 0.1-0.5 s.

    Must run at the SAME point in every window (here: last thing in the cooldown,
    after verify_pci_coverage, before the next NORMAL phase) so every NORMAL
    starts from the same floor. Running it once only is useless -- the next
    docker exec rebuilds the residue.

    ONE PASS IS NOT ENOUGH. drop_caches=2 frees only CLEAN, UNREFERENCED
    dentries. Called seconds after bring-up, while the RAN and the traffic
    generator are still touching those files, it can free nothing at all:
    measured on 1cu10du 01 Nov 2026, "srscu0 4.792->4.792MB" -- zero reclaimed,
    leaving window 1 4.4 MB above the floor that windows 2 and 3 reached.
    So retry with a wait between passes until the floor is actually reached,
    and stop on the LEVEL, never on "this pass freed little" -- a pass that
    frees nothing while slab is still high means the references are still
    held, which is exactly when another pass is needed.
    """
    if not SLAB_DROP_ENABLED:
        logging.info("[SLAB-DROP] disabled (SLAB_DROP_ENABLED=0) -- "
                     "restart mode destroys the cgroup, so no slab carries over")
        return
    floor_b = SLAB_FLOOR_MB * 1e6
    before = {c: _slab_kb(c) for c in TARGET_CONTAINERS}
    t0 = time.time()
    passes = 0
    for p in range(1, SLAB_DROP_PASSES + 1):
        rc = subprocess.run("sync && echo 2 | sudo -n tee /proc/sys/vm/drop_caches",
                            shell=True, capture_output=True, text=True)
        if rc.returncode != 0:
            logging.warning(f"[SLAB-DROP] FAILED (rc={rc.returncode}): {rc.stderr.strip()[:200]}")
            logging.warning("[SLAB-DROP] residue will persist -- check passwordless sudo")
            return
        passes = p
        now = {c: _slab_kb(c) for c in TARGET_CONTAINERS}
        vals = [v for v in now.values() if v is not None]
        worst = max(vals) if vals else 0
        logging.info(f"[SLAB-DROP]   pass {p}/{SLAB_DROP_PASSES}: worst slab "
                     f"{worst/1e6:.3f}MB (floor {SLAB_FLOOR_MB:.2f}MB)")
        if worst < floor_b:
            break
        if p < SLAB_DROP_PASSES:
            time.sleep(SLAB_DROP_WAIT)
    el = time.time() - t0
    after = {c: _slab_kb(c) for c in TARGET_CONTAINERS}
    vals = [v for v in after.values() if v is not None]
    worst = max(vals) if vals else 0
    parts = []
    for c in TARGET_CONTAINERS:
        b, a = before.get(c), after.get(c)
        if b is not None and a is not None:
            parts.append(f"{c} {b/1e6:.3f}->{a/1e6:.3f}MB")
    status = "AT-FLOOR" if worst < floor_b else "ABOVE-FLOOR"
    logging.info(f"[SLAB-DROP] {status} after {passes} pass(es) in {el:.2f}s | "
                 + "  ".join(parts))
    if worst >= floor_b:
        logging.warning(f"[SLAB-DROP] worst slab {worst/1e6:.3f}MB still above "
                        f"floor {SLAB_FLOOR_MB:.2f}MB after {passes} passes -- "
                        f"this window's NORMAL will sit high")


def cooldown_between_experiments():
    """Kill-stress -> settle -> health-check, with NO data collected.

    Replaces restart_full_stack() in NO_RESTART mode. verify_pci_coverage()
    restarts the UE layer only, and never the CU or DU containers, which is
    exactly the one restart the experiment permits.
    """
    purge_residual_stress()
    logging.info(f"[COOLDOWN] {COOLDOWN_SEC}s settle, NO data collection")
    time.sleep(COOLDOWN_SEC)
    ensure_iperf_server()
    verify_pci_coverage()
    # LAST thing before the next NORMAL phase: nothing may `docker exec` after
    # this, or the residue is back before collection starts.
    drop_kernel_caches()
    logging.info("[COOLDOWN] complete -- next experiment starting")


def run_isolated_experiment(victim_name: str, stress_type: int, rep: int, slot_index: int = 0,
                            skip_warmup: bool = False):
    """Executes the 15-minute isolated experiment sequence:
      - 5 min setup/warmup (NO DATA SAVED)
      - 10 min NORMAL collection (Saved to CSV)
      - 5 min STRESS collection (Saved to CSV)
    """
    stress_names = {1: "CPU", 2: "MEM", 3: "NET", 4: "FLAP"}
    s_name = stress_names[stress_type]

    # Per-experiment CSV Output File
    csv_filename = os.path.join(OUT_DIR, f"test_{victim_name}_{s_name}_rep{rep}.csv")
    _current_csv[0] = csv_filename

    logging.info(f"=== EXPERIMENT START: Entity={victim_name} | Fault={s_name} | Rep={rep} ===")
    logging.info(f"Target Output: {csv_filename}")

    # Fix this experiment's traffic rate BEFORE the warmup, so the offered load
    # is already settled and unchanging by the time collection starts.
    ensure_iperf_server()
    if TRAFFIC_HALF:
        # Four fixed pairs, taken from the first 8 slots of TRAFFIC_DISTRIBUTION:
        #   p0 11.0->8.1   p1 5.6->3.6   p2 2.7->1.9   p3 3.0->5.0
        # Largest jump 4.0 Gb; nothing like a 1->11 Gb swing.
        #
        # pair = (entity index + stress index) % 4 -- a Latin rotation. Tying the
        # pair to the stress type alone would put EVERY NET window at 2.7 Gb and
        # every CPU window at 11.0, so a classifier could read the fault off the
        # traffic level without learning the fault. Rotating by entity means each
        # entity sees all four pairs AND each stress type sees all four.
        # Pair depends on the STRESS TYPE ALONE, so every entity -- CU or DU --
        # runs a given stress at the same two rates:
        #   CPU 11.0->8.1   MEM 5.6->3.6   NET 2.7->1.9   FLAP 3.0->5.0
        # Known consequence, accepted deliberately: traffic level then predicts
        # fault type across the whole dataset, so a classifier can separate the
        # four stresses from the rate alone. Rotating the pair by entity would
        # break that coupling; it was tried and set aside by choice.
        _si = (stress_type - 1) % 4
        _p  = int(os.environ.get("PAIR_OVERRIDE", _si))
        a, b = 2 * _p, 2 * _p + 1
        _win_row[0] = 0
        _win_slot_b[0] = b
        set_traffic_slot(a, f"{victim_name}_{s_name}_rep{rep}_half1")
        logging.info(f"[TRAFFIC] half-split: {TRAFFIC_DISTRIBUTION[a]} Gb -> "
                     f"{TRAFFIC_DISTRIBUTION[b]} Gb at row {TRAFFIC_SPLIT_ROW} "
                     f"(slots {a},{b})")
    elif not TRAFFIC_VARY:
        set_traffic_slot(slot_index, f"{victim_name}_{s_name}_rep{rep}")
    else:
        logging.info(f"[TRAFFIC] varying mode: slot clock owns the rate "
                     f"(currently {_last_gb[0]} Gb/window)")

    # Write CSV Header
    with open(csv_filename, "w", newline="") as f:
        csv.DictWriter(f, fieldnames=headers).writeheader()

    # 1. Setup / Warmup Phase (5 Minutes - NO DATA LOGGING)
    if skip_warmup:
        # NO_RESTART mode: the cooldown that just ran IS the settle period, and
        # the RAN was never torn down, so there is nothing to warm up.
        logging.info(f"[Phase 1/3] SKIPPED (no restart; cooldown served as settle)")
        logging.info(f"           schedule: normal {NORMAL_DURATION}s | stress {STRESS_DURATION}s")
    else:
        logging.info(f"[Phase 1/3] Waiting {WARMUP_DURATION}s for setup to stabilize (NO data collection)...")
        logging.info(f"           schedule: warmup {WARMUP_DURATION}s | normal {NORMAL_DURATION}s | stress {STRESS_DURATION}s")
        time.sleep(WARMUP_DURATION)

    # Level the slab for THIS window, whatever path got us here (bring-up,
    # cooldown, or a skipped warmup). Every NORMAL then opens at the same floor.
    drop_kernel_caches()
    if SLAB_DROP_ENABLED:
        # The drop evicts dentries host-wide; give the box a moment to re-read
        # what it needs so NORMAL does not open on the transient.
        time.sleep(SLAB_SETTLE_SEC)

    # 2. Normal Data Collection (10 Minutes)
    logging.info(f"[Phase 2/3] Collecting {NORMAL_DURATION}s of NORMAL baseline data...")
    asyncio.run(collect_data_for_duration(NORMAL_DURATION, csv_filename, phase_label="NORMAL"))

    # 3. Stress Data Collection (5 Minutes)
    victim_id = get_container_full_id(victim_name)
    if not victim_id:
        logging.error(f"Target container {victim_name} not found! Skipping stress injection.")
        return

    logging.info(f"[Phase 3/3] Injecting {s_name} stress on {victim_name} for {STRESS_DURATION}s...")

    # Run stress in background while main thread logs metrics
    stress_thread = threading.Thread(target=injectStress, args=(victim_id, stress_type, STRESS_DURATION))
    stress_thread.start()

    asyncio.run(collect_data_for_duration(STRESS_DURATION, csv_filename, phase_label="ANOMALY"))
    stress_thread.join()

    # 4. Recovery Data Collection -- the stress has ended and been cleaned up;
    #    record how each metric returns to baseline. Without this the recovery
    #    happens inside the cooldown, where nothing is collected, so residue can
    #    only be inferred from the NEXT window's opening. Rows are tagged
    #    is_cooldown=1 so a consumer drops them with one filter.
    if RECOVERY_DURATION > 0:
        logging.info(f"[Phase 4/4] Collecting {RECOVERY_DURATION}s of RECOVERY data (stress ended)...")
        asyncio.run(collect_data_for_duration(RECOVERY_DURATION, csv_filename, phase_label="RECOVERY"))

    logging.info(f"=== EXPERIMENT COMPLETE: Saved to {csv_filename} ===\n")

# =====================================================================
# 7. MAIN ORCHESTRATOR
# =====================================================================
async def setup_schema():
    global raw_queries, actual_queries, influx_headers, stress_headers, headers, cnames

    with open(INPUT_FILE, "r") as f:
        raw_queries = [line.strip() for line in f.readlines() if line.strip()]
    actual_queries = fix_queries_with_ids(raw_queries)

    init_df = await fetch_influx_data()
    influx_headers = sorted(list(init_df.columns))

    cnames = sorted(subprocess.check_output(
        "docker ps --filter 'name=^srscu' --filter 'name=^srsdu' --format '{{.Names}}'",
        shell=True
    ).decode().splitlines())

    stress_headers = []
    for c in cnames:
        stress_headers.extend([f"{c}_stressType", f"{c}_stepStress"])
        global_stress_data[c] = [0, 0]

    headers = ["Timestamp"] + raw_queries + influx_headers + stress_headers + extra_headers

    # Pin the header to an existing file so every collection shares one column set.
    # fetch_influx_data() only reports the InfluxDB fields that happen to exist at
    # startup, so an unpinned run can silently produce a different width (the CU
    # windows came out at 795 columns and the DU windows at 865 in the same run).
    # With a pin, missing InfluxDB fields are written as 0.0 and the column stays.
    if args.schema_from:
        with open(args.schema_from) as f:
            pinned = next(csv.reader(f))
        missing_q = [q for q in raw_queries if q not in pinned]
        missing_s = [h for h in stress_headers if h not in pinned]
        if missing_q or missing_s:
            raise RuntimeError(
                f"--schema-from file is incompatible: {len(missing_q)} queries and "
                f"{len(missing_s)} stress columns are absent from it")
        influx_headers = sorted(c for c in pinned if c.startswith("PCI-"))
        headers = pinned
        logging.info(f"[SCHEMA] pinned to {args.schema_from}: {len(headers)} columns, "
                     f"{len(influx_headers)} InfluxDB fields (absent ones written as 0.0)")

def normal_collection_loop():
    """One continuous fault-free stream for training data.

    Deliberately different from isolated mode: the stack is NOT restarted and the
    traffic rate is set once and never changed. Both matter for data quality --
    a restart breaks the stream, and a rate change makes the traffic generator
    kill and re-arm every UE, which is exactly what produced the brief all-UE
    traffic gaps (and the zero net_tx rows) in the previous training set.
    """
    hours = args.normal_hours
    if hours <= 0:
        logging.error("--mode normal requires --normal-hours > 0")
        return
    duration = int(hours * 3600)
    out = os.path.join(DATA_DIR, args.normal_out)

    logging.info("=====================================================================")
    logging.info(f"NORMAL COLLECTION: {hours}h ({duration}s) continuous, no faults injected")
    logging.info(f"Output: {out}")
    logging.info("=====================================================================")

    ensure_iperf_server()

    # Sweep the same 25-slot, 900s-per-slot curve the previous training set used,
    # so the training data spans the full load range rather than a single point.
    # test_traffic.py now hands over gap-free at each boundary (new clients start
    # alongside the old, then the old are cut), which is what stops each boundary
    # from producing the brief all-UE traffic hole the old set had.
    slot_stop = threading.Event()

    def slot_scheduler():
        i = 0
        while not slot_stop.is_set():
            gb = TRAFFIC_DISTRIBUTION[i % len(TRAFFIC_DISTRIBUTION)]
            set_traffic_slot(i, f"normal_slot{i % len(TRAFFIC_DISTRIBUTION)}_{gb}Gb")
            i += 1
            slot_stop.wait(SLOT_SECONDS)

    # Settle FIRST, then start the slot clock. If the scheduler started before
    # this wait, slot 0 would lose its first 120 s to the discard window and the
    # run would end 120 s into the next cycle -- so the last cycle would be one
    # slot short of complete. Starting the clock and the collection together
    # makes an N-hour run cover exactly N/6.25 whole cycles.
    logging.info("Waiting 120s for the traffic to settle before starting the slot clock...")
    time.sleep(120)

    threading.Thread(target=slot_scheduler, daemon=True).start()
    cycle_h = SLOT_SECONDS * len(TRAFFIC_DISTRIBUTION) / 3600.0
    logging.info(f"[TRAFFIC] sweeping {len(TRAFFIC_DISTRIBUTION)} slots x {SLOT_SECONDS}s "
                 f"= {cycle_h:.2f}h per cycle, {hours / cycle_h:.2f} cycles over the run")
    time.sleep(2)

    with open(out, "w", newline="") as f:
        csv.DictWriter(f, fieldnames=headers).writeheader()

    started = time.time()
    asyncio.run(collect_data_for_duration(duration, out, phase_label="NORMAL"))
    slot_stop.set()
    logging.info(f"NORMAL COLLECTION COMPLETE after {(time.time()-started)/3600:.2f}h -> {out}")
    experiment_complete.set()


def main_execution_loop():
    stress_names = {1: "CPU", 2: "MEM", 3: "NET", 4: "FLAP"}
    # CPU first, then MEM, then NET -- the loop below is stress-major, so all 14
    # windows of one fault type complete before the next type begins.
    # STRESS_TYPES="3" collects NET only; "1,2,3" collects CPU, MEM and NET.
    STRESS_TYPES_THIS_RUN = [int(x) for x in os.environ["STRESS_TYPES"].split(",") if x.strip()] \
        if os.environ.get("STRESS_TYPES") else [1, 2, 3]
    total_experiments = len(TARGET_CONTAINERS) * len(STRESS_TYPES_THIS_RUN) * FAULT_REPS
    exp_count = 0

    # Stress-major: every entity for one fault type, then move to the next fault.
    # Entity-major would interleave the three, so an interrupted run would leave
    # all three types half-collected instead of the earlier ones complete.
    for rep in range(1, FAULT_REPS + 1):
        for s_type in STRESS_TYPES_THIS_RUN:
            for victim_name in TARGET_CONTAINERS:
                exp_count += 1
                if victim_name == TARGET_CONTAINERS[0]:
                    logging.info("=====================================================================")
                    logging.info(f"PHASE: {stress_names[s_type]} -- {len(TARGET_CONTAINERS)} entities")
                    logging.info("=====================================================================")
                logging.info(f"Progress: [{exp_count}/{total_experiments}] Target={victim_name} Stress={stress_names[s_type]}")

                # Step 1: prepare the stack for this window.
                if NO_RESTART:
                    if exp_count == 1 and not STACK_ALREADY_UP:
                        logging.info("[NO-RESTART] bringing the stack up ONCE for the whole run")
                        restart_full_stack()
                        drop_kernel_caches()
                    elif exp_count == 1:
                        # The caller already built and verified the stack, so
                        # tearing it down here would throw that away. The
                        # broker-multiplexed topologies depend on this: their
                        # bring-up is done by start_setup_broker.sh, which
                        # checks F1, one cell per DU, every UE's RNTI and a ping
                        # to each UE before any measurement starts.
                        logging.info("[NO-RESTART] stack already up and verified by caller; not restarting")
                        verify_pci_coverage()
                        # Window 1 has no preceding cooldown, so its NORMAL would
                        # start from the bring-up slab level while windows 2..N
                        # start from the post-drop floor. Level them here.
                        drop_kernel_caches()
                    else:
                        cooldown_between_experiments()
                else:
                    restart_full_stack()

                # Step 2: warmup (discarded) -> NORMAL -> STRESS, all three configurable
                run_isolated_experiment(victim_name, s_type, rep, slot_index=exp_count - 1,
                                        skip_warmup=(NO_RESTART and exp_count > 1))

    logging.info("=====================================================================")
    logging.info("ALL ISOLATED EXPERIMENTS COMPLETED SUCCESSFULLY.")
    logging.info("=====================================================================")
    experiment_complete.set()

if __name__ == "__main__":
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    auto_install_offline_dependencies()
    asyncio.run(setup_schema())

    # Free-running traffic clock for isolated mode. Sequential walk of
    # TRAFFIC_DISTRIBUTION at SLOT_SECONDS per slot -- identical to --mode
    # normal and to the 50 h training run. It is NOT stopped or paused for the
    # per-window stack restart.
    if TRAFFIC_VARY and args.mode == "isolated":
        def _isolated_slot_scheduler():
            i = 0
            while not _slot_stop.is_set():
                gb = TRAFFIC_DISTRIBUTION[i % len(TRAFFIC_DISTRIBUTION)]
                set_traffic_slot(i, f"vary_slot{i % len(TRAFFIC_DISTRIBUTION)}_{gb}Gb")
                i += 1
                _slot_stop.wait(SLOT_SECONDS)
        threading.Thread(target=_isolated_slot_scheduler, daemon=True).start()
        logging.info(f"[TRAFFIC] VARYING: {len(TRAFFIC_DISTRIBUTION)} slots x "
                     f"{SLOT_SECONDS}s, free-running across stack restarts")

    if args.mode == "normal":
        normal_collection_loop()
    else:
        main_execution_loop()



