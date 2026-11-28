#!/usr/bin/env python3
"""ZMQ broker: multiplex N srsue onto ONE srsRAN DU cell.

Why this exists
---------------
srsRAN's ZMQ radio is strictly point-to-point. radio_zmq_tx_channel.cpp:27
accepts only ZMQ_REP and radio_zmq_rx_channel.cpp:28 only ZMQ_REQ, so one cell
serves exactly one UE. Giving a DU several cells (one UE each) is NOT the same
experiment: each extra cell instantiates a whole PHY chain (~+296 MB, ~+10% of a
core measured), which swamps the real per-UE cost we want to isolate.

This broker sits between one DU cell and N UEs so they genuinely share a cell:
the scheduler sees N RNTIs competing for the same PRBs.

Wire protocol (from the srsRAN sources)
---------------------------------------
Sample format is cf_t = complex<float> = 8 bytes. Every exchange is a 1-byte
request answered by a variable-length blob of samples.

  DU TX : ZMQ_REP, binds   -- recv 1-byte req, send samples   (downlink source)
  DU RX : ZMQ_REQ, connects-- send 1-byte req, recv samples   (uplink sink)
  UE RX : ZMQ_REQ, connects to the DL source
  UE TX : ZMQ_REP, binds   -- the UL source

So the broker must mirror each role:

  DL:  REQ -> DU TX   ...  then REP (one per UE) <- each UE RX
       one stream in, duplicated out to every UE

  UL:  REQ -> each UE TX  ...  then REP <- DU RX
       N streams in, SUMMED to one stream out

Downlink is a broadcast: every UE on a cell receives the same waveform, which is
exactly what duplication gives. Uplink is a sum because the UEs' transmissions
superpose in the air; adding the complex baseband is the correct model of that.

Threading / flow control
------------------------
Each direction is request-driven, so the sockets themselves carry backpressure.
Queues are bounded: if a UE stops consuming, its DL queue fills and the DL pump
blocks, which throttles the DU exactly as a single slow UE would. Unbounded
queues would instead eat RAM and silently desynchronise the streams.

Uplink alignment: both UEs are clocked by the same DL stream, so they produce UL
at the same rate. Residual jitter is absorbed by summing only min(len) samples
and keeping the remainder for the next request.
"""

import argparse
import struct
import sys
import threading
import time
from collections import deque

import numpy as np
import zmq

SAMPLE_DTYPE = np.complex64          # cf_t
SAMPLE_BYTES = 8
REQ_BYTE = b"\x00"


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.dl_pulls = 0
        self.dl_samples = 0
        self.ul_pulls = [0, 0, 0, 0, 0, 0, 0, 0]
        self.ul_serves = 0
        self.ul_samples = 0
        self.dl_serves = [0, 0, 0, 0, 0, 0, 0, 0]
        self.errors = 0

    def snap(self):
        with self.lock:
            return dict(dl_pulls=self.dl_pulls, dl_samples=self.dl_samples,
                        dl_serves=list(self.dl_serves), ul_pulls=list(self.ul_pulls),
                        ul_serves=self.ul_serves, ul_samples=self.ul_samples,
                        errors=self.errors)


class SampleQueue:
    """Bounded FIFO of raw sample bytes with a blocking put."""

    def __init__(self, max_bytes):
        self.buf = deque()
        self.nbytes = 0
        self.max_bytes = max_bytes
        self.cv = threading.Condition()
        self.closed = False

    def put(self, data):
        with self.cv:
            while self.nbytes >= self.max_bytes and not self.closed:
                self.cv.wait(0.1)
            if self.closed:
                return
            self.buf.append(data)
            self.nbytes += len(data)
            self.cv.notify_all()

    def get(self, timeout=0.5):
        """Pop one chunk; None on timeout."""
        with self.cv:
            deadline = time.time() + timeout
            while not self.buf and not self.closed:
                if not self.cv.wait(max(0.0, deadline - time.time())):
                    if time.time() >= deadline:
                        return None
            if not self.buf:
                return None
            d = self.buf.popleft()
            self.nbytes -= len(d)
            self.cv.notify_all()
            return d

    def close(self):
        with self.cv:
            self.closed = True
            self.cv.notify_all()


class Broker:
    def __init__(self, du_tx, du_rx_bind, ue_dl_binds, ue_tx_addrs, qdepth, verbose):
        self.du_tx = du_tx
        self.du_rx_bind = du_rx_bind
        self.ue_dl_binds = ue_dl_binds
        self.ue_tx_addrs = ue_tx_addrs
        self.n = len(ue_dl_binds)
        self.verbose = verbose
        self.ctx = zmq.Context(io_threads=2)
        self.running = True
        self.stats = Stats()
        # bounded so a stalled UE throttles the DU instead of eating RAM
        self.dl_q = [SampleQueue(qdepth) for _ in range(self.n)]
        self.ul_q = [SampleQueue(qdepth) for _ in range(self.n)]
        self.threads = []

    # ---------------- downlink ----------------

    def dl_pump(self):
        """REQ to the DU's TX, fan the samples out to every UE queue."""
        s = self.ctx.socket(zmq.REQ)
        s.setsockopt(zmq.LINGER, 0)
        s.setsockopt(zmq.RCVTIMEO, 1000)
        s.connect(self.du_tx)
        log(f"[DL ] pump connected REQ -> {self.du_tx}")
        while self.running:
            try:
                s.send(REQ_BYTE)
                data = s.recv()
            except zmq.Again:
                continue
            except zmq.ZMQError as e:
                if self.running:
                    log(f"[DL ] pump error: {e}")
                    with self.stats.lock:
                        self.stats.errors += 1
                # REQ/REP is now out of state; rebuild the socket
                s.close(0)
                s = self.ctx.socket(zmq.REQ)
                s.setsockopt(zmq.LINGER, 0)
                s.setsockopt(zmq.RCVTIMEO, 1000)
                s.connect(self.du_tx)
                continue
            if not data:
                continue
            with self.stats.lock:
                self.stats.dl_pulls += 1
                self.stats.dl_samples += len(data) // SAMPLE_BYTES
            for q in self.dl_q:
                q.put(data)
        s.close(0)

    def dl_serve(self, idx):
        """REP for one UE's RX: hand it the duplicated DU stream."""
        s = self.ctx.socket(zmq.REP)
        s.setsockopt(zmq.LINGER, 0)
        s.setsockopt(zmq.RCVTIMEO, 500)
        s.bind(self.ue_dl_binds[idx])
        log(f"[DL{idx}] serving REP at {self.ue_dl_binds[idx]}")
        while self.running:
            try:
                s.recv()
            except zmq.Again:
                continue
            except zmq.ZMQError:
                break
            data = self.dl_q[idx].get()
            if data is None:
                # nothing buffered yet: a zero burst keeps the UE's clock moving
                data = np.zeros(256, dtype=SAMPLE_DTYPE).tobytes()
            try:
                s.send(data)
            except zmq.ZMQError:
                break
            with self.stats.lock:
                self.stats.dl_serves[idx] += 1
        s.close(0)

    # ---------------- uplink ----------------

    def ul_pump(self, idx):
        """REQ to one UE's TX, buffer its samples for summing."""
        s = self.ctx.socket(zmq.REQ)
        s.setsockopt(zmq.LINGER, 0)
        s.setsockopt(zmq.RCVTIMEO, 1000)
        s.connect(self.ue_tx_addrs[idx])
        log(f"[UL{idx}] pump connected REQ -> {self.ue_tx_addrs[idx]}")
        while self.running:
            try:
                s.send(REQ_BYTE)
                data = s.recv()
            except zmq.Again:
                continue
            except zmq.ZMQError as e:
                if self.running:
                    with self.stats.lock:
                        self.stats.errors += 1
                s.close(0)
                s = self.ctx.socket(zmq.REQ)
                s.setsockopt(zmq.LINGER, 0)
                s.setsockopt(zmq.RCVTIMEO, 1000)
                s.connect(self.ue_tx_addrs[idx])
                continue
            if data:
                with self.stats.lock:
                    self.stats.ul_pulls[idx] += 1
                self.ul_q[idx].put(data)
        s.close(0)

    def ul_serve(self):
        """REP for the DU's RX: sum every UE's uplink into one stream.

        Carries a per-UE remainder so a short read from one UE does not throw
        the streams out of sample alignment.
        """
        s = self.ctx.socket(zmq.REP)
        s.setsockopt(zmq.LINGER, 0)
        s.setsockopt(zmq.RCVTIMEO, 500)
        s.bind(self.du_rx_bind)
        log(f"[UL ] serving REP at {self.du_rx_bind}")
        rem = [np.empty(0, dtype=SAMPLE_DTYPE) for _ in range(self.n)]
        while self.running:
            try:
                s.recv()
            except zmq.Again:
                continue
            except zmq.ZMQError:
                break

            # top each UE up with at least one chunk
            for i in range(self.n):
                if rem[i].size == 0:
                    d = self.ul_q[i].get(timeout=0.05)
                    if d:
                        rem[i] = np.frombuffer(d, dtype=SAMPLE_DTYPE)

            take = min((r.size for r in rem), default=0)
            if take == 0:
                # no UE has data yet -- silence keeps the DU's clock advancing
                out = np.zeros(256, dtype=SAMPLE_DTYPE)
            else:
                out = rem[0][:take].copy()
                for i in range(1, self.n):
                    out += rem[i][:take]
                for i in range(self.n):
                    rem[i] = rem[i][take:]

            try:
                s.send(out.tobytes())
            except zmq.ZMQError:
                break
            with self.stats.lock:
                self.stats.ul_serves += 1
                self.stats.ul_samples += out.size
        s.close(0)

    # ---------------- lifecycle ----------------

    def start(self):
        t = [threading.Thread(target=self.dl_pump, name="dl_pump", daemon=True),
             threading.Thread(target=self.ul_serve, name="ul_serve", daemon=True)]
        for i in range(self.n):
            t.append(threading.Thread(target=self.dl_serve, args=(i,), name=f"dl{i}", daemon=True))
            t.append(threading.Thread(target=self.ul_pump, args=(i,), name=f"ul{i}", daemon=True))
        for x in t:
            x.start()
        self.threads = t

    def stop(self):
        self.running = False
        for q in self.dl_q + self.ul_q:
            q.close()
        time.sleep(0.3)
        self.ctx.term()


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def main():
    p = argparse.ArgumentParser(description="Multiplex N srsue onto one srsRAN DU cell over ZMQ")
    p.add_argument("--du-tx", required=True,
                   help="DU tx_port address to pull downlink from, e.g. tcp://175.53.1.13:20010")
    p.add_argument("--du-rx-bind", required=True,
                   help="address to BIND for the DU's rx_port, e.g. tcp://0.0.0.0:20011")
    p.add_argument("--ue-dl-bind", action="append", required=True,
                   help="address to BIND per UE downlink (repeat once per UE)")
    p.add_argument("--ue-tx", action="append", required=True,
                   help="each UE's tx_port address to pull uplink from (repeat once per UE)")
    p.add_argument("--qdepth", type=int, default=4 << 20, help="per-queue byte cap (default 4 MiB)")
    p.add_argument("--stats-sec", type=float, default=5.0)
    p.add_argument("-v", "--verbose", action="store_true")
    a = p.parse_args()

    if len(a.ue_dl_bind) != len(a.ue_tx):
        sys.exit("--ue-dl-bind and --ue-tx must be given the same number of times")

    b = Broker(a.du_tx, a.du_rx_bind, a.ue_dl_bind, a.ue_tx, a.qdepth, a.verbose)
    log(f"broker starting: 1 cell <-> {b.n} UE(s)")
    b.start()

    prev = b.stats.snap()
    t0 = time.time()
    try:
        while True:
            time.sleep(a.stats_sec)
            cur = b.stats.snap()
            dt = a.stats_sec
            dl_mbps = (cur["dl_samples"] - prev["dl_samples"]) * SAMPLE_BYTES / dt / 1e6
            ul_mbps = (cur["ul_samples"] - prev["ul_samples"]) * SAMPLE_BYTES / dt / 1e6
            log(f"t={time.time()-t0:6.0f}s  DL {dl_mbps:7.1f} MB/s pulls={cur['dl_pulls']} "
                f"serves={cur['dl_serves'][:b.n]} | UL {ul_mbps:7.1f} MB/s "
                f"pulls={cur['ul_pulls'][:b.n]} serves={cur['ul_serves']} | err={cur['errors']}")
            prev = cur
    except KeyboardInterrupt:
        log("stopping")
        b.stop()


if __name__ == "__main__":
    main()
