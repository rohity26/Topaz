#!/usr/bin/env python3
"""GNU Radio version of the cell multiplexer -- the approach Yashwant proposed.

Same dataflow as zmq_broker_sync.c, built from gr-zeromq blocks instead of
hand-written libzmq:

    downlink   req_source(DU tx)  --> rep_sink(UE0 dl)
                                  \-> rep_sink(UE1 dl)      (GNU Radio fans out)

    uplink     req_source(UE0 tx) -\
               req_source(UE1 tx) --> add_cc --> rep_sink(DU rx)

Duplicating the downlink is correct because every UE in a cell hears the same
transmission; summing the uplink is correct because their transmissions
superpose in the air.

Why this exists alongside the C broker
--------------------------------------
The C version was written first because this path is latency-critical: a UE
derives its PRACH instant from the downlink it received, and PRACH format 0
tolerates roughly a 100 us cyclic prefix. An early buffered design held 174 ms
and no UE could attach at all. GNU Radio's scheduler buffers between blocks,
which is why it was skipped rather than tried. This script tests that judgement
instead of assuming it -- run it in place of the C broker and see whether the
UEs attach.

hwm is set as low as the blocks allow, since every queued item is added delay.
"""
import argparse
import signal
import sys
import time

from gnuradio import blocks, gr, zeromq

ITEMSIZE = gr.sizeof_gr_complex          # cf_t = complex<float> = 8 bytes


class CellMux(gr.top_block):
    def __init__(self, du_tx, du_rx_bind, ue_dl_binds, ue_tx_addrs, hwm, timeout_ms):
        gr.top_block.__init__(self, "cell multiplexer")
        n = len(ue_dl_binds)

        # ---- downlink: one source, fanned out to every UE ----
        # A single block output connected to several inputs is duplicated by the
        # scheduler, which is exactly the broadcast we want.
        self.dl_src = zeromq.req_source(ITEMSIZE, 1, du_tx, timeout_ms, False, hwm)
        self.dl_sinks = []
        for a in ue_dl_binds:
            s = zeromq.rep_sink(ITEMSIZE, 1, a, timeout_ms, False, hwm)
            self.dl_sinks.append(s)
            self.connect((self.dl_src, 0), (s, 0))

        # ---- uplink: one source per UE, summed into the DU ----
        self.ul_srcs = [zeromq.req_source(ITEMSIZE, 1, a, timeout_ms, False, hwm)
                        for a in ue_tx_addrs]
        self.ul_sink = zeromq.rep_sink(ITEMSIZE, 1, du_rx_bind, timeout_ms, False, hwm)
        # The adder goes in even for a single UE, where it is a pass-through.
        #
        # Connecting req_source straight to rep_sink gives the flowgraph one
        # fewer buffer stage than the multi-UE path, and that is the path that
        # kept deadlocking: on a 3-DU stack the lone UE of the share=1 DU failed
        # to attach while the 2-UE and 3-UE DUs came up fine, twice in a row and
        # at two different hwm values. Keeping the block count identical makes
        # every DU behave the same regardless of how many UEs it carries.
        self.adder = blocks.add_cc(1)
        for i, src in enumerate(self.ul_srcs):
            self.connect((src, 0), (self.adder, i))
        self.connect((self.adder, 0), (self.ul_sink, 0))

        print(f"[gr-broker] 1 cell <-> {n} UE(s), hwm={hwm}, timeout={timeout_ms}ms", flush=True)
        print(f"[DL ] REQ  -> {du_tx}", flush=True)
        for i, a in enumerate(ue_dl_binds):
            print(f"[DL{i}] REP  at {a}", flush=True)
        for i, a in enumerate(ue_tx_addrs):
            print(f"[UL{i}] REQ  -> {a}", flush=True)
        print(f"[UL ] REP  at {du_rx_bind}", flush=True)


def main():
    p = argparse.ArgumentParser(description="GNU Radio cell multiplexer for srsRAN ZMQ")
    p.add_argument("--du-tx", required=True)
    p.add_argument("--du-rx-bind", required=True)
    p.add_argument("--ue-dl-bind", action="append", required=True)
    p.add_argument("--ue-tx", action="append", required=True)
    p.add_argument("--hwm", type=int, default=1,
                   help="per-socket high water mark; every queued item is latency (default 1)")
    p.add_argument("--timeout-ms", type=int, default=100)
    p.add_argument("--stats-sec", type=float, default=30.0)
    a = p.parse_args()
    if len(a.ue_dl_bind) != len(a.ue_tx):
        sys.exit("--ue-dl-bind and --ue-tx must be given the same number of times")

    tb = CellMux(a.du_tx, a.du_rx_bind, a.ue_dl_bind, a.ue_tx, a.hwm, a.timeout_ms)

    def stop(*_):
        print("[gr-broker] stopping", flush=True)
        tb.stop(); tb.wait(); sys.exit(0)
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    tb.start()
    t0 = time.time()
    while True:
        time.sleep(a.stats_sec)
        print(f"[{time.time()-t0:6.0f}s] running", flush=True)


if __name__ == "__main__":
    main()
