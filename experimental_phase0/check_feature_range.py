#!/usr/bin/env python3
"""Pre/post-collection guard: is this topology's DU net_tx/net_rx inside the
range a given checkpoint was trained on?

Why this exists
---------------
A DU's eth0 carries the ZMQ fronthaul IQ sample stream, NOT user traffic. That
stream runs as fast as the host allows, so its magnitude is a function of DU
COUNT and CPU contention, not of TRAFFIC_DISTRIBUTION:

    4CU+10DU   ~76-79 MB/s      1CU+4DU   ~157 MB/s
    1CU+10DU   ~78 MB/s         1CU+2DU   ~162 MB/s
    1CU+7DU   ~113 MB/s         1CU+1DU   ~162 MB/s

Offered user traffic is ~1.5 MB/s, under 1% of that, so changing the Gb/window
moves DU net_rx by well under 1% (measured: 0.0-1.5% across an 11.0->8.1 Gb
change). A model calibrated on a 10-DU collection has a razor-thin tolerance on
these features and will score every NORMAL row as anomalous on a 1-2 DU file --
which looks like a detection failure but is an out-of-topology test.

Run this BEFORE committing hours to a collection meant to exercise an existing
checkpoint, and again afterwards to record the band in the dataset.

Usage
-----
  check_feature_range.py <csv-or-dir> [--band LO HI]      # bytes/sec
  default band is the 4CU+10DU / 1CU+10DU envelope: 4.7e7 - 1.19e8
"""
import csv, glob, os, sys, statistics

# BASELINE: test_csv_4cu_restart_noslab_11gb (4CU+10DU, restart mode) -- the
# collection the model scores well on, so its DU net range is the reference.
# Measured over its 29 good DU files (dead-radio files excluded), NORMAL rows:
#     net_rx  min 57.3M  p1 66.3M  mean 79.4M  p99 98.4M  max 108.0M
#     net_tx  min 57.1M  p1 66.2M  mean 79.2M  p99 98.3M  max 108.2M
# The band below is p1-p99 across both metrics. Use --band to widen to the full
# min-max (5.71e7 1.09e8) if a checkpoint was calibrated on the tails too.
BASELINE_SET = "test_csv_4cu_restart_noslab_11gb"
DEFAULT_LO, DEFAULT_HI = 6.62e7, 9.84e7
KNOWN = [("4CU+10DU", 7.6e7), ("1CU+10DU", 7.8e7), ("1CU+7DU", 1.13e8),
         ("1CU+4DU", 1.57e8), ("1CU+2DU", 1.62e8), ("1CU+1DU", 1.62e8)]

def series(path, ent, kind):
    rows = list(csv.reader(open(path))); h = rows[0]; dt = rows[1:]
    pi = h.index('phase')
    ci = [i for i, c in enumerate(h)
          if f'name="{ent}"' in c and f'container_network_{kind}_bytes_total' in c
          and '"eth0"' in c and c.startswith('sum(irate')]
    if not ci: return []
    return [float(r[ci[0]]) for r in dt
            if r[pi] == 'NORMAL' and r[ci[0]] not in ('', 'nan')]

def main():
    target = sys.argv[1]
    lo, hi = DEFAULT_LO, DEFAULT_HI
    if '--band' in sys.argv:
        k = sys.argv.index('--band'); lo, hi = float(sys.argv[k+1]), float(sys.argv[k+2])
    files = sorted(glob.glob(os.path.join(target, '*.csv'))) if os.path.isdir(target) else [target]
    files = [f for f in files if '/test_srsdu' in f or os.path.basename(f).startswith('test_srsdu')]
    if not files:
        print("no DU csv files found"); return 2
    print(f"target band: {lo:,.0f} - {hi:,.0f} bytes/sec"
          f"   (baseline: {BASELINE_SET})\n")
    print(f"{'file':34s} {'metric':8s} {'mean':>14s} {'min':>14s} {'max':>14s}  verdict")
    print('-' * 96)
    worst = None; allmeans = []
    for f in files:
        ent = os.path.basename(f).split('_')[1]
        for kind, lab in (('receive', 'net_rx'), ('transmit', 'net_tx')):
            v = series(f, ent, kind)
            if not v: continue
            m = statistics.mean(v); allmeans.append(m)
            out = m < lo or m > hi
            if out and (worst is None or abs(m - (lo+hi)/2) > abs(worst - (lo+hi)/2)): worst = m
            print(f"{os.path.basename(f):34s} {lab:8s} {m:14,.0f} {min(v):14,.0f} {max(v):14,.0f}  "
                  f"{'OUT OF BAND' if out else 'in band'}")
    if not allmeans: return 2
    g = statistics.mean(allmeans)
    print()
    near = min(KNOWN, key=lambda k: abs(k[1] - g))
    print(f"overall DU mean: {g:,.0f} B/s  -- closest known topology: {near[0]} (~{near[1]:,.0f})")
    if g < lo or g > hi:
        print(f"\n  VERDICT: OUT OF BAND by {100*(g-hi)/hi:+.0f}% of the upper limit.")
        print( "  A checkpoint calibrated on that band will flag NORMAL rows here.")
        print( "  This is a TOPOLOGY mismatch -- it CANNOT be fixed by changing")
        print( "  TRAFFIC_DISTRIBUTION (user traffic is <1% of this figure).")
        print( "  Either evaluate against a checkpoint trained on a comparable DU")
        print( "  count, or label the run as a generalization test.")
        return 1
    print("\n  VERDICT: in band -- safe to use as a regression test for that checkpoint.")
    return 0

if __name__ == '__main__':
    sys.exit(main())
