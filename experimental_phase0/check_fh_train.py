#!/usr/bin/env python3
"""Validate a split-interface (fh) bidirectional training CSV.

The point of the split-interface stack is that a DU's user traffic is finally
measurable: eth0 carries ONLY F1 user data (~100 kB/s) while eth2 carries the
ZMQ I/Q stream (~160 MB/s). On the old single-interface stacks the two were
summed on eth0, which is why DU net_rx read ~80-162 MB/s and swamped the user
signal. These checks confirm that separation actually happened, that BOTH
directions carry traffic, and that the schema matches the reference.
"""
import csv, sys, os, statistics, collections, re

def main():
    f = sys.argv[1]
    ref = sys.argv[2] if len(sys.argv) > 2 else None
    rows = []
    with open(f) as fh:
        r = csv.reader(fh); h = next(r)
        for x in r: rows.append(x)
    print(f"file   : {os.path.basename(f)}")
    print(f"rows   : {len(rows)}")
    print(f"columns: {len(h)}")
    ok = True

    # 1. schema
    if ref and os.path.exists(ref):
        rh = next(csv.reader(open(ref)))
        same = (rh == h)
        print(f"schema : {'IDENTICAL to ' + os.path.basename(ref) if same else 'DIFFERS from reference'}")
        if not same:
            ok = False
            print(f"         ref={len(rh)} cols, this={len(h)} cols")
            for i,(a,b) in enumerate(zip(rh,h)):
                if a!=b: print(f"         first diff at col {i}:\n           ref : {a[:90]}\n           this: {b[:90]}"); break

    # 2. cadence
    ti = h.index('Timestamp')
    import datetime
    def ts(s):
        for fm in ('%Y-%m-%d %H:%M:%S.%f','%Y-%m-%d %H:%M:%S'):
            try: return datetime.datetime.strptime(s,fm)
            except ValueError: pass
    if len(rows) > 10:
        span = (ts(rows[-1][ti]) - ts(rows[0][ti])).total_seconds()
        print(f"cadence: {span/(len(rows)-1):.3f} s/row  over {span/60:.1f} min")

    # 3. phase + transitions
    pi = h.index('phase'); tt = h.index('traffic_transition')
    print(f"phase  : {dict(collections.Counter(x[pi] for x in rows))}")
    print(f"transition rows: {sum(1 for x in rows if x[tt]=='1')} "
          f"({100*sum(1 for x in rows if x[tt]=='1')/max(len(rows),1):.1f}%)")

    # 4. network series: per entity/interface/direction
    def col(ent, kind, iface):
        for i,c in enumerate(h):
            # NOTE: the eth2 queries are written "sum  (irate(" with TWO spaces,
            # the eth0 ones "sum(irate(" with one. Matching only the latter made
            # every eth2 column read n/a and then crash on None. Normalise.
            if (f'name="{ent}"' in c and f'container_network_{kind}_bytes_total' in c
                    and f'"{iface}"' in c and re.match(r'sum\s*\(irate', c)):
                return i
        return None
    def med(i):
        if i is None: return None
        v=[]
        for x in rows:
            try:
                z=float(x[i])
                if z==z: v.append(z)
            except (ValueError, IndexError): pass
        return statistics.median(v) if v else None

    ents = ['srscu0'] + [f'srsdu{i}' for i in range(10)]
    print(f"\n{'entity':8s} {'eth0 tx':>14s} {'eth0 rx':>14s} {'eth2 tx':>14s} {'eth2 rx':>14s}")
    zero = []
    for e in ents:
        vals = {}
        for ifc in ('eth0','eth2'):
            for k,lab in (('transmit','tx'),('receive','rx')):
                i = col(e,k,ifc)
                vals[f'{ifc}_{lab}'] = med(i) if i is not None else None
        def s(v): return f"{v:14,.0f}" if v is not None else f"{'n/a':>14s}"
        print(f"{e:8s} {s(vals['eth0_tx'])} {s(vals['eth0_rx'])} {s(vals['eth2_tx'])} {s(vals['eth2_rx'])}")
        for k,v in vals.items():
            if v is not None and v == 0: zero.append(f"{e}.{k}")
    if zero:
        ok = False
        print(f"\n  ZERO series ({len(zero)}): {', '.join(zero[:12])}")
    else:
        print("\n  no zero network series")

    # 5. the split actually worked
    du_e0 = [med(col(f'srsdu{i}','receive','eth0')) for i in range(10)]
    du_e2 = [med(col(f'srsdu{i}','receive','eth2')) for i in range(10)]
    du_e0 = [v for v in du_e0 if v]; du_e2 = [v for v in du_e2 if v]
    if du_e0 and du_e2:
        a, b = statistics.mean(du_e0), statistics.mean(du_e2)
        print(f"\nsplit  : DU eth0 rx (F1 user) mean {a:,.0f} B/s")
        print(f"         DU eth2 rx (ZMQ I/Q)  mean {b:,.0f} B/s   ratio {b/a:,.0f}x")
        if a > 5e6:
            ok = False
            print("         FAIL: eth0 still carries bulk traffic -- split did not take effect")
        else:
            print("         OK: user traffic is isolated on eth0")

    # 6. uplink present
    cu_e0_rx = med(col('srscu0','receive','eth0'))
    cu_e2_tx = med(col('srscu0','transmit','eth2'))
    print(f"\nuplink : CU eth0 rx {cu_e0_rx:,.0f} B/s   CU eth2 tx {cu_e2_tx:,.0f} B/s"
          if cu_e0_rx and cu_e2_tx else "\nuplink : MISSING")
    if not cu_e0_rx or not cu_e2_tx or cu_e0_rx < 1000:
        ok = False; print("         FAIL: no meaningful uplink")
    else:
        print("         OK: uplink flowing UE -> DU -> CU -> core")

    # 7. PCI coverage
    pc = [i for i,c in enumerate(h) if c.startswith('PCI-')]
    live = sum(1 for i in pc if any(x[i] not in ('','0.0','0') for x in rows))
    pcis = sorted({int(m.group(1)) for c in h for m in [re.match(r'PCI-(\d+)_', c)] if m})
    got = sorted({p for p in pcis
                  if any(any(x[i] not in ('','0.0','0') for x in rows)
                         for i,c in enumerate(h) if c.startswith(f'PCI-{p}_'))})
    print(f"\nPCI    : {live}/{len(pc)} live columns; cells with data: {got}")
    if len(got) < 10: ok = False; print("         FAIL: fewer than 10 cells reporting")

    print("\n" + ("VERDICT: PASS" if ok else "VERDICT: FAIL"))
    return 0 if ok else 1

if __name__ == '__main__':
    sys.exit(main())
