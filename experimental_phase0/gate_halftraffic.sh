#!/usr/bin/env bash
# Waits for the half-split PILOT to finish, verifies it STRICTLY, and only then
# launches the full 56-window collection. If any check fails it stops and says
# why -- 26 h must not start on a bad pilot.
#
# Zero-traffic is counted on NORMAL rows ONLY: a FLAP window drives tx to 0
# during ANOMALY by design, so whole-file zero counts would wrongly fail it.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
D="$EXP_DIR/data_fs_plane"
G="$D/gate_halftraffic.log"
: > "$G"
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$G"; }

log "waiting for the pilot to finish..."
until grep -q "HALF-SPLIT COLLECTION DONE" "$D/sweep_halftraffic.log" 2>/dev/null; do sleep 60; done
log "pilot finished -- verifying"

python3 - "$D/test_csv_halftraffic_pilot" > "$D/gate_verify.txt" 2>&1 <<'PY'
import sys,csv,glob,os,collections,statistics
d=sys.argv[1]; fs=sorted(glob.glob(d+'/*.csv')); bad=[]
print(f"files: {len(fs)}")
if len(fs)!=4: bad.append(f"expected 4 files, got {len(fs)}")
for f in fs:
    ent=os.path.basename(f).split('_')[1]
    rows=list(csv.reader(open(f))); h=rows[0]; dt=rows[1:]
    pi=h.index('phase')
    ph=collections.Counter(r[pi] for r in dt)
    ci=[i for i,c in enumerate(h) if f'name="{ent}"' in c and 'container_network_transmit_bytes_total' in c
        and 'eth0' in c and c.startswith('sum(irate')]
    tx=[]
    for r in dt:
        try: tx.append(float(r[ci[0]]))
        except: tx.append(None)
    # NORMAL rows only, split either side of row 450 (+70 row guard for the 60s walk)
    n1=[tx[i] for i in range(0,450)   if dt[i][pi]=='NORMAL' and tx[i] is not None]
    n2=[tx[i] for i in range(520,600) if dt[i][pi]=='NORMAL' and tx[i] is not None]
    nall=[tx[i] for i in range(len(dt)) if dt[i][pi]=='NORMAL' and tx[i] is not None]
    med=statistics.median(nall) if nall else 0
    zero=sum(1 for x in nall if x==0)
    low =sum(1 for x in nall if 0<x<0.2*med)
    r1=statistics.median(n1) if n1 else 0
    r2=statistics.median(n2) if n2 else 0
    delta=abs(r2-r1)/r1*100 if r1 else 0
    pc=[i for i,c in enumerate(h) if c.startswith('PCI-')]
    live=sum(1 for i in pc if any(r[i] not in ('','0.0','0') for r in dt))
    errs=[]
    if len(dt)!=900: errs.append(f"rows={len(dt)}")
    if len(h)!=874: errs.append(f"cols={len(h)}")
    if ph.get('NORMAL')!=600 or ph.get('ANOMALY')!=300: errs.append(f"phases={dict(ph)}")
    if zero: errs.append(f"ZERO_in_NORMAL={zero}")
    if low:  errs.append(f"LOW_in_NORMAL={low}")
    if live==0: errs.append("deadradio")
    # Entity-aware: a CU's eth0 carries ONLY user traffic, so a rate change moves
    # it ~63%. A DU's eth0 also carries ~80 MB/s of ZMQ IQ samples that do not
    # change with the rate, so the same change moves it only ~5%. One threshold
    # cannot serve both -- 8% on a DU is a false failure, which is what rejected
    # a perfectly good srsdu0 window in pilot 1.
    thr = 8.0 if ent.startswith('srscu') else 3.0
    if delta<thr: errs.append(f"halves_not_distinct({delta:.1f}%<{thr}%)")
    status='OK' if not errs else 'FAIL: '+', '.join(errs)
    print(f"  {os.path.basename(f):30s} {len(dt)}r {len(h)}c N={ph.get('NORMAL',0)} A={ph.get('ANOMALY',0)} "
          f"half1={r1:,.0f} half2={r2:,.0f} delta={delta:4.1f}% ZERO={zero} LOW={low} PCI={live}  {status}")
    if errs: bad.append(os.path.basename(f)+': '+', '.join(errs))
print()
print("NOTE: with the split at row 450 the NORMAL phase spans BOTH rates while")
print("      ANOMALY sits at the second only, so part of any NORMAL->ANOMALY")
print("      step is traffic, not stress. Judge NET on the numbers below.")
print()
print("VERDICT: PASS" if not bad else "VERDICT: FAIL")
for b in bad: print("   ", b)
PY
cat "$D/gate_verify.txt" | tee -a "$G"

if grep -q "VERDICT: PASS" "$D/gate_verify.txt"; then
  log "pilot PASSED -- starting the FULL 56-window collection"
  nohup "$EXP_DIR/run_halftraffic.sh" > "$D/halftraffic_full.out" 2>&1 &
  log "full run launched (pid $!), ETA ~26 h"
else
  log "pilot FAILED -- NOT starting the full run. See above."
fi
