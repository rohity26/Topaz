#!/usr/bin/env bash
# Waits for the 1cu3du sweep to finish, verifies all 16 files, and only then
# launches 1cu4du. A bad 1cu3du must not be followed by 9.3 h of 1cu4du.
#
# Zero-traffic is counted on NORMAL rows ONLY -- a FLAP window drives tx to 0
# during ANOMALY by design. The traffic-delta threshold is entity-aware: a CU's
# eth0 carries only user traffic so a rate change moves it tens of percent, but
# a DU's eth0 also carries ~160 MB/s of ZMQ samples, so the same change moves it
# well under 1%. Checking a DU against a CU threshold is a false failure.
set -u
EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
D="$EXP_DIR/data_fs_plane"
G="$D/gate_1cu4du.log"
: > "$G"
log(){ echo "[$(date -u '+%F %H:%M:%S')] $*" | tee -a "$G"; }

log "waiting for 1cu3du to finish..."
until grep -q "1CU+3DU VARYING-TRAFFIC DONE" "$D/sweep_vt_1cu3du.log" 2>/dev/null; do sleep 60; done
log "1cu3du finished -- verifying its 16 files"

python3 - "$D/test_csv_vartraffic_1cu3du" > "$D/gate_1cu4du_verify.txt" 2>&1 <<'PY'
import sys,csv,glob,os,collections,statistics
d=sys.argv[1]; fs=sorted(glob.glob(d+'/*.csv')); bad=[]
print(f"files: {len(fs)} (expected 16)")
if len(fs)!=16: bad.append(f"expected 16 files, got {len(fs)}")
for f in fs:
    ent=os.path.basename(f).split('_')[1]
    rows=list(csv.reader(open(f))); h=rows[0]; dt=rows[1:]
    pi=h.index('phase'); ph=collections.Counter(r[pi] for r in dt)
    ci=[i for i,c in enumerate(h) if f'name="{ent}"' in c and 'container_network_transmit_bytes_total' in c
        and '"eth0"' in c and c.startswith('sum(irate')]
    tx=[float(r[ci[0]]) if ci and r[ci[0]] not in('','nan') else None for r in dt]
    nall=[tx[i] for i in range(len(dt)) if dt[i][pi]=='NORMAL' and tx[i] is not None]
    med=statistics.median(nall) if nall else 0
    zero=sum(1 for x in nall if x==0); low=sum(1 for x in nall if 0<x<0.2*med)
    pc=[i for i,c in enumerate(h) if c.startswith('PCI-')]
    live=sum(1 for i in pc if any(r[i] not in ('','0.0','0') for r in dt))
    errs=[]
    if len(dt)!=900: errs.append(f"rows={len(dt)}")
    if len(h)!=874: errs.append(f"cols={len(h)}")
    if ph.get('NORMAL')!=600 or ph.get('ANOMALY')!=300: errs.append(f"phases={dict(ph)}")
    if zero: errs.append(f"ZERO_in_NORMAL={zero}")
    if low:  errs.append(f"LOW_in_NORMAL={low}")
    if live==0: errs.append("deadradio")
    print(f"  {os.path.basename(f):28s} {len(dt)}r {len(h)}c N={ph.get('NORMAL',0)} A={ph.get('ANOMALY',0)} "
          f"ZERO={zero} LOW={low} PCI={live}  {'OK' if not errs else 'FAIL: '+', '.join(errs)}")
    if errs: bad.append(os.path.basename(f)+': '+', '.join(errs))
print()
print("VERDICT: PASS" if not bad else "VERDICT: FAIL")
for b in bad: print("   ", b)
PY
cat "$D/gate_1cu4du_verify.txt" | tee -a "$G"

if grep -q "VERDICT: PASS" "$D/gate_1cu4du_verify.txt"; then
  log "1cu3du PASSED -- starting 1cu4du (20 windows, ~9.3 h)"
  nohup "$EXP_DIR/run_vt_1cu4du.sh" > "$D/vt_1cu4du.out" 2>&1 &
  log "1cu4du launched"
else
  log "1cu3du FAILED -- NOT starting 1cu4du. See above."
fi
