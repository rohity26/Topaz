#!/usr/bin/env python3
"""Exit non-zero if a collection directory's newest CSV carries no radio data.

A run can look healthy at every other level -- containers up, F1 attached, files
the right size -- and still record nothing, because the PCI columns are part of
the pinned schema and are written as zeros when no UE is present. Checking the
output itself is the only way to catch that.
"""
import csv, glob, os, sys

d = sys.argv[1]
files = sorted(glob.glob(os.path.join(d, "*.csv")), key=os.path.getmtime)
if not files:
    print(f"[check] no CSVs in {d}", file=sys.stderr)
    sys.exit(1)

f = files[-1]
with open(f, newline="") as fh:
    rows = list(csv.DictReader(fh))
if not rows:
    print(f"[check] {f} is empty", file=sys.stderr)
    sys.exit(1)

hdr = list(rows[0])
live = []
for p in range(1, 11):
    cols = [c for c in hdr if c.startswith(f"PCI-{p}_")]
    if any(r[c] not in ("", "0", "0.0", "nan") for r in rows for c in cols):
        live.append(p)

print(f"[check] {os.path.basename(f)}: {len(rows)} rows, live PCIs {live or 'NONE'}")
sys.exit(0 if live else 1)
