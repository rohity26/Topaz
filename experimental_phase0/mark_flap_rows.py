#!/usr/bin/env python3
"""Build marked copies of port-flap CSVs with exact flap_down columns.

The canonical CSVs stay at 874 columns so they remain interchangeable with
test_csv_4cu_restart_noslab_11gb. This writes a PARALLEL directory whose files
carry two extra columns, both derived from the injector's own flap timestamps
(the .flaps.json sidecar) rather than inferred from the data:

    flap_down_raw  1 if the port was PHYSICALLY down when the row was fetched
    flap_down      1 if the row's METRICS reflect a down period

They differ because of pipeline lag. A row's Timestamp is when the scrapper
queried Prometheus, but the value it carries describes ~2.75 s earlier:
cAdvisor publishes one sample about every 1.54 s, irate attributes the rate to
a window ending at the newest sample, and the scrapper ticks on its own 1.27 s
cadence. Measured on srscu0 2026-11-11, agreement between the sidecar and
tx==0 rises from 44% at zero offset to 84% at +2.75 s -- one clean peak.

The lag is estimated PER FILE by maximising that agreement, so a window whose
cadence drifted is still marked correctly. The chosen lag is printed and also
written into the sidecar as "lag_sec_estimated".

Use flap_down to line the column up with what the numbers show (plotting,
model features). Use flap_down_raw for the physical injection schedule.

Usage: mark_flap_rows.py <src_dir> [dst_dir]
"""
import csv, json, os, sys, datetime, statistics

def ts(s):
    for f in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try: return datetime.datetime.strptime(s, f)
        except ValueError: pass
    return None

def tx_col(hdr, ent):
    for i, c in enumerate(hdr):
        if (f'name="{ent}"' in c and "container_network_transmit_bytes_total" in c
                and "eth0" in c and c.startswith("sum(irate")):
            return i
    return None

def main():
    src = sys.argv[1]
    dst = sys.argv[2] if len(sys.argv) > 2 else src.rstrip("/") + "_marked"
    os.makedirs(dst, exist_ok=True)
    done = skipped = 0
    for name in sorted(os.listdir(src)):
        if not name.endswith(".csv"): continue
        sp = os.path.join(src, name.replace(".csv", ".flaps.json"))
        if not os.path.exists(sp):
            print(f"  {name}: no sidecar -- skipped"); skipped += 1; continue
        side = json.load(open(sp))
        iv = []
        for f in side["flaps"]:
            a, b = ts(f["down"]), ts(f["up"])
            if a and b: iv.append((a, b))
        if not iv:
            print(f"  {name}: empty sidecar -- skipped"); skipped += 1; continue

        rows = list(csv.reader(open(os.path.join(src, name))))
        hdr, body = rows[0], rows[1:]
        ti, pi = hdr.index("Timestamp"), hdr.index("phase")
        ent = name.split("_")[1]
        ci = tx_col(hdr, ent)

        # estimate pipeline lag on the ANOMALY rows
        lag, best = 0.0, -1
        if ci is not None:
            ano = []
            for r in body:
                if r[pi] != "ANOMALY": continue
                t = ts(r[ti])
                try: v = float(r[ci])
                except ValueError: continue
                if t: ano.append((t, v))
            if ano:
                for k in range(0, 25):
                    off = k * 0.25
                    d = datetime.timedelta(seconds=off)
                    ag = sum(1 for t, v in ano
                             if any(a + d <= t < b + d for a, b in iv) == (v == 0))
                    if ag > best: best, lag = ag, off
                best_pct = 100 * best / len(ano)

        dl = datetime.timedelta(seconds=lag)
        out = [hdr + ["flap_down", "flap_down_raw"]]
        nd = nr = 0
        for r in body:
            t = ts(r[ti])
            raw = 1 if (t and any(a <= t < b for a, b in iv)) else 0
            cor = 1 if (t and any(a + dl <= t < b + dl for a, b in iv)) else 0
            nd += cor; nr += raw
            out.append(r + [str(cor), str(raw)])
        with open(os.path.join(dst, name), "w", newline="") as fh:
            csv.writer(fh).writerows(out)
        side["lag_sec_estimated"] = lag
        json.dump(side, open(os.path.join(dst, os.path.basename(sp)), "w"), indent=1)

        na = sum(1 for r in body if r[pi] == "ANOMALY")
        print(f"  {name}: {len(iv)} flaps, lag {lag:+.2f}s (agree {best_pct:.0f}%), "
              f"flap_down {nd}/{na} ({100*nd/na:.0f}% of anomaly), {len(hdr)+2} cols")
        done += 1
    print(f"\n  {done} marked -> {dst}" + (f"   ({skipped} skipped)" if skipped else ""))

if __name__ == "__main__":
    main()
