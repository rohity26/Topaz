#!/usr/bin/env bash
# Status for the CU recovery sweep, read entirely from the logs.
D="$(cd "$(dirname "$0")/data_fs_plane" && pwd)"
# which collection to report on; matches OUT_PREFIX in run_cu_sweep.sh
P="${OUT_PREFIX:-$(ls -td "$D"/test_csv_cu_*du_11gb 2>/dev/null | head -1 | xargs -r basename | sed "s/_1cu[0-9]*du_11gb//")}"
P="${P:-test_csv_cu_recovery}"
echo "collection: $P"
SW="$D/sweep_cu_recovery.log"; HE="$D/health_cu_recovery.log"
echo "============ CU RECOVERY SWEEP STATUS ============"
echo "now: $(date -u '+%F %H:%M:%S UTC')"
if ps -eo cmd --no-headers | grep -q "[r]un_cu_sweep"; then echo "sweep: RUNNING"; else echo "sweep: NOT RUNNING"; fi
[ -f "$SW" ] || { echo "(no sweep log yet)"; exit 0; }
echo "started: $(head -2 "$SW" | tail -1 | sed 's/\[//;s/\].*//')"
echo
echo "---- files collected ----"
DONE=0
for n in 1 4 7 10; do
  c=$(ls "$D/${P}_1cu${n}du_11gb"/*.csv 2>/dev/null | wc -l)
  DONE=$((DONE+c)); printf "  1cu%-2sdu : %d/3 files\n" "$n" "$c"
done
echo "  total: $DONE/12"
echo
echo "---- last 6 log lines ----"
tail -6 "$SW" | sed 's/^/  /'
echo
echo "---- current phase (from the active scrapper log) ----"
L=$(ls -t "$D"/scrapper_cu_recovery_*.log 2>/dev/null | head -1)
[ -n "$L" ] && { echo "  $(basename "$L")"; grep -E "Progress:|\[Phase|VERIFY\]|RESIDUE\]|FAULT-DROP|PURGE\]" "$L" | tail -6 | sed 's/^/  /'; }
echo
echo "---- problems so far ----"
echo "  bring-up failures : $(grep -c 'bring-up FAILED' "$SW" 2>/dev/null || echo 0)"
echo "  incomplete topos  : $(grep -c 'INCOMPLETE' "$SW" 2>/dev/null || echo 0)"
echo "  FAULT-DROP (stress did not apply): $(cat "$D"/scrapper_cu_recovery_*.log 2>/dev/null | grep -c 'FAULT-DROP' || echo 0)"
echo "  RESIDUE warnings  : $(cat "$D"/scrapper_cu_recovery_*.log 2>/dev/null | grep -c 'RESIDUE\]' || echo 0)"
SWL="$D/stress_cu_recovery.log"
if [ -f "$SWL" ]; then
  echo
  echo "---- stress injection watcher ----"
  echo "  OOM kills          : $(grep -c 'OOM-KILL' "$SWL" 2>/dev/null || echo 0)"
  echo "  OOM pressure       : $(grep -c 'OOM-PRESSURE' "$SWL" 2>/dev/null || echo 0)"
  echo "  early exits        : $(grep -c 'EARLY-EXIT' "$SWL" 2>/dev/null || echo 0)"
  echo "  stresses completed : $(grep -c '^\[.*\] END ' "$SWL" 2>/dev/null || echo 0)"
  grep -E "OOM-KILL|EARLY-EXIT|CONTAINER-OOMKILLED" "$SWL" 2>/dev/null | tail -3 | sed 's/^/  /'
  echo "  last sample:"; grep -E "t\+[0-9]+s" "$SWL" 2>/dev/null | tail -2 | sed 's/^/    /'
fi
[ -f "$HE" ] && { echo; echo "---- stack health (last 3 min) ----"; tail -3 "$HE" | sed 's/^/  /'; echo "  WARN lines: $(grep -c WARN "$HE" 2>/dev/null || echo 0)"; }
if [ "$DONE" -gt 0 ] && [ "$DONE" -lt 12 ]; then
  S=$(head -2 "$SW"|tail -1|sed 's/\[//;s/\].*//'); SS=$(date -d "$S" +%s 2>/dev/null); NS=$(date +%s)
  [ -n "$SS" ] && { EL=$((NS-SS)); PER=$((EL/DONE)); REM=$(((12-DONE)*PER)); printf "\nETA: ~%dh%02dm remaining (%d min/window)\n" $((REM/3600)) $(((REM%3600)/60)) $((PER/60)); }
fi
echo "=================================================="
