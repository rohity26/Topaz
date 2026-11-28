#!/usr/bin/env bash
# One-shot status for the Exp 4 collection, read entirely from the logs.
#
# Everything the run does is recorded, so a status answer never needs to poke at
# the live system: progress and per-window verdicts come from sweep_broker2.log,
# minute-by-minute stack health from health_broker_sweep2.log, bring-up detail
# from bringup_*.log, and per-window radio checks from the [check] lines.
D="$(cd "$(dirname "$0")/data_fs_plane" && pwd)"
SW="$D/sweep_broker2.log"
HE="$D/health_broker_sweep2.log"

echo "================ EXP 4 COLLECTION STATUS ================"
echo "now: $(date -u '+%F %H:%M:%S UTC')"

if ps -eo cmd --no-headers | grep -q "[r]un_broker_sweep2"; then
  echo "sweep: RUNNING"
else
  echo "sweep: NOT RUNNING"
fi
[ -f "$SW" ] || { echo "(no sweep log yet)"; exit 0; }
echo "started: $(head -1 "$SW" | sed 's/\[//;s/\].*//')"

echo
echo "---- files collected ----"
# Count only windows the sweep has CONFIRMED (an "OK (" line). A file on disk
# may still be mid-write, which would overstate progress and skew the ETA.
DONE=$(grep -c "OK  (" "$SW" 2>/dev/null || true); DONE=${DONE:-0}
TOT=0; EXPTOT=0
for n in 1 2 3 4; do
  case $n in 1) e=6;; 2) e=9;; 3) e=12;; 4) e=15;; esac
  c=$(ls "$D/test_csv_broker_1cu${n}du_11gb"/*.csv 2>/dev/null | wc -l)
  TOT=$((TOT+c)); EXPTOT=$((EXPTOT+e))
  printf "  cu%s : %2d/%-2d files on disk\n" "$n" "$c" "$e"
done
echo "  confirmed complete: $DONE/$EXPTOT   (files on disk: $TOT, newest may be mid-write)"

echo
echo "---- last 5 windows ----"
grep -E "OK  \(|aborting|NO FILE|bring-up FAILED" "$SW" | tail -5 | sed 's/^/  /'

echo
echo "---- current activity ----"
tail -1 "$SW" | sed 's/^/  /'

if [ -f "$HE" ]; then
  echo
  echo "---- stack health (last 3 min) ----"
  tail -3 "$HE" | sed 's/^/  /'
  BAD=$(grep -c "MISSING\|NO BROKER" "$HE" 2>/dev/null || true)
  echo "  health lines flagging a problem: ${BAD:-0}"
fi

echo
echo "---- radio content of most recent window ----"
grep "\[check\]" "$SW" | tail -1 | sed 's/^/  /'

echo
echo "---- problems seen so far ----"
P=$(grep -cE "aborting|NO FILE|FAILED TWICE" "$SW" 2>/dev/null || true)
echo "  aborts/failures in sweep log: ${P:-0}"
for f in "$D"/scrapper_br*du.log; do
  [ -f "$f" ] || continue
  n=$(grep -c "UE-CHECK] giving up" "$f" 2>/dev/null || true)
  [ "${n:-0}" -gt 0 ] && echo "  $(basename "$f"): ${n} UE-attach give-ups"
done

echo
if [ "$DONE" -gt 0 ] && [ "$DONE" -lt "$EXPTOT" ]; then
  S=$(head -1 "$SW" | sed 's/\[//;s/\].*//')
  SS=$(date -d "$S" +%s 2>/dev/null)
  NS=$(date +%s)
  if [ -n "$SS" ]; then
    EL=$((NS-SS)); PER=$((EL/DONE)); REM=$(((EXPTOT-DONE)*PER))
    printf "ETA: ~%dh%02dm remaining (%d min/window)\n" $((REM/3600)) $(((REM%3600)/60)) $((PER/60))
  fi
fi
echo "========================================================="
