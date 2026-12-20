#!/bin/bash
# Every scenario, one after another; each builds its lab from zero, and one that fails makes the script fail at its end.
# usage: run-all.sh <label>...
cd "$(dirname "$0")" || exit 1
mkdir -p .work results
failed=0
scenario() {
  local name=$1 label=$2
  echo "== $name $label $(date +%H:%M:%S)"
  python3 run.py "$name" "$label" > ".work/$name-$label.log" 2>&1 || { echo "   FAILED: see .work/$name-$label.log"; failed=1; }
  pkill -f 'lab/prober.py' 2>/dev/null
}
for label in "$@"; do
  for name in lost alive frozen silent planned fork copy latency cold; do scenario "$name" "$label"; done
done
WINDOW=240 scenario budget r1
WINDOW=240 ROWS=1 PEERINFO=1 scenario budget p1
echo "== done $(date +%H:%M:%S)"
exit $failed
