#!/bin/bash
# Every scenario, one after another; each builds its lab from zero. usage: run-all.sh <label>...
cd "$(dirname "$0")" || exit 1
mkdir -p .work results
for label in "$@"; do
  for scenario in lost alive frozen silent planned branch latency cold; do
    echo "== $scenario $label $(date +%H:%M:%S)"
    python3 run.py "$scenario" "$label" > ".work/$scenario-$label.log" 2>&1 || echo "   FAILED: see .work/$scenario-$label.log"
    pkill -f 'lab/prober.py' 2>/dev/null
  done
done
echo "== budget $(date +%H:%M:%S)"
WINDOW=240 python3 run.py budget r1 > .work/budget-r1.log 2>&1 || echo "   FAILED: budget"
WINDOW=240 ROWS=1 PEERINFO=1 python3 run.py budget p1 > .work/budget-p1.log 2>&1 || echo "   FAILED: budget p1"
echo "== done $(date +%H:%M:%S)"
