#!/bin/bash
# After aws.sh: the lab on S3 Express One Zone, then twelve hours of a tenant at rest on S3 Standard.
# Labels: xg is Express, sg the soak. usage: S3_BUCKET=<bucket> XBUCKET=<directory bucket> aws-then.sh
cd "$(dirname "$0")" || exit 1
B=${S3_BUCKET:?} X=${XBUCKET:?}
until grep -q '^== done' .work/aws-run.log 2>/dev/null; do sleep 30; done
turn() {
  local image=$1 label=$2 scenario
  for scenario in lost alive frozen silent planned branch latency cold; do
    echo "== $scenario $label ($image on Express) $(date +%H:%M:%S)"
    S3_BUCKET=$X KITVA_IMAGE=$image python3 run.py "$scenario" "$label" > ".work/$scenario-$label.log" 2>&1 || echo "   FAILED: see .work/$scenario-$label.log"
    pkill -f 'lab/prober.py' 2>/dev/null
  done
}
turn kitva:aws xg1
turn kitva:aws xg2
echo "== budget xgb $(date +%H:%M:%S)"
S3_BUCKET=$X KITVA_IMAGE=kitva:aws WINDOW=240 ROWS=1 python3 run.py budget xgb > .work/budget-xgb.log 2>&1 || echo "   FAILED: budget xgb"
echo "== soak sg0, two minutes $(date +%H:%M:%S)"
S3_BUCKET=$B KITVA_IMAGE=kitva:aws WINDOW=120 python3 run.py soak sg0 > .work/soak-sg0.log 2>&1 || { echo "   FAILED: soak sg0"; exit 1; }
echo "== soak sg1 $(date +%H:%M:%S)"
S3_BUCKET=$B KITVA_IMAGE=kitva:aws WINDOW=${SOAK:-43200} python3 run.py soak sg1 > .work/soak-sg1.log 2>&1 || echo "   FAILED: soak sg1"
echo "== done $(date +%H:%M:%S)"
