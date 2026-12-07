#!/bin/bash
# The lab on S3 and on RustFS on the same machine, in turns.
# Labels: ag is S3, vg is RustFS. usage: S3_BUCKET=<bucket> aws.sh
cd "$(dirname "$0")" || exit 1
mkdir -p .work results
B=${S3_BUCKET:?}
turn() {
  local image=$1 label=$2 bucket=$3 scenario
  for scenario in lost alive frozen silent planned branch latency cold; do
    echo "== $scenario $label ($image${bucket:+ on S3}) $(date +%H:%M:%S)"
    S3_BUCKET=$bucket KITVA_IMAGE=$image python3 run.py "$scenario" "$label" > ".work/$scenario-$label.log" 2>&1 || echo "   FAILED: see .work/$scenario-$label.log"
    pkill -f 'lab/prober.py' 2>/dev/null
  done
}
turn kitva:dev ag1 "$B"
turn kitva:dev ag2 "$B"
turn kitva:dev vg1 ""
echo "== budget $(date +%H:%M:%S)"
S3_BUCKET=$B WINDOW=240 python3 run.py budget agb > .work/budget-agb.log 2>&1 || echo "   FAILED: budget agb"
echo "== sequences $(date +%H:%M:%S)"
S3_BUCKET=$B KITVA_IMAGE=kitva:dev ./sequences.sh > results/sequences-aws.txt 2>&1
echo "== done $(date +%H:%M:%S)"
