#!/bin/bash
# After aws-then.sh: the run of alive that Docker broke, then the lab on a DynamoDB table, with S3 Standard
# for what is too large for an item. Labels: dg is DynamoDB.
# usage: S3_BUCKET=<bucket> DYNAMODB_TABLE=<table> aws-dynamo.sh
cd "$(dirname "$0")" || exit 1
B=${S3_BUCKET:?} D=${DYNAMODB_TABLE:?}
until grep -q '^== done' .work/aws-then.log 2>/dev/null; do sleep 30; done
echo "== alive ag2 again $(date +%H:%M:%S)"
mv .work/alive-ag2.log .work/alive-ag2-first.log
S3_BUCKET=$B KITVA_IMAGE=kitva:dev python3 run.py alive ag2 > .work/alive-ag2.log 2>&1 || echo "   FAILED: see .work/alive-ag2.log"
pkill -f 'lab/prober.py' 2>/dev/null
echo "== build $(date +%H:%M:%S)"
{ (cd .. && CGO_ENABLED=0 /usr/local/go/bin/go build -o "bin/kitva-linux-$(/usr/local/go/bin/go env GOARCH)" ./cmd/kitva) && docker build -t kitva:dynamo ..; } > .work/build-dynamo.log 2>&1 ||
  { echo "   FAILED: see .work/build-dynamo.log"; exit 1; }
turn() {
  local label=$1 scenario
  for scenario in lost alive frozen silent planned branch latency cold; do
    echo "== $scenario $label (kitva:dynamo on DynamoDB) $(date +%H:%M:%S)"
    S3_BUCKET=$B DYNAMODB_TABLE=$D KITVA_IMAGE=kitva:dynamo python3 run.py "$scenario" "$label" > ".work/$scenario-$label.log" 2>&1 || echo "   FAILED: see .work/$scenario-$label.log"
    pkill -f 'lab/prober.py' 2>/dev/null
  done
}
turn dg1
turn dg2
echo "== sequences aws-dynamo $(date +%H:%M:%S)"
S3_BUCKET=$B DYNAMODB_TABLE=$D KITVA_IMAGE=kitva:dynamo ./sequences.sh > results/sequences-aws-dynamo.txt 2>&1
echo "== done $(date +%H:%M:%S)"
