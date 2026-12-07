#!/bin/bash
# The five takeover sequences, on Kitva alone: no API server, no node. i and iii take over after a term that
# wrote nothing.
#   i    a writer stops in order, starts again, writes nothing and is killed; another node is started
#   ii   the same, with one write after the restart
#   iii  as i, but the writer is killed instead of stopped in order
#   iv   in the state iii leaves, a Kitva is started in the first one's place
#   v    after iv, one write, a kill, and the other node
# usage: sequences.sh > results/sequences-<label>.txt
cd "$(dirname "$0")" || exit 1
T=.work/bin/lltool

leads() { curl -s --max-time 2 "http://127.0.0.1:$1/metrics" 2>/dev/null | grep -q '^kitva_writer 1'; }

waitlead() {
  local start i
  start=$(python3 -c 'import time; print(time.time())')
  for i in $(seq 1 "$2"); do
    if leads "$1"; then
      python3 -c "import time; print('    leads after %.1f s' % (time.time() - $start))"
      return 0
    fi
    sleep 0.2
  done
  echo "    DOES NOT LEAD within $(($2 / 5)) s"
  return 1
}

said() { docker logs "sl-$1-ledger" 2>&1 | grep -E 'msg=writer|superseded' | tail -1 | cut -c1-200 | sed 's/^/    /'; }

fresh() {
  echo "== $1"
  ./lab.sh clean >/dev/null 2>&1
  ./lab.sh init >/dev/null 2>&1
  PREFIX=$2 ./lab.sh ledger-up a
  waitlead 27921 100
  $T fill 127.0.0.1:27920 50 100 4 /k >/dev/null
  echo "    50 writes; revision $($T rev 127.0.0.1:27920)"
}

again() {
  docker rm -f sl-a-ledger >/dev/null
  PREFIX=$1 ./lab.sh ledger-up a
  waitlead 27921 150
}

other() {
  ./lab.sh site-kill a
  PREFIX=$1 ./lab.sh ledger-up b
  waitlead 27931 "${2:-150}"
  said b
  echo "    revision $($T rev 127.0.0.1:27930)"
}

fresh 'i: stopped in order, started again, no write, killed; another node' d1
docker stop -t 10 sl-a-ledger >/dev/null
again d1
sleep 3
other d1

fresh 'ii: the same, with one write after the restart' d2
docker stop -t 10 sl-a-ledger >/dev/null
again d2
$T fill 127.0.0.1:27920 1 100 1 /after >/dev/null
sleep 3
other d2

fresh 'iii: killed, started again, no write, killed; another node' d3
again d3
sleep 3
other d3

echo "== iv: in the state iii leaves, a Kitva is started in the first one's place"
docker rm -f sl-b-ledger >/dev/null
PREFIX=d3 ./lab.sh ledger-up a
waitlead 27921 150
said a
echo "    revision $($T rev 127.0.0.1:27920)"

echo "== v: then one write, a kill, and the other node"
$T fill 127.0.0.1:27920 1 100 1 /after >/dev/null
other d3
./lab.sh clean >/dev/null 2>&1
