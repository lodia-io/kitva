#!/usr/bin/env bash
# Runs the example beside Kitva, as CI does: kitva journal test against two providers on one file, a provider
# restarted under a running kitva run, and Kitva's server suite on a provider's socket.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
# A socket's path is at most 104 bytes on macOS.
work=$(mktemp -d /tmp/jsq.XXXXXX)
admin=127.0.0.1:27951

finish() {
	for pid in $(jobs -p); do
		kill -TERM "$pid" 2>/dev/null || true
	done
	wait || true
	rm -rf "$work"
}
trap finish EXIT

began=$SECONDS
took() {
	echo "--- $1: $((SECONDS - began)) s"
	began=$SECONDS
}

# provide starts a provider on the socket $work/<name>.sock, keeps its pid in $<name>, and waits until it listens.
provide() {
	"$work/journal-sqlite" -file "$work/journal.db" -socket "$work/$1.sock" 2>>"$work/$1.log" &
	eval "$1=$!"
	for _ in $(seq 300); do
		[ -S "$work/$1.sock" ] && return
		kill -0 "${!1}" 2>/dev/null || break
		sleep 0.1
	done
	cat "$work/$1.log" >&2
	return 1
}

# ready waits until kitva run is the writer and writes a checkpoint through its provider.
ready() {
	for _ in $(seq 300); do
		if curl -fs "http://$admin/readyz" >/dev/null && curl -fs -X POST "http://$admin/checkpoint"; then
			return
		fi
		kill -0 "$kitva" 2>/dev/null || break
		sleep 0.1
	done
	cat "$work/kitva.log" >&2
	return 1
}

(cd "$root" && go build -o "$work/kitva" ./cmd/kitva)
(cd "$here" && go build -o "$work/journal-sqlite" .)
took "build"

provide a
provide b
"$work/kitva" journal test -journal "unix://$work/a.sock?prefix=jt/" -journal "unix://$work/b.sock?prefix=jt/"
took "kitva journal test on two providers"

"$work/kitva" run -journal "unix://$work/a.sock?prefix=run/" -listen 127.0.0.1:27950 -admin "$admin" 2>"$work/kitva.log" &
kitva=$!
ready
kill -TERM "$a"
wait "$a"
# Longer than kitva run's renewal period of 2 s and shorter than its lock's 6 s, so a renewal meets no provider.
sleep 3
provide a
ready
kill -TERM "$kitva"
wait "$kitva"
took "a provider restarted under kitva run"

failed=0
for i in 1 2 3 4 5; do
	(cd "$root" && KUBECONFIG=/nonexistent KITVA_TEST_SCALE=4 KITVA_TEST_LOCKTIMES="$work/locktimes" KITVA_TEST_JOURNAL="unix://$work/a.sock?prefix=suite$i/" go test -count=1 -race ./internal/server/) || failed=1
	sed "s/^/run $i: /" "$work/locktimes" | head -6
done
[ "$failed" = 0 ]
took "the server's suite on a provider"
