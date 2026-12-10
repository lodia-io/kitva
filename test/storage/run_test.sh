#!/usr/bin/env bash
# Tests of run.sh's checks: each is given what it must refuse, and says why.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$here/run.sh"
export KUBECONFIG=/nonexistent

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0

check() { # <ok|refused> <what> <part of the output, which a refusal prints on stderr> <function and arguments>
	local want=$1 what=$2 message=$3 out status=0
	shift 3
	out=$(bash -c 'source "$1"; shift; "$@"' bash "$here/run.sh" "$@" 2>&1) || status=$?
	if [ "$want" = ok ] && [ "$status" -eq 0 ] && grep -qF -- "$message" <<<"$out"; then
		echo "ok    $what"
	elif [ "$want" = refused ] && [ "$status" -ne 0 ] && grep -qF -- "$message" <<<"$out"; then
		echo "ok    $what"
	else
		echo "FAIL  $what: wanted $want, exit status $status, output:"
		echo "$out"
		failed=1
	fi
}

scenario() { # <name> <mode>: the fixture package run in a mode, saved as run.sh saves a package's run
	mkdir "$work/$1"
	(export FIXTURE=$2 && run_package fixture "$work/results.test" "$here/testdata/results" "$work/$1")
}

scenario2() { # <name> <first mode> <second mode>: two fixture packages run in modes, saved in one directory as run.sh saves a run
	mkdir "$work/$1"
	(export FIXTURE=$2 && run_package one "$work/results.test" "$here/testdata/results" "$work/$1")
	(export FIXTURE=$3 && run_package two "$work/results.test" "$here/testdata/results" "$work/$1")
}

derive() { # <name> <from>: a copy of a saved run to edit
	cp -R "$work/$2" "$work/$1"
}

check ok "upstream's file at its pin, swapped for kitva's" '' prepare "$here/apiserver" "$pinned_sha256"
check ok 'the swapped file in place' '' cmp "$here/testserver/test_server.go" "$here/apiserver/$swapped"
check refused "upstream's file under another hash" 'test_server.go changed' prepare "$work/unpinned" 0000000000000000000000000000000000000000000000000000000000000000
(
	cd "$here"
	go test -c -o "$work/results.test" ./testdata/results
	go test -c -tags start -o "$work/start.test" ./testdata/results
	go test -c -tags server -o "$work/server.test" ./testdata/results
	go test -c -ldflags=-s -o "$work/stripped.test" ./testdata/results
)
check ok 'kitva built' '' build_kitva "$work/kitva"
check ok 'kitva built with the race detector' '' bash -c 'go version -m "$1" | grep -qF -- "-race=true"' bash "$work/kitva"

symbol=go.kitva.io/kitva/test/storage/testdata/results.TestFirst
check ok 'a binary without the server' '' check_no_server "$work/results.test" "$symbol"
check refused 'a binary that holds embed.StartEtcd' 'holds etcd' check_no_server "$work/start.test" "$symbol"
check refused 'a binary that holds etcdserver.NewServer' 'holds etcd' check_no_server "$work/server.test" "$symbol"
check refused 'a binary stripped of its symbols' 'go tool nm' check_no_server "$work/stripped.test" "$symbol"
check refused 'a binary without the symbol asked for' 'lists no no.such.Symbol' check_no_server "$work/results.test" no.such.Symbol
printf 'not a binary' >"$work/text"
check refused 'a file that nm cannot read' 'go tool nm failed' check_no_server "$work/text" "$symbol"

printf 'upstream' >"$work/upstream.go"
pin=$(sha256_of "$work/upstream.go")
check ok 'the pinned upstream file' '' check_pin "$work/upstream.go" "$pin"
printf 'changed' >"$work/upstream.go"
check refused 'a changed upstream file' 'test_server.go changed' check_pin "$work/upstream.go" "$pin"

printf 'fixture 5\n' >"$work/tests.txt"
printf 'one 5\ntwo 5\n' >"$work/tests-two.txt"
printf 'two 5\n' >"$work/tests-second.txt"
printf 'one 5\ntwo 5\nthree 5\n' >"$work/tests-three.txt"
printf 'fixture TestSkips/skipped\n' >"$work/skips.txt"
printf 'fixture TestSkips/skipped\nfixture TestSkips/ran\n' >"$work/skips-and-ran.txt"
printf 'fixture TestLeaf/fails\n' >"$work/leaf.txt"
: >"$work/none.txt"

scenario pass ''
scenario leaf leaf
scenario parent parent
scenario crash crash
scenario skip-top skip-top
check ok 'a run with its one skip listed' '' check_results "$work/pass" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"
check ok 'a leaf listed as failing, and its parent failing with it' '' check_results "$work/leaf" "$work/skips.txt" "$work/leaf.txt" "$work/tests.txt"
check refused 'a failure that is not listed' 'TestLeaf/fails failed and is not expected to' check_results "$work/leaf" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"
check refused 'a listed failure that passes' 'TestLeaf/fails is expected to fail and did not' check_results "$work/pass" "$work/skips.txt" "$work/leaf.txt" "$work/tests.txt"
check refused 'a listed leaf whose parent fails by itself' 'TestLeaf failed with output of its own' check_results "$work/parent" "$work/skips.txt" "$work/leaf.txt" "$work/tests.txt"
check refused 'a skip that is not listed' 'TestSkips/skipped skipped and is not expected to' check_results "$work/pass" "$work/none.txt" "$work/none.txt" "$work/tests.txt"
check refused 'a listed skip that ran' 'TestSkips/ran is expected to skip and did not' check_results "$work/pass" "$work/skips-and-ran.txt" "$work/none.txt" "$work/tests.txt"
check refused 'a top-level test that skips' 'fixture TestLast skipped and is not expected to' check_results "$work/skip-top" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"
check refused 'a test that crashes the binary, and the tests after it' 'TestCrash has no result' check_results "$work/crash" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"

printf 'one TestSkips/skipped\ntwo TestSkips/skipped\n' >"$work/two-skips.txt"
scenario2 both '' ''
scenario2 exits-2 exit-2 ''
scenario2 partial partial ''
check ok 'two packages saved in one directory' '' check_results "$work/both" "$work/two-skips.txt" "$work/none.txt" "$work/tests-two.txt"
check refused 'a first package that exits 2 after all its results' "one's test binary crashed: exit status 2" check_results "$work/exits-2" "$work/two-skips.txt" "$work/none.txt" "$work/tests-two.txt"
check refused 'a first package that leaves tests without a result and exits 0' 'one TestLeaf has no result' check_results "$work/partial" "$work/two-skips.txt" "$work/none.txt" "$work/tests-two.txt"

main_over() { # <suite> <expected tests> <expected skips> <expected failures>: main, with the fixture suite in place of the real one
	local fixture=$1
	prepare() { :; }
	build_kitva() { :; }
	suite() { printf '%s\n' "$fixture"; }
	expected_tests=$2 expected_skips=$3 expected_failures=$4
	[ -z "${STUB_RUN_SUITE:-}" ] || run_suite() { :; }
	main
}
export -f main_over

suite="fixture ./testdata/results $here/testdata/results $symbol"
suite_two="one ./testdata/results $here/testdata/results $symbol
two ./testdata/results $here/testdata/results $symbol"
suite_dir=$here/apiserver/pkg
for p in storage/etcd3 storage/cacher storage/storagebackend/factory registry/generic/registry; do
	check ok "the suite names $p, as pinned" "k8s.io/apiserver/pkg/$p k8s.io/apiserver/pkg/$p $suite_dir/$p $swapped_symbol" suite
done
mkdir "$work/suite-ok" "$work/suite-holds" "$work/listing"
check ok 'a suite built and run' 'fixture: 5 tests' run_suite "$work/suite-ok" "$suite"
GOFLAGS=-tags=start check refused 'a suite whose test binary holds embed.StartEtcd' 'holds etcd' run_suite "$work/suite-holds" "$suite"
check ok 'the tests a suite lists' 'fixture 5' listing "$work/listing" "$suite"
check ok 'main over a fixture suite' '5 tests with results, 1 skipped, 0 failed, all as expected' main_over "$suite" 'fixture 5' 'fixture TestSkips/skipped' ''
check ok 'main over two fixture packages' '10 tests with results, 2 skipped, 0 failed, all as expected' main_over "$suite_two" 'one 5
two 5' 'one TestSkips/skipped
two TestSkips/skipped' ''
check refused 'main with a package of the pins left out of the suite' 'two did not run' main_over "$suite" 'fixture 5
two 5' 'fixture TestSkips/skipped' ''
check refused 'main with a package in the suite that the pins do not list' 'two ran and is not expected to' main_over "$suite_two" 'one 5' 'one TestSkips/skipped
two TestSkips/skipped' ''
check refused 'main with a package that lists fewer tests than pinned' 'fixture lists 5 tests, expected 6' main_over "$suite" 'fixture 6' 'fixture TestSkips/skipped' ''
check refused 'main with a package that lists more tests than pinned' 'fixture lists 5 tests, expected 4' main_over "$suite" 'fixture 4' 'fixture TestSkips/skipped' ''
STUB_RUN_SUITE=1 check refused 'main with run_suite that runs nothing' 'no test binary ran' main_over "$suite" 'fixture 5' 'fixture TestSkips/skipped' ''
FIXTURE=leaf check refused 'main with a failing package' 'TestLeaf/fails failed and is not expected to' main_over "$suite" 'fixture 5' 'fixture TestSkips/skipped' ''
GOFLAGS=-tags=start check refused 'main with a test binary that holds embed.StartEtcd' 'holds etcd' main_over "$suite" 'fixture 5' 'fixture TestSkips/skipped' ''

printf 'fixture 6\n' >"$work/tests-six.txt"
derive gone pass
printf 'fixture TestGone\n' >>"$work/gone/list.txt"
check refused 'a test left without a result' 'TestGone has no result' check_results "$work/gone" "$work/skips.txt" "$work/none.txt" "$work/tests-six.txt"
check refused 'a package that lists a test more than pinned' 'fixture lists 6 tests, expected 5' check_results "$work/gone" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"
derive crashed pass
echo 'fixture 2' >"$work/crashed/status.txt"
check refused 'a binary that exits 2 once every test has a result' "crashed: exit status 2" check_results "$work/crashed" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"
derive silent pass
echo 'fixture 1' >"$work/silent/status.txt"
check refused 'a binary that exits 1 with no test failed' 'exited 1 and no test failed' check_results "$work/silent" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"
derive empty pass
: >"$work/empty/list.txt"
check refused 'a binary that lists no tests' 'fixture lists 0 tests, expected 5' check_results "$work/empty" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"
derive fewer pass
sed -i.bak '/TestLast/d' "$work/fewer/list.txt"
check refused 'a package that lists fewer tests than pinned' 'fixture lists 4 tests, expected 5' check_results "$work/fewer" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"
check refused 'a pinned package that did not run' 'three did not run' check_results "$work/both" "$work/two-skips.txt" "$work/none.txt" "$work/tests-three.txt"
check refused 'a package that ran and is not pinned' 'one ran and is not expected to' check_results "$work/both" "$work/two-skips.txt" "$work/none.txt" "$work/tests-second.txt"
mkdir "$work/nothing"
check refused 'a run that left nothing' 'no test binary ran' check_results "$work/nothing" "$work/skips.txt" "$work/none.txt" "$work/tests.txt"
derive zero leaf
echo 'fixture 0' >"$work/zero/status.txt"
check refused 'a listed failure in a binary that exits 0' 'fixture exited 0 with 2 failed tests' check_results "$work/zero" "$work/skips.txt" "$work/leaf.txt" "$work/tests.txt"

[ "$failed" -eq 0 ]
