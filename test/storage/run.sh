#!/usr/bin/env bash
# Runs Kubernetes' storage tests against Kitva: the etcd3, cacher, storagebackend/factory and registry/generic/registry packages of k8s.io/apiserver
# at the version of go.mod, unchanged but for the one file that starts an etcd, which testserver/test_server.go replaces.
#
#   run.sh              copies the module to apiserver/, swaps the file, builds and runs the tests, and checks what ran
#   run.sh bump <v>     moves go.mod and go.sum to k8s.io/apiserver <v> and prints the hash of its file to pin
#
# Sourced, it only defines its functions, which run_test.sh tests.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../.." && pwd)
module=k8s.io/apiserver
swapped=pkg/storage/etcd3/testserver/test_server.go
pinned_sha256=91e2e0546f2cf0f646bf98199850959e86d15f4c8b26397e7d47dd90d1a507ce
swapped_symbol=k8s.io/apiserver/pkg/storage/etcd3/testserver.RunEtcd
test_timeout=20m

# One "<import path> <test>" line each; a failure is listed here only together with an item of todo.md naming its cause.
expected_failures=''
# One "<import path> <top-level tests its binary lists>" line each: the packages the run must cover.
# bump prints the lines for a new version.
expected_tests='k8s.io/apiserver/pkg/storage/etcd3 70
k8s.io/apiserver/pkg/storage/cacher 135
k8s.io/apiserver/pkg/storage/storagebackend/factory 6
k8s.io/apiserver/pkg/registry/generic/registry 50'
# Cacher's shared suite marks these cases ignoreForWatchCache and skips them under the cacher whatever the backend.
expected_skips='k8s.io/apiserver/pkg/storage/cacher TestLists/ListFromCacheSnapshot=false/List/test_List_with_limit_at_resource_version_0
k8s.io/apiserver/pkg/storage/cacher TestLists/ListFromCacheSnapshot=false/List/test_List_with_limit_at_resource_version_0_match=NotOlderThan
k8s.io/apiserver/pkg/storage/cacher TestLists/ListFromCacheSnapshot=true/List/test_List_with_limit_at_resource_version_0
k8s.io/apiserver/pkg/storage/cacher TestLists/ListFromCacheSnapshot=true/List/test_List_with_limit_at_resource_version_0_match=NotOlderThan'

lines() { if [ -n "$1" ]; then printf '%s\n' "$1"; fi; }
sorted() { LC_ALL=C sort -u "$@"; }
count() { awk -v p="$1" '$1 == p { n++ } END { print n + 0 }' "$2"; } # the lines of a file that begin with p

sha256_of() {
	if command -v sha256sum >/dev/null; then
		sha256sum "$1" | cut -d' ' -f1
	else
		shasum -a 256 "$1" | cut -d' ' -f1
	fi
}

check_pin() { # <upstream's file> <the hash pinned>
	local sum
	sum=$(sha256_of "$1")
	if [ "$sum" != "$2" ]; then
		echo "upstream's test_server.go changed: sha256 $sum, pinned $2; port the change to testserver/test_server.go, then pin the hash" >&2
		return 1
	fi
}

fetch() { # <version> <directory>: the module from the cache, as upstream wrote it
	local dir
	dir=$(cd "$here" && go mod download -json "$module@$1" | jq -r .Dir)
	[ -d "$dir" ] || { echo "go mod download left no directory for $module@$1" >&2; return 1; }
	rm -rf "$2"
	cp -R "$dir" "$2"
	chmod -R u+w "$2"
}

prepare() { # <directory for the module's copy> <the hash pinned>
	local version
	version=$(go mod edit -json "$here/go.mod" | jq -r --arg m "$module" '.Require[] | select(.Path == $m) | .Version')
	fetch "$version" "$1"
	check_pin "$1/$swapped" "$2"
	cp "$here/testserver/test_server.go" "$1/$swapped"
}

build_kitva() { # <output>
	(cd "$root" && go build -race -o "$1" ./cmd/kitva)
}

check_no_server() { # <test binary> <a symbol every such binary holds, so that a binary nm shows nothing of is refused>
	local symbols found
	symbols=$(go tool nm "$1") || { echo "go tool nm failed on $1" >&2; return 1; }
	if ! awk -v s="$2" '$3 == s { found = 1 } END { exit !found }' <<<"$symbols"; then
		echo "go tool nm lists no $2 in $1, so it shows nothing of what the binary holds" >&2
		return 1
	fi
	found=$(grep -E 'embed\.StartEtcd|etcdserver\.NewServer' <<<"$symbols" || true)
	if [ -n "$found" ]; then
		echo "$1 holds etcd's server constructor, so a test may start an etcd that the swap does not reach:" >&2
		echo "$found" >&2
		return 1
	fi
}

list_tests() { # <test binary> <package directory>: the top-level tests the binary lists, benchmarks left out
	(cd "$2" && "$1" -test.list '.*') | awk '!/^Benchmark/'
}

# Appends to the directory's list.txt, events.json and status.txt.
run_package() { # <import path> <test binary> <package directory> <output directory>
	local pkg=$1 bin=$2 dir=$3 out=$4 status
	list_tests "$bin" "$dir" | awk -v pkg="$pkg" '{ print pkg, $0 }' >>"$out/list.txt"
	set +e
	(cd "$dir" && "$bin" -test.v=test2json -test.timeout="$test_timeout" 2>&1) | go tool test2json -p "$pkg" >>"$out/events.json"
	status=("${PIPESTATUS[@]}")
	set -e
	echo "$pkg ${status[0]}" >>"$out/status.txt"
	if [ "${status[1]}" -ne 0 ]; then
		echo "go tool test2json failed on $pkg" >&2
		return 1
	fi
}

check_results() { # <output directory> <file of expected skips> <file of expected failures> <file of expected tests>
	local out=$1 pkg status n name want
	local problems=$out/problems.txt
	[ -s "$out/status.txt" ] || { echo "no test binary ran" >&2; return 1; }
	: >"$problems"
	jq -r 'select(.Test != null and (.Action == "pass" or .Action == "fail" or .Action == "skip")) | "\(.Action) \(.Package) \(.Test)"' "$out/events.json" >"$out/results.txt"
	awk '$1 == "skip" { print $2, $3 }' "$out/results.txt" | sorted >"$out/skipped.txt"
	awk '$1 == "fail" { print $2, $3 }' "$out/results.txt" | sorted >"$out/failed.txt"
	awk '$3 !~ /\// { print $2, $3 }' "$out/results.txt" | sorted >"$out/resulted.txt"
	sorted "$out/list.txt" >"$out/listed.txt"
	sorted "$2" >"$out/expected-skips.txt"
	sorted "$3" >"$out/expected-failures.txt"
	sorted "$4" >"$out/expected-tests.txt"

	awk '{ print $1 }' "$out/status.txt" | sorted >"$out/ran.txt"
	awk '{ print $1 }' "$out/expected-tests.txt" | sorted >"$out/expected-packages.txt"
	LC_ALL=C comm -23 "$out/ran.txt" "$out/expected-packages.txt" | sed 's/$/ ran and is not expected to/' >>"$problems"
	LC_ALL=C comm -13 "$out/ran.txt" "$out/expected-packages.txt" | sed 's/$/ did not run/' >>"$problems"
	while read -r pkg want; do
		n=$(count "$pkg" "$out/list.txt")
		[ "$n" -eq "$want" ] || echo "$pkg lists $n tests, expected $want" >>"$problems"
	done <"$out/expected-tests.txt"
	while read -r pkg status; do
		n=$(count "$pkg" "$out/failed.txt")
		case $status in
		0) [ "$n" -eq 0 ] || echo "$pkg exited 0 with $n failed tests" >>"$problems" ;;
		1) [ "$n" -gt 0 ] || echo "$pkg exited 1 and no test failed" >>"$problems" ;;
		*) echo "$pkg's test binary crashed: exit status $status" >>"$problems" ;;
		esac
	done <"$out/status.txt"

	LC_ALL=C comm -23 "$out/listed.txt" "$out/resulted.txt" | sed 's/$/ has no result/' >>"$problems"
	LC_ALL=C comm -23 "$out/skipped.txt" "$out/expected-skips.txt" | sed 's/$/ skipped and is not expected to/' >>"$problems"
	LC_ALL=C comm -13 "$out/skipped.txt" "$out/expected-skips.txt" | sed 's/$/ is expected to skip and did not/' >>"$problems"
	LC_ALL=C comm -13 "$out/failed.txt" "$out/expected-failures.txt" | sed 's/$/ is expected to fail and did not/' >>"$problems"

	awk 'FILENAME == ARGV[1] { expected[$0]; next } { for (e in expected) if (index(e, $0 "/") == 1) { print; next } }' \
		"$out/expected-failures.txt" "$out/failed.txt" >"$out/ancestors.txt"
	sorted "$out/expected-failures.txt" "$out/ancestors.txt" >"$out/accepted.txt"
	LC_ALL=C comm -23 "$out/failed.txt" "$out/accepted.txt" >"$out/unexpected.txt"
	sed 's/$/ failed and is not expected to/' "$out/unexpected.txt" >>"$problems"
	while read -r pkg name; do
		if [ -n "$(jq -r --arg p "$pkg" --arg t "$name" 'select(.Action == "output" and .Package == $p and .Test == $t and .OutputType != "frame") | .Output' "$out/events.json")" ]; then
			echo "$pkg $name failed with output of its own beside an expected failure of its subtest" >>"$problems"
			echo "$pkg $name" >>"$out/unexpected.txt"
		fi
	done <"$out/ancestors.txt"

	if [ -s "$problems" ]; then
		cat "$problems" >&2
		while read -r pkg name; do
			echo "--- $pkg $name" >&2
			jq -r --arg p "$pkg" --arg t "$name" 'select(.Action == "output" and .Package == $p and .Test == $t) | .Output' "$out/events.json" | head -60 >&2 || true
		done <"$out/unexpected.txt"
		return 1
	fi
}

listing() { # <work directory> <suite>: "<import path> <tests its binary lists>" for each package
	local pkg target dir symbol
	while read -r pkg target dir symbol <&3; do
		(cd "$here" && go test -c -o "$1/${pkg##*/}.test" "$target")
		echo "$pkg $(list_tests "$1/${pkg##*/}.test" "$dir" | awk 'END { print NR }')"
	done 3<<<"$2"
}

bump() { # <version>
	local version=$1 sum counts
	cd "$here"
	go mod edit -dropreplace "$module"
	go get -t ./... "$module/pkg/storage/etcd3@$version" "$module/pkg/storage/cacher@$version" "$module/pkg/storage/storagebackend/factory@$version" "$module/pkg/registry/generic/registry@$version" ||
		{ go mod edit -replace "$module=./apiserver"; return 1; }
	go mod edit -replace "$module=./apiserver"
	fetch "$version" "$here/apiserver"
	sum=$(sha256_of "$here/apiserver/$swapped")
	if [ "$sum" = "$pinned_sha256" ]; then
		echo "$module $version: upstream's test_server.go is unchanged, so the pin holds"
	else
		echo "$module $version: upstream's test_server.go changed; port the change to testserver/test_server.go, then pin in run.sh:"
		echo "pinned_sha256=$sum"
	fi
	work=$(mktemp -d)
	trap 'rm -rf "$work"' EXIT
	counts=$(listing "$work" "$(suite)")
	if [ "$counts" = "$expected_tests" ]; then
		echo "$module $version: the packages list the tests pinned in run.sh"
	else
		echo "$module $version: the packages list other tests than run.sh pins; pin them:"
		printf "expected_tests='%s'\n" "$counts"
	fi
}

suite() { # a line for each package of expected_tests: <import path> <what go test -c builds> <its directory> <a symbol its test binary holds>
	local pkg tests
	while read -r pkg tests; do
		echo "$pkg $pkg $here/apiserver/${pkg#"$module"/} $swapped_symbol"
	done <<<"$expected_tests"
}

run_suite() { # <work directory> <suite>: builds the test binaries and runs them, saving what they did to <work directory>/out
	local work=$1 pkg target dir symbol name began=$SECONDS
	while read -r pkg target dir symbol <&3; do
		name=${pkg##*/}
		(cd "$here" && go test -c -o "$work/$name.test" "$target")
		check_no_server "$work/$name.test" "$symbol"
	done 3<<<"$2"
	echo "built in $((SECONDS - began)) s"

	mkdir "$work/out"
	while read -r pkg target dir symbol <&3; do
		name=${pkg##*/}
		began=$SECONDS
		run_package "$pkg" "$work/$name.test" "$dir" "$work/out"
		echo "$name: $(count "$pkg" "$work/out/list.txt") tests, $((SECONDS - began)) s"
	done 3<<<"$2"
}

main() {
	if [ "${1:-}" = bump ]; then
		bump "${2:?usage: run.sh bump <version>}"
		return
	fi
	work=$(mktemp -d)
	trap 'rm -rf "$work"' EXIT
	export KUBECONFIG=/nonexistent
	# The race detector's exit waits a second by default, once for every server a test starts.
	export GORACE=atexit_sleep_ms=0
	export KUBE_PANIC_WATCH_DECODE_ERROR=true

	prepare "$here/apiserver" "$pinned_sha256"
	build_kitva "$work/kitva"
	export KITVA_BINARY=$work/kitva
	run_suite "$work" "$(suite)"
	lines "$expected_skips" >"$work/expected-skips.txt"
	lines "$expected_failures" >"$work/expected-failures.txt"
	lines "$expected_tests" >"$work/expected-tests.txt"
	check_results "$work/out" "$work/expected-skips.txt" "$work/expected-failures.txt" "$work/expected-tests.txt"
	echo "$(awk 'END { print NR }' "$work/out/listed.txt") tests with results, $(awk 'END { print NR }' "$work/out/skipped.txt") skipped, $(awk 'END { print NR }' "$work/out/failed.txt") failed, all as expected"
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
	main "$@"
fi
