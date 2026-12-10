#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
tests=0
broken=0

mkdir "$work/passing"
tar -xzf "$here/testdata/passing.tar.gz" -C "$work/passing"

edit() {
  local file=$1
  shift
  "$@" <"$file" >"$file.new"
  mv "$file.new" "$file"
}

first_spec() {
  local file=$1 program=$2
  edit "$file" awk "/status=\"passed\"/ && /name=\"\\[It\\] .*\\[Conformance\\]\"/ && !done { done = 1; $program } 1"
}

expect_pass() {
  local out
  tests=$((tests + 1))
  if out=$("$here/run.sh" check "$work/passing" 2>&1); then
    echo "ok: the artifacts of a passing run pass"
  else
    broken=$((broken + 1))
    echo "NOT OK: the artifacts of a passing run fail: $out"
  fi
}

expect_fail() {
  local name=$1 want=$2 plant=$3 dir out
  shift 3
  dir=$work/${name// /-}
  cp -R "$work/passing" "$dir"
  "$plant" "$dir" "$@"
  tests=$((tests + 1))
  if out=$("$here/run.sh" check "$dir" 2>&1); then
    broken=$((broken + 1))
    echo "NOT OK: $name: the checks passed"
  elif [[ $out != *"$want"* ]]; then
    broken=$((broken + 1))
    echo "NOT OK: $name: the checks failed, but not with \"$want\": $out"
  else
    echo "ok: $name"
  fi
}

append() { echo "$2" >>"$1/$3"; }
replace() { edit "$1/$2" sed "$3"; }
remove() { rm "$1/$2"; }
copy() { cp "$1/$2" "$1/$3"; }
empty_with_status() { : >"$1/$2"; echo "$3" >"$1/$2.exit"; }
status() { echo "$3" >"$1/$2"; }
second_etcd_server() { edit "$1/kube-apiserver.yaml" awk '{ print } /--etcd-servers=/ { sub(/--etcd-servers=.*/, "--etcd-servers=http://127.0.0.1:2379"); print }'; }
comma_etcd_server() { edit "$1/kube-apiserver.yaml" awk '/--etcd-servers=/ { $0 = $0 ",http://127.0.0.1:2379" } 1'; }
overrides_flag() { edit "$1/kube-apiserver.yaml" awk '{ print } /--etcd-servers=/ { sub(/--etcd-servers=.*/, "--etcd-servers-overrides=/events#http://127.0.0.1:2379"); print }'; }
other_etcd_server() { edit "$1/kube-apiserver.yaml" awk '/--etcd-servers=/ { sub(/--etcd-servers=.*/, "--etcd-servers=http://127.0.0.1:2379") } 1'; }
missing_spec() { first_spec "$1/junit_01.xml" 'next'; }
duplicate_spec() { first_spec "$1/junit_01.xml" 'print'; }
unlisted_spec() { first_spec "$1/junit_01.xml" 'sub(/\[Conformance\]"/, "[Conformance] unlisted\"")'; }
filtered_spec() { first_spec "$1/junit_01.xml" 'sub(/status="passed" time="[^"]*"><\/testcase>/, "status=\"skipped\" time=\"0\"><skipped message=\"skipped\" /></testcase>")'; }
aborted_spec() { first_spec "$1/junit_01.xml" 'sub(/status="passed"/, "status=\"aborted\"")'; }
skipped_spec() { first_spec "$1/junit_01.xml" 'sub(/status="passed" time="[^"]*"><\/testcase>/, "status=\"skipped\" time=\"0\"><skipped message=\"skipped - needs a feature\" /></testcase>")'; }
errored_spec() { first_spec "$1/junit_01.xml" 'sub(/status="passed" time="[^"]*"><\/testcase>/, "status=\"passed\" time=\"1\"><error message=\"boom\" type=\"Errored\" /></testcase>")'; }
failed_spec() { first_spec "$1/junit_01.xml" 'sub(/status="passed" time="[^"]*"><\/testcase>/, "status=\"failed\" time=\"1\"><failure message=\"boom\" type=\"Failed\" /></testcase>")'; }
counted_error() { edit "$1/junit_01.xml" awk '/<testsuites / && !done { done = 1; sub(/errors="0"/, "errors=\"1\"") } 1'; }
counted_failure() { edit "$1/junit_01.xml" awk '/<testsuites / && !done { done = 1; sub(/failures="0"/, "failures=\"1\"") } 1'; }
same_state() { status "$1" container-start.txt "$2"; status "$1" container-end.txt "$2"; }
only_other_codes() { edit "$1/metrics.txt" sed -E '/grpc_code="OK".*grpc_method="(Range|Txn)"/d; /grpc_code="Unavailable".*grpc_method="(Range|Txn)"/s/} .*$/} 5/'; }
other_series() {
  replace "$1" metrics.txt '/grpc_method="Range"/s/} .*$/} 0/'
  append "$1" 'grpc_client_handled_total{grpc_code="OK",grpc_method="Range",grpc_service="etcdserverpb.KV",grpc_type="unary"} 7' metrics.txt
}
no_service() { edit "$1/metrics.txt" sed -E '/grpc_method="(Range|Txn)"/s/grpc_service="etcdserverpb.KV"/grpc_service="etcdserverpb.Lease"/'; }
no_lock_take() { edit "$1/kitva.log" sed '/the lock is taken/d'; }

expect_pass

expect_fail "an etcd manifest" "manifest directory does not hold" append etcd.yaml manifests.txt
expect_fail "a missing manifest" "manifest directory does not hold" replace manifests.txt '/kube-scheduler/d'
expect_fail "a listing command that failed" "manifest directory was not listed" empty_with_status manifests.txt 2
expect_fail "a nodes listing that failed" "nodes' versions were not listed" empty_with_status nodes.txt 1
expect_fail "a node at another version" "nodes are not three" replace nodes.txt '1s/v1.37.0/v1.37.4/'
expect_fail "two nodes" "nodes are not three" replace nodes.txt '$d'
expect_fail "four nodes" "nodes are not three" append v1.37.0 nodes.txt
expect_fail "a manifest of kube-apiserver that was not saved" "was not saved" empty_with_status kube-apiserver.yaml 1
expect_fail "a copy of kube-apiserver's manifest that failed" "was not saved" status kube-apiserver.yaml.exit 1
expect_fail "a second --etcd-servers entry" "--etcd-servers is not" second_etcd_server
expect_fail "--etcd-servers with two addresses" "--etcd-servers is not" comma_etcd_server
expect_fail "--etcd-servers at another address" "--etcd-servers is not" other_etcd_server
expect_fail "an overrides flag" "kube-apiserver has --etcd-servers-overrides" overrides_flag
expect_fail "no --etcd-servers" "--etcd-servers is not" replace kube-apiserver.yaml '/--etcd-servers/d'

expect_fail "a warning in Kitva's log" "not slog's at INFO" append "time=2026-12-10T14:40:00.000Z level=WARN msg=\"x\"" kitva.log
expect_fail "an error in Kitva's log" "not slog's at INFO" append "time=2026-12-10T14:40:00.000Z level=ERROR msg=\"x\"" kitva.log
expect_fail "an error of grpc-go in Kitva's log" "not slog's at INFO" append "2026/12/10 14:40:00 ERROR: [transport] Closing: connection error" kitva.log
expect_fail "a panic of the admin server in Kitva's log" "not slog's at INFO" append "2026/12/10 14:40:00 http: panic serving 172.18.0.1:51234: runtime error: invalid memory address or nil pointer dereference" kitva.log
expect_fail "a warning with an attribute named level" "not slog's at INFO" append "time=2026-12-10T14:40:00.000Z level=WARN msg=\"x\" level=INFO more=1" kitva.log
expect_fail "a line of another logger that holds a slog line" "not slog's at INFO" append "2026/12/10 14:40:00 ERROR: [core] time=2026-12-10T14:40:00.000Z level=INFO msg=\"x\"" kitva.log
expect_fail "a second term" "exactly once at term 1" append "time=2026-12-10T14:40:00.000Z level=INFO msg=\"the lock is taken\" term=2 after=\"\" released=false" kitva.log
expect_fail "a lock taken at term 2" "exactly once at term 1" replace kitva.log '/the lock is taken/s/term=1 /term=2 /'
expect_fail "a lock taken at term 10" "exactly once at term 1" replace kitva.log '/the lock is taken/s/term=1 /term=10 /'
expect_fail "no take of the lock" "exactly once at term 1" no_lock_take
expect_fail "no log of Kitva" "kitva.log is missing" remove kitva.log
expect_fail "a restarted container" "restarted or stopped" replace container-end.txt 's/restarts=0/restarts=1/'
expect_fail "a container started again" "restarted or stopped" replace container-end.txt 's/started=.*/started=2026-12-10T16:00:00.000000000Z/'
expect_fail "a stopped container" "restarted or stopped" replace container-end.txt 's/running=true/running=false/'
expect_fail "a journal outside the volume" "journal is not file:///data" replace container-config.txt 's#file:///data#file:///tmp#'
expect_fail "a journal beside the volume's directory" "journal is not file:///data" replace container-config.txt 's#file:///data?#file:///data2?#'
expect_fail "a volume that is not mounted" "journal is not file:///data" replace container-config.txt 's#mounts=volume:/data #mounts= #'
expect_fail "a bind mount for the journal" "journal is not file:///data" replace container-config.txt 's#mounts=volume:#mounts=bind:#'
expect_fail "a second mount beside the journal's" "journal is not file:///data" replace container-config.txt 's#mounts=volume:/data #mounts=volume:/data volume:/tmp #'
expect_fail "a second mount before the journal's" "journal is not file:///data" replace container-config.txt 's#mounts=volume:/data #mounts=volume:/tmp volume:/data #'
expect_fail "no configuration of the container" "journal is not file:///data" remove container-config.txt
expect_fail "no state of the container" "did not run when it was started" remove container-start.txt
expect_fail "a container that did not run from its start" "did not run when it was started" same_state "running=false restarting=false restarts=0 exit=0 started=2026-12-10T17:47:23.868580011Z"
expect_fail "a container restarting from its start" "did not run when it was started" same_state "running=true restarting=true restarts=0 exit=0 started=2026-12-10T17:47:23.868580011Z"
expect_fail "a container restarted before its start state" "did not run when it was started" same_state "running=true restarting=false restarts=1 exit=0 started=2026-12-10T17:47:23.868580011Z"
expect_fail "a container with an exit code from its start" "did not run when it was started" same_state "running=true restarting=false restarts=0 exit=1 started=2026-12-10T17:47:23.868580011Z"
expect_fail "a state of the container with no start time" "did not run when it was started" same_state "running=true restarting=false restarts=0 exit=0 started="
expect_fail "a state of the container with more after its start time" "did not run when it was started" same_state "running=true restarting=false restarts=0 exit=0 started=2026-12-10T17:47:23.868580011Z more"
expect_fail "a state of the container with more before it" "did not run when it was started" same_state "more running=true restarting=false restarts=0 exit=0 started=2026-12-10T17:47:23.868580011Z"
expect_fail "no Range served" "no Range or no Txn" replace metrics.txt '/grpc_method="Range"/s/} .*$/} 0/'
expect_fail "no Txn served" "no Range or no Txn" replace metrics.txt '/grpc_method="Txn"/s/} .*$/} 0/'
expect_fail "no metrics" "no Range or no Txn" remove metrics.txt
expect_fail "Range and Txn calls that were not served OK" "no Range or no Txn" only_other_codes
expect_fail "Range and Txn calls of another service" "no Range or no Txn" no_service
expect_fail "Range calls of another series" "no Range or no Txn" other_series

expect_fail "a missing spec" "did not pass" missing_spec
expect_fail "a spec passed twice" "passed twice" duplicate_spec
expect_fail "a spec that is not on the list" "not on the list" unlisted_spec
expect_fail "a spec skipped at run time" "skipped at run time" skipped_spec
expect_fail "a spec of the list that did not run" "a conformance spec did not run" filtered_spec
expect_fail "a spec with another status" "specs: status aborted" aborted_spec
expect_fail "a failed spec" "specs: failed: " failed_spec
expect_fail "a failure counted in the report" "counts 1 failures" counted_failure
expect_fail "an error counted in the report" "0 failures and 1 errors" counted_error
expect_fail "an errored spec" "specs: failed: " errored_spec
expect_fail "a suite that did not succeed" "SuiteSucceeded" replace junit_01.xml 's/name="SuiteSucceeded" value="true"/name="SuiteSucceeded" value="false"/'
expect_fail "no JUnit report" "cannot be read" remove junit_01.xml
expect_fail "two JUnit reports" "expected one JUnit report" copy junit_01.xml junit_02.xml
expect_fail "ginkgo's last line is Test Suite Failed" "not ginkgo's" replace e2e.log 's/^Test Suite Passed$/Test Suite Failed/'
expect_fail "an e2e log cut short" "not ginkgo's" replace e2e.log '$d'
expect_fail "a failure in ginkgo's summary" "ginkgo's summary is not" replace e2e.log 's/| 0 Failed |/| 1 Failed |/'
expect_fail "ginkgo that ran fewer specs" "ginkgo ran" replace e2e.log 's/^Ran 462 of/Ran 461 of/'
expect_fail "no e2e log" "e2e.log is missing" remove e2e.log
expect_fail "another conformance list" "is not the file of" append '# changed' conformance.yaml
expect_fail "no conformance list" "is not the file of" remove conformance.yaml
expect_fail "hydrophone that exited 1" "did not exit 0" status hydrophone.exit 1
expect_fail "no exit of hydrophone" "did not exit 0" remove hydrophone.exit

tests=$((tests + 1))
if out=$("$here/run.sh" check "$work/none" 2>&1) || [[ $out != *"is not a directory"* ]]; then
  broken=$((broken + 1))
  echo "NOT OK: a directory that does not exist: $out"
else
  echo "ok: a directory that does not exist"
fi
mkdir "$work/empty"
tests=$((tests + 1))
if out=$("$here/run.sh" check "$work/empty" 2>&1); then
  broken=$((broken + 1))
  echo "NOT OK: an empty directory passed the checks"
else
  echo "ok: an empty directory"
fi

stubs=$work/stubs
mkdir "$stubs"
for tool in docker kind kubectl helm hydrophone make curl go python3; do
  ln -s "$here/testdata/stub" "$stubs/$tool"
  [ "$(PATH=$stubs:$PATH && command -v "$tool")" = "$stubs/$tool" ] || {
    echo "NOT OK: $tool does not resolve to its stub, so no run is started that could reach the real one"
    exit 1
  }
done
real_python3=$(command -v python3)
during='time=2026-12-10T18:10:00.000Z level=INFO msg="checkpoint written" index=12288 revision=12801 keys=950 bytes=870000'
case_dir=
case_during=
host=
run_kubeconfig=
pid=
exit_code=
problems=

begin() {
  case_dir=$work/run-${1// /-}
  host=${2:-$case_dir/host}
  mkdir -p "$case_dir" "$host"/{containers,volumes,images,clusters,networks}
  : >"$case_dir/calls"
}

# Starts run.sh in a process group of its own, so that a signal can reach it as a terminal's ^C does.
launch() {
  local vars=() var
  case_during=$during
  while [ "$1" != -- ]; do
    vars+=("$1")
    shift
  done
  shift
  for var in ${vars[@]+"${vars[@]}"}; do
    case $var in STUB_KITVA_LOG_DURING_HYDROPHONE=*) case_during=${var#*=} ;; esac
  done
  set -m
  env PATH="$stubs:$PATH" KUBECONFIG="$work/current-context" \
    STUB_LOG="$case_dir/calls" STUB_STATE="$host" STUB_ARTIFACTS="$work/passing" STUB_REAL_PYTHON3="$real_python3" \
    STUB_KITVA_LOG_DURING_HYDROPHONE="$during" \
    ${vars[@]+"${vars[@]}"} "$here/run.sh" --output "$case_dir/out" "$@" >"$case_dir/stdout" 2>&1 &
  pid=$!
  set +m
}

finish() {
  exit_code=0
  wait "$pid" 2>/dev/null || exit_code=$?
}

await() {
  local i
  for i in $(seq 600); do
    [ -e "$1" ] && return 0
    sleep 0.05
  done
  return 1
}

release() { : >"$case_dir/calls.release"; }

release_when_gone() {
  local i
  for i in $(seq 60); do
    kill -0 "$1" 2>/dev/null || break
    sleep 0.05
  done
  release
}

signal_group() { kill -"$1" -- "-$pid"; }
signal_script() { kill -"$1" "$pid"; }

must() {
  local what=$1
  shift
  "$@" || problems="$problems; $what"
}

verdict() {
  tests=$((tests + 1))
  if [ -z "$problems" ]; then
    echo "ok: $1"
  else
    broken=$((broken + 1))
    echo "NOT OK: $1:${problems#;}"
    { grep -v ' python3 ' "$case_dir/calls" || true; } | sed 's/^/    call: /'
    tail -n 5 "$case_dir/stdout" | sed 's/^/    out: /'
  fi
  problems=
}

called() { grep -Eq -- "^K=[^ ]* $1" "$case_dir/calls"; }
not_called() { ! called "$1"; }
only_expected() { ! grep -q '^UNEXPECTED ' "$case_dir/calls"; }
printed() { grep -qF -- "$1" "$case_dir/stdout"; }
pinned() { ! grep -qv '^K=/nonexistent ' "$case_dir/calls"; }
created() { sed -n 's/^K=[^ ]* kind create cluster --name \([^ ]*\) .*$/\1/p' "$case_dir/calls"; }
removed() { sed -n 's/^K=[^ ]* docker rm -f -v \(.*\)$/\1/p' "$case_dir/calls"; }
left() { find "$host" -type f -name "*$1*" | grep -q .; }

own_kubeconfig() {
  local line
  run_kubeconfig=
  while IFS= read -r line; do
    case $line in
      "K=/nonexistent kind create cluster "* | "K=/nonexistent kind delete cluster "* | "K=/nonexistent hydrophone "*) ;;
      *) continue ;;
    esac
    case $line in
      *" --kubeconfig /"*"/kubeconfig" | *" --kubeconfig /"*"/kubeconfig "*) ;;
      *) return 1 ;;
    esac
    line=${line#* --kubeconfig }
    line=${line%% *}
    [ -z "$run_kubeconfig" ] || [ "$run_kubeconfig" = "$line" ] || return 1
    run_kubeconfig=$line
  done <"$case_dir/calls"
  [ -n "$run_kubeconfig" ] && [ "$run_kubeconfig" != "$work/current-context" ]
}

removes_only() {
  local line
  while IFS= read -r line; do
    case $line in
      *" kitva-conformance-$1" | *" kitva:conformance-$1" | *" --name kitva-conformance-$1 "*) ;;
      *) return 1 ;;
    esac
  done < <(grep -E '^K=[^ ]* (docker (rm|rmi|volume rm) |kind delete )' "$case_dir/calls")
}

cleaned() {
  local name=$1 id=${1#kitva-conformance-}
  [ -n "$id" ] && [ "$id" != "$name" ] &&
    called "kind delete cluster --name $name --kubeconfig " &&
    called "docker rm -f -v $name\$" &&
    called "docker volume rm -f $name\$" &&
    called "docker rmi kitva:conformance-$id\$" &&
    removes_only "$id" && ! left "$id"
}

tested() { sed -n 's/^K=[^ ]* hydrophone-target \(.*\)$/\1/p' "$case_dir/calls"; }

kitva_log_served() {
  cat "$work/passing/kitva.log"
  ! called 'hydrophone-target ' || echo "$case_during"
}

saved_kitva_log() { kitva_log_served | cmp -s - "$case_dir/out/kitva.log"; }

saved_logs() {
  saved_kitva_log && [ -d "$case_dir/out/kind-logs" ] &&
    called "kind export logs $case_dir/out/kind-logs --name $1\$"
}

saved_logs_of_nothing() {
  grep -qF "No such container: $1" "$case_dir/out/kitva.log" && called "kind export logs $case_dir/out/kind-logs --name $1\$"
}

after_any_run() {
  local name=$1
  must "a command saw the current context, not /nonexistent" pinned
  must "a kind or hydrophone call did not carry the run's own kubeconfig" own_kubeconfig
  must "a command the run does not call was called" only_expected
  must "kubectl or helm was called" not_called '(kubectl|helm) '
  must "a network was removed" not_called 'docker network rm '
  must "something was pruned" not_called '.* prune'
  must "the cluster, container, volume or image was not removed by its name alone" cleaned "$name"
  must "the temporary directory was left" test ! -e "${run_kubeconfig%/*}"
}

begin "a passing run on stubs"
launch -- --parallel 3
finish
name=$(removed)
must "run.sh did not exit 0" test "$exit_code" -eq 0
must "the checks did not pass" printed "all checks of $case_dir/out passed"
must "hydrophone was not given --parallel 3" called "hydrophone --kubeconfig [^ ]+ --conformance --parallel 3 --output-dir $case_dir/out\$"
must "the kind network was not created" called 'docker network create '
must "the kind network was removed" test -e "$host/networks/kind"
must "no kind cluster was created" test "$(created)" = "$name"
must "logs were exported after a success" not_called 'kind export logs '
must "hydrophone did not test the run's own cluster" test "$(tested)" = "$name"
must "Kitva's log was not taken after hydrophone" saved_kitva_log
must "Kitva's metrics were not taken after hydrophone" cmp -s "$case_dir/out/metrics.txt" "$work/passing/metrics.txt"
after_any_run "$name"
verdict "a passing run on stubs"

expect_refusal() {
  local name=$1 want=$2
  shift 2
  begin "$name"
  launch "$@"
  finish
  must "run.sh exited 0" test "$exit_code" -ne 0
  must "it did not say \"$want\"" printed "$want"
  must "it made or removed something" not_called '(docker (run|rm|rmi|volume|network|logs|port|exec)|kind (create|delete|export)|make|curl|hydrophone) '
  must "the context was current" pinned
  must "a command the run does not call was called" only_expected
  verdict "a refusal: $name"
}

for missing in docker go make curl python3 yq kind hydrophone; do
  begin "a missing $missing"
  mkdir "$work/without-$missing"
  for tool in docker go make curl python3 kind hydrophone; do
    [ "$tool" = "$missing" ] || ln -s "$here/testdata/stub" "$work/without-$missing/$tool"
  done
  for tool in bash dirname yq; do
    [ "$tool" = "$missing" ] || ln -s "$(command -v "$tool")" "$work/without-$missing/$tool"
  done
  launch PATH="$work/without-$missing" --
  finish
  must "run.sh exited 0" test "$exit_code" -ne 0
  must "it did not say $missing is not installed" printed "$missing is not installed"
  must "a command was called" test ! -s "$case_dir/calls"
  verdict "a refusal: $missing is not installed"
done
expect_refusal "kind at another version" "kind is not" STUB_KIND_VERSION=v0.32.0 --
expect_refusal "hydrophone at another version" "hydrophone is not" STUB_HYDROPHONE_VERSION=v0.7.0 --
expect_refusal "docker that does not answer" "docker does not answer" STUB_DOCKER_INFO_EXIT=1 --
expect_refusal "a parallelism of 0" "is not a positive number" -- --parallel 0
expect_refusal "an unknown argument" "unknown argument" -- --nope
begin "an output directory that is not empty"
mkdir -p "$case_dir/out"
: >"$case_dir/out/kept"
launch --
finish
must "run.sh exited 0" test "$exit_code" -ne 0
must "it did not say the directory is not empty" printed "is not empty"
must "it made or removed something" not_called '(docker (run|rm|rmi|volume|network|logs|port|exec)|kind (create|delete|export)|make|curl|hydrophone) '
must "the directory's file is gone" test "$(ls "$case_dir/out")" = kept
verdict "a refusal: an output directory that is not empty"

expect_failure() {
  local name=$1 want=$2 logs=$3
  shift 3
  begin "$name"
  launch "$@"
  finish
  must "run.sh exited 0" test "$exit_code" -ne 0
  [ -z "$want" ] || must "it did not say \"$want\"" printed "$want"
  must "no cluster name was made" test -n "$(removed)"
  after_any_run "$(removed)"
  must "Kitva's log and kind's logs were not saved" "$logs" "$(removed)"
  verdict "a failure: $name"
}

expect_failure "a cluster that cannot be created" "" saved_logs STUB_KIND_CREATE_EXIT=1 --
expect_failure "hydrophone that exits 1" "hydrophone did not exit 0" saved_logs STUB_HYDROPHONE_EXIT=1 --
expect_failure "an image that cannot be built" "" saved_logs_of_nothing STUB_MAKE_EXIT=1 --
expect_failure "a warning in Kitva's log while hydrophone runs" "not slog's at INFO" saved_logs \
  'STUB_KITVA_LOG_DURING_HYDROPHONE=time=2026-12-10T18:10:00.000Z level=WARN msg="x"' --
expect_failure "Kitva restarting while hydrophone runs" "restarted or stopped" saved_logs STUB_RESTART_DURING_HYDROPHONE=1 --

# The signal reaches the script's group, as a terminal's ^C does, or the script alone, as the runner's SIGTERM does.
expect_interrupt() {
  local name=$1 held=$2 signal=$3 to=$4 helper=
  begin "$name"
  launch STUB_HOLD="$held" --
  must "run.sh did not reach $held" await "$case_dir/calls.holding"
  if [ "$to" = group ]; then
    signal_group "$signal"
  else
    signal_script "$signal"
    release_when_gone "$pid" &
    helper=$!
  fi
  finish
  [ -z "$helper" ] || wait "$helper"
  must "run.sh exited 0" test "$exit_code" -ne 0
  must "no cluster name was made" test -n "$(removed)"
  after_any_run "$(removed)"
  must "Kitva's log and kind's logs were not saved" saved_logs "$(removed)"
  verdict "an interrupt: $name"
}

expect_interrupt "SIGINT to the group while hydrophone runs" hydrophone INT group
expect_interrupt "SIGTERM to the script while hydrophone runs" hydrophone TERM script
expect_interrupt "SIGINT to the group during the checks" junit INT group
expect_interrupt "SIGTERM to the script during the checks" junit TERM script

begin "the first of two runs" "$work/shared-host"
: >"$host/networks/kind"
first=$case_dir
launch STUB_HOLD=hydrophone STUB_BARRIER="$work/barrier" --
first_pid=$pid
begin "the second of two runs" "$work/shared-host"
second=$case_dir
launch STUB_BARRIER="$work/barrier" --
case_dir=$first
must "the first run did not reach hydrophone" await "$first/calls.holding"
case_dir=$second
finish
second_name=$(removed)
case_dir=$first
pid=$first_pid
first_name=$(created)
must "the first run's cluster was not made" test -n "$first_name"
must "the runs have one name" test "$first_name" != "$second_name"
must "the second run did not exit 0" test "$exit_code" -eq 0
must "the second run removed something of the first" test -e "$host/clusters/$first_name" -a -e "$host/containers/$first_name" -a -e "$host/volumes/$first_name" -a -e "$host/images/kitva:conformance-${first_name#kitva-conformance-}"
must "the first run removed something before it was done" not_called 'docker rm '
release
finish
must "the first run did not exit 0" test "$exit_code" -eq 0
after_any_run "$first_name"
must "the first run's hydrophone did not test its own cluster" test "$(tested)" = "$first_name"
must "the first run did not make an end of it" printed "all checks of $first/out passed"
case_dir=$second
after_any_run "$second_name"
must "the second run's hydrophone did not test its own cluster" test "$(tested)" = "$second_name"
must "the second run did not make an end of it" printed "all checks of $second/out passed"
must "the Docker host holds more than the kind network" test "$(find "$host" -type f | wc -l | tr -d ' ')" -eq 1
verdict "two runs at once on one Docker host"

echo "$tests tests, $broken not ok"
[ "$broken" -eq 0 ]
