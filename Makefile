SHELL := bash

ARCH ?= $(shell docker version --format '{{.Server.Arch}}')
IMAGE = kitva:dev
CONFORMANCE_OUT = $(CURDIR)/work/conformance
CONFORMANCE_TEST = KUBECONFIG=/nonexistent go test -count=1 -v -tags conformance

# go test -run exits 0 when it matches no test, as it does once a build tag or the test's name drifts, so a target passes only when its log holds the test's own PASS line.
passed = grep -q '^--- PASS: $(1) ' work/$(2).log || { echo 'make: $(1) did not pass: work/$(2).log has no "--- PASS: $(1)" line' >&2; exit 1; }

build = CGO_ENABLED=0 GOOS=linux GOARCH=$(1) go build -trimpath -ldflags='-s -w' -o bin/kitva-linux-$(1) ./cmd/kitva

.PHONY: generate test image binaries storage storage-bump robustness simulation fork-simulation log-simulation mutants bench pod size conformance conformance-check conformance-cleanup

generate:
	buf generate --path proto/kitva

test:
	KUBECONFIG=/nonexistent go test -count=1 -race ./...

image:
	$(call build,$(ARCH))
	docker build -q --platform linux/$(ARCH) -t $(IMAGE) .

binaries:
	$(call build,amd64)
	$(call build,arm64)

storage:
	mkdir -p work
	set -o pipefail; cd test/storage && KUBECONFIG=/nonexistent go test -tags storage -run '^TestStorage$$' -timeout 25m -v 2>&1 | tee -i $(CURDIR)/work/storage.log
	$(call passed,TestStorage,storage)

storage-bump:
	cd test/storage && KUBECONFIG=/nonexistent go run ./bump $(if $(filter command line,$(origin VERSION)),$(VERSION))

KITVA_ROBUSTNESS_FOR ?= 30m
KITVA_ROBUSTNESS_TIMEOUT ?= 45m
RESULTS_DIR ?= work/robustness

robustness:
	mkdir -p work
	set -o pipefail; cd test/robustness && KUBECONFIG=/nonexistent KITVA_ROBUSTNESS_FOR=$(KITVA_ROBUSTNESS_FOR) RESULTS_DIR=$(abspath $(RESULTS_DIR)) go test -count=1 -run '^TestRobustness$$' -timeout $(KITVA_ROBUSTNESS_TIMEOUT) -v 2>&1 | tee -i $(CURDIR)/work/robustness.log
	$(call passed,TestRobustness,robustness)

KITVA_SIM_DEPTH ?= 2
KITVA_SIM_TIMEOUT ?= 10m

simulation:
	mkdir -p work
	set -o pipefail; KUBECONFIG=/nonexistent KITVA_SIM_DEPTH=$(KITVA_SIM_DEPTH) go test -count=1 -run '^TestTwoWriters$$' -timeout $(KITVA_SIM_TIMEOUT) -v ./internal/server 2>&1 | tee -i $(CURDIR)/work/simulation.log
	$(call passed,TestTwoWriters,simulation)

KITVA_FORK_SIM_TIMEOUT ?= 30m

fork-simulation:
	mkdir -p work
	set -o pipefail; KUBECONFIG=/nonexistent KITVA_SIM_DEPTH=$(KITVA_SIM_DEPTH) go test -count=1 -run '^TestAForkBesideItsSource$$' -timeout $(KITVA_FORK_SIM_TIMEOUT) -v ./internal/server 2>&1 | tee -i $(CURDIR)/work/fork-simulation.log
	$(call passed,TestAForkBesideItsSource,fork-simulation)

KITVA_LOG_SIM_HISTORIES ?= 2000
KITVA_LOG_SIM_TIMEOUT ?= 10m

log-simulation:
	mkdir -p work
	set -o pipefail; KUBECONFIG=/nonexistent KITVA_LOG_SIM_HISTORIES=$(KITVA_LOG_SIM_HISTORIES) go test -count=1 -run '^TestLogSimulation$$' -timeout $(KITVA_LOG_SIM_TIMEOUT) -v ./internal/journals/file 2>&1 | tee -i $(CURDIR)/work/log-simulation.log
	$(call passed,TestLogSimulation,log-simulation)

KITVA_MUTANTS_TIMEOUT ?= 25m

mutants:
	mkdir -p work
	set -o pipefail; KUBECONFIG=/nonexistent go test -tags mutants -count=1 -timeout $(KITVA_MUTANTS_TIMEOUT) -v ./test/mutants 2>&1 | tee -i $(CURDIR)/work/mutants.log
	$(call passed,TestMutants,mutants)

KITVA_BENCH ?= all
KITVA_BENCH_TIMEOUT ?= 25m
KITVA_BENCH_OUT ?= work/bench

bench:
	mkdir -p work
	set -o pipefail; cd test/bench && KUBECONFIG=/nonexistent KITVA_BENCH=$(KITVA_BENCH) KITVA_BENCH_OUT=$(abspath $(KITVA_BENCH_OUT)) go test -count=1 -run '^TestBench$$' -timeout $(KITVA_BENCH_TIMEOUT) -v 2>&1 | tee -i $(CURDIR)/work/bench.log
	$(call passed,TestBench,bench)

KITVA_POD_TIMEOUT ?= 60m

pod:
	$(call build,$(ARCH))
	mkdir -p work
	set -o pipefail; cd test/pod && KUBECONFIG=/nonexistent KITVA_POD_KITVA=$(CURDIR)/bin/kitva-linux-$(ARCH) KITVA_POD_ARCH=$(ARCH) go test -tags pod -count=1 -run '^TestPod$$' -timeout $(KITVA_POD_TIMEOUT) -v 2>&1 | tee -i $(CURDIR)/work/pod.log
	$(call passed,TestPod,pod)

KITVA_SIZE_TIMEOUT ?= 30m

size:
	$(call build,$(ARCH))
	mkdir -p work
	set -o pipefail; cd test/size && KUBECONFIG=/nonexistent KITVA_SIZE_KITVA=$(CURDIR)/bin/kitva-linux-$(ARCH) KITVA_SIZE_ARCH=$(ARCH) go test -tags size -count=1 -run '^TestSize$$' -timeout $(KITVA_SIZE_TIMEOUT) -v 2>&1 | tee -i $(CURDIR)/work/size.log
	$(call passed,TestSize,size)

conformance:
	mkdir -p $(CONFORMANCE_OUT)
	set -o pipefail; cd test/conformance && $(CONFORMANCE_TEST) -run '^TestConformance$$' -timeout 75m -artifacts -outputdir $(CONFORMANCE_OUT) 2>&1 | tee -i $(CURDIR)/work/conformance.log
	$(call passed,TestConformance,conformance)

# DIR, like storage-bump's VERSION, comes from make's command line only: an exported one must not fill it.
CHECK_DIR = $(if $(filter command line,$(origin DIR)),$(DIR))

conformance-check:
	@[ -n "$(CHECK_DIR)" ] || { echo "usage: make conformance-check DIR=<the artifacts of a run>"; exit 1; }
	mkdir -p work
	set -o pipefail; cd test/conformance && KITVA_CONFORMANCE_CHECK=$(abspath $(CHECK_DIR)) $(CONFORMANCE_TEST) -run '^TestCheck$$' 2>&1 | tee -i $(CURDIR)/work/conformance-check.log
	$(call passed,TestCheck,conformance-check)

conformance-cleanup:
	mkdir -p work
	set -o pipefail; cd test/conformance && KITVA_CONFORMANCE_CLEANUP=$(CONFORMANCE_OUT) $(CONFORMANCE_TEST) -run '^TestCleanup$$' 2>&1 | tee -i $(CURDIR)/work/conformance-cleanup.log
	$(call passed,TestCleanup,conformance-cleanup)
