ARCH ?= $(shell docker version --format '{{.Server.Arch}}')
IMAGE = kitva:dev
CONFORMANCE_OUT = $(CURDIR)/work/conformance
CONFORMANCE_TEST = KUBECONFIG=/nonexistent go test -count=1 -v -tags conformance

build = CGO_ENABLED=0 GOOS=linux GOARCH=$(1) go build -trimpath -ldflags='-s -w' -o bin/kitva-linux-$(1) ./cmd/kitva

.PHONY: generate test image binaries storage storage-bump robustness conformance conformance-check conformance-cleanup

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
	cd test/storage && KUBECONFIG=/nonexistent go test -tags storage -run '^TestStorage$$' -timeout 25m -v

storage-bump:
	cd test/storage && KUBECONFIG=/nonexistent go run ./bump $(VERSION)

KITVA_ROBUSTNESS_FOR ?= 30m
RESULTS_DIR ?= work/robustness

robustness:
	cd test/robustness && KUBECONFIG=/nonexistent KITVA_ROBUSTNESS_FOR=$(KITVA_ROBUSTNESS_FOR) RESULTS_DIR=$(abspath $(RESULTS_DIR)) go test -count=1 -run '^TestRobustness$$' -timeout 45m -v

conformance:
	mkdir -p $(CONFORMANCE_OUT)
	cd test/conformance && $(CONFORMANCE_TEST) -run '^TestConformance$$' -timeout 75m -artifacts -outputdir $(CONFORMANCE_OUT)

conformance-check:
	@[ -n "$(DIR)" ] || { echo "usage: make conformance-check DIR=<the artifacts of a run>"; exit 1; }
	cd test/conformance && KITVA_CONFORMANCE_CHECK=$(abspath $(DIR)) $(CONFORMANCE_TEST) -run '^TestCheck$$'

conformance-cleanup:
	cd test/conformance && KITVA_CONFORMANCE_CLEANUP=$(CONFORMANCE_OUT) $(CONFORMANCE_TEST) -run '^TestCleanup$$'
