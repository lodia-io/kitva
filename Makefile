ARCH ?= $(shell docker version --format '{{.Server.Arch}}')
IMAGE = kitva:dev

build = CGO_ENABLED=0 GOOS=linux GOARCH=$(1) go build -trimpath -ldflags='-s -w' -o bin/kitva-linux-$(1) ./cmd/kitva

.PHONY: generate test image binaries storage storage-bump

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
