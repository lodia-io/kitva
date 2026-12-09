ARCH ?= $(shell docker version --format '{{.Server.Arch}}')

.PHONY: generate test image

generate:
	buf generate --path proto/kitva

test:
	KUBECONFIG=/nonexistent go test -count=1 -race ./...

image:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(ARCH) go build -trimpath -ldflags='-s -w' -o bin/kitva-linux ./cmd/kitva
	docker build -q -t kitva:dev .
