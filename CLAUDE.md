# CLAUDE.md

Kitva is an etcd v3 API server for Kubernetes whose state lives in a journal: a log of segments appended if absent, a lock replaced under its tag, and checkpoints, held in memory and kept in S3, S3 Express, DynamoDB, a directory, or a provider of its own on a Unix socket.
It is a draft, in Go, module `go.kitva.io/kitva`.

## Where truth lives

- `docs/decisions/` — one file per decision, in the format of the existing ones: what was decided, why, what follows.
  Read the relevant ones before changing the log, the lock, the watch or the checkpoint; a decision changes in its file, never around in code.
- `README.md` — what Kitva is and how to build, test and run it.

## Commands

- `make test` — the unit tests under the race detector, the differential test against an embedded etcd among them.
- `make generate` — `internal/kitvapb` and `journal/journalpb` from `proto/kitva` with `buf` and the `protoc-gen-go` and `protoc-gen-go-grpc` tools of `go.mod`; commit the result.
- `golangci-lint run` — the lint CI runs, configured by `.golangci.yml`.
- `make image` — the image `kitva:dev`; the lab in `lab/` runs it (`python3 lab/run.py lost r1`).

## Rules

- Go tests run with `KUBECONFIG` at a path that does not exist, as `make test` does; nothing in tests or the lab targets the current kube context.
- A new convention goes to `docs/decisions/` plus a `.claude/rules/<topic>.md`, not to this file.
- Every commit is signed off (`git commit -s`, DCO) and signed.
- Markdown uses one sentence per line; English everywhere in the repository.
