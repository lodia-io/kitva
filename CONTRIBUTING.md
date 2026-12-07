# Contributing to Kitva

Kitva is a draft; [`docs/decisions/`](docs/decisions/) says why it is built as it is.
A pull request that goes against a decision changes the decision's file first.

## Build and test

You need Go (the version in `go.mod`), [golangci-lint](https://golangci-lint.run/) v2.15.0, and [buf](https://buf.build/) to regenerate the protobuf code.

| command | does |
|---|---|
| `make test` | the unit tests under the race detector, the differential test against an embedded etcd among them |
| `make generate` | `internal/kitvapb` from `proto/kitva`; commit the result |
| `golangci-lint run` | the lint CI runs, with `.golangci.yml` |

Run Go tests with `KUBECONFIG` at a path that does not exist, as `make test` does.

## Docs

- Markdown uses one sentence per line.
- A claim about Kubernetes, etcd or a neighbour project carries a link to a primary source.

## Commits

Every commit is signed and signed off.
The `Signed-off-by` line certifies the [Developer Certificate of Origin](https://developercertificate.org/); `git commit -s` adds it.
