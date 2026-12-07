# Kitva is an Apache-2.0 project with the Go module go.kitva.io/kitva

Decided 2026-12-07.
Built; `go.mod`, `LICENSE` and `CONTRIBUTING.md` hold it.

## Decision

- **Name:** Kitva.
- **Home:** `github.com/lodia-io/kitva`, private until it has a README with numbers and a demo.
  Going public is the maintainer's call.
- **Go module:** `go.kitva.io/kitva`, a path of the project's own domain, so it stays when the repository moves; `go.kitva.io` is to serve the `go-import` page that points it at the repository once `kitva.io` is registered ([remote import paths](https://pkg.go.dev/cmd/go#hdr-Remote_import_paths)).
  Nothing needs it to resolve while the repository is private.
- **License:** Apache License 2.0.
  Contributions are accepted under the Developer Certificate of Origin: every commit is signed off, and signed.
- **A history that starts from a tree:** the first commit is a tree taken from a draft whose history tracked build output and the results of lab runs, so that history is not carried.

## Why

- A module path cannot change once code imports it; the repository path is not the project's to keep.
- Apache-2.0 carries a patent grant and is the license of Kubernetes and of etcd, whose API Kitva implements and whose API module and client it imports.

## Rejected

- The repository path as the module path: every import would change when the repository moves.
- MIT: no patent grant.
  AGPL: it keeps clouds from reselling Kitva as a service, and also keeps out part of the users it is for.

## Consequences

- `go.mod` carries `go 1.27` and a `toolchain` line at the latest patch of that minor, which CI's `setup-go` reads through `go-version-file`.

## Code

- `go.mod`, `LICENSE`, `CONTRIBUTING.md`.
