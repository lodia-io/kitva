---
paths:
  - "test/**"
  - ".github/workflows/ci.yml"
  - ".github/workflows/nightly-robustness.yml"
  - ".github/workflows/nightly-conformance.yml"
  - "Makefile"
---

# Upstream's suites

What each suite runs and why is in [docs/decisions/proving-it.md](../../docs/decisions/proving-it.md); a change to what a suite runs or checks changes that file in the same commit.

- Upstream's code runs as it is: the storage tests change only `testserver/test_server.go`, the robustness tests import etcd's packages unchanged, and the conformance run takes hydrophone's suite as it is.
- A version bump of the storage tests goes through `make storage-bump VERSION=<version>`, never `go mod tidy`: it moves `go.mod`, and prints the hash of upstream's file and the number of tests each package lists when they changed, which change in `test/storage/pins.go` in the same commit, with the swapped file ported; a bump of the conformance run moves kind in `test/conformance/go.mod`, `kubernetesVersion` to the tag of kind's default node image, which a unit test requires, and the list's SHA-256 together.
- No suite lists a failure as expected: a failure of the storage tests, the robustness tests or the conformance run is fixed.
- A way around upstream's harness is a workaround: a `// @todo` at its site saying what to undo, and an item in `todo.md`.
- The robustness and conformance workflows run on demand and on a pull request that changes them or the Makefile, and at night once the repository is public; never add a path of Kitva's own code to their triggers.
- Every container, volume, cluster and image tag the conformance run makes carries its run's id, 8 hex digits, in its name, the container and the volume also in the label `io.kitva.conformance.run`; the run writes its process id to `run-pid` and then the id to `run-id` among its artifacts before it makes anything, and a cleanup removes only what bears the id of a run whose process has ended or that recorded none, leaving a run whose recorded process lives, a reused process id included, and signalling no process.
- Every command the conformance harness runs sees `KUBECONFIG=/nonexistent`, set in `TestMain`: kind and hydrophone reach the cluster only through the run's own kubeconfig, a file in the test's temporary directory, passed as `--kubeconfig`.
