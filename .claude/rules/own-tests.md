---
paths:
  - "test/**"
  - "hack/conformance/**"
  - ".github/workflows/ci.yml"
  - ".github/workflows/robustness.yml"
  - ".github/workflows/conformance.yml"
---

# Upstream's suites

What each suite runs and why is in [docs/decisions/proving-it.md](../../docs/decisions/proving-it.md); a change to what a suite runs or checks changes that file in the same commit.

- Upstream's code runs as it is: the storage tests change only `testserver/test_server.go`, the robustness tests import etcd's packages unchanged, and the conformance run takes hydrophone's suite as it is.
- A version bump of the storage tests goes through `test/storage/run.sh bump`, never `go mod tidy`: it moves `go.mod`, and prints the hash of upstream's file and the number of tests each package lists when they changed, which change in `run.sh` in the same commit, with the swapped file ported; a bump of the conformance run changes `KUBERNETES_VERSION`, the node image's digest and the suite's hash together.
- A failure of the storage tests is fixed, or listed in `test/storage/run.sh` as expected only together with an item of `todo.md` naming its cause; the robustness tests and the conformance run list none, and a failure there is fixed.
- A way around upstream's harness is a workaround: a `// @todo` at its site saying what to undo, and an item in `todo.md`.
- The robustness and conformance workflows run at night, on demand, and on a pull request that changes them; never add a path of Kitva's own code to their triggers.
- Every container, volume, cluster and image tag the conformance run makes carries its run's id, and the run removes only what bears it; kind and hydrophone reach the cluster only through the run's own kubeconfig.
