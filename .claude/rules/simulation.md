---
paths:
  - "internal/sim/**"
  - "internal/server/twowriters_test.go"
---

# The simulation

What the simulation runs, its bound and its checks are in [docs/decisions/proving-it.md](../../docs/decisions/proving-it.md); a change to what it runs or checks changes that file in the same commit.

- The scheduler lets calls through in the fixed order (process slot, instance, operation, key, then arrival within the process), never in the order they arrive, so a schedule runs the same twice; `KITVA_SIM_TWICE=1` checks it.
- Every call of a process goes through its gate but the probe's own, under `<prefix>probe/`; a call the scenario makes around the gate is a step no schedule can depart at.
- A client or a reader of the scenario reaches a server only while its node's gRPC server is up, `n.serving`, as a client of Kitva does; the readers ask nothing else first, so the server alone decides whether its lock still lets it answer.
- The shared journal's checks are one set, `sim.Shared`, which the ledger's tests and the simulation both use; a rule checked on every call is added there.
- A new kind of departure comes with a test in `internal/sim` that makes it at a named step and checks its outcome, and the hand counts of `TestTheSearchRunsEveryScheduleWithinTheBoundOnce` change with it.
- The search keeps runs and never their children, so its memory does not grow with the schedules of the last depth.
- The scenario runs on the memory journal whatever `KITVA_TEST_JOURNAL` says, and its checks run after the heal on every schedule; none is skipped to fit the time.
- A change that makes the default schedule longer grows two departures as its square: time `GOMAXPROCS=2 make simulation` before it goes in.
