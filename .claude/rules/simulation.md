---
paths:
  - "internal/sim/**"
  - "internal/server/twowriters_test.go"
  - "internal/server/forksearch_test.go"
  - ".github/workflows/nightly-simulation.yml"
  - "internal/journals/file/**"
---

# The simulation

What the simulation runs, its bound and its checks are in [docs/decisions/proving-it.md](../../docs/decisions/proving-it.md); a change to what it runs or checks changes that file in the same commit.

- The scheduler lets calls through in the fixed order (process slot, instance, operation, key, then arrival within the process), never in the order they arrive, so a schedule runs the same twice; `KITVA_SIM_TWICE=1` checks it.
- Every call of a process goes through its gate but the probe's own, under `<prefix>probe/`; a call the scenario makes around the gate is a step no schedule can depart at.
- A question from one process to another goes through `Process.Ask`, a step too: the scheduler picks the process that the slot runs as it makes the step, since one that starts at the instant of the question may or may not be there yet.
- A call that comes to the gate with no deadline on its context fails the run, the probe's own too, and the ledger's tests fail the same way in their `wire`, so a new call of the journal gets a deadline before it can pass either.
- A client or a reader of the scenario reaches a server only while its node's gRPC server is up, `n.serving`, as a client of Kitva does; the readers ask nothing else first, so the server alone decides whether its lock still lets it answer.
  A client whose read is refused with "no leader" still writes, from the last write acknowledged to any client, and a write refused so counts as never made: no other write of the scenario comes under a lapsed lock.
- Timers due at one instant fire in a random order in a bubble: what the scenario does to a process otherwise than through a journal call, a stop or the end of the workload or of the run, comes at an instant no other timer falls on, as `simApart` and `simHealPace` make it; after a change to the scenario's timers `KITVA_SIM_TWICE=1 KITVA_SIM_DEPTH=2 KITVA_SIM_ALL=1` shows no pair differing.
  Calls sent at one instant with one deadline are cut at one instant too, so what Kitva does next for two of them has an order of its own; a stall ends on an instant that no timer falls on, some nanoseconds past the scenario's time for it.
  The holder has several calls out at once, and one timer holds the next retry of its read, a quarter of the period after one that failed: `simDeadline` is no multiple of that quarter, so that no call is cut at the instant when a retry is due, which the order of the two would send or put off.
- What must hold while a process serves is checked at every turn of the scheduler through `Run.Observe`, and no hook for it goes into production code.
- The bound after the heal counts from `Run.Heal` and covers what is in flight then, and the hand over's counts from the stop, both longer only where `Run.Dropped`; a check of what the heal left runs right after the first write that follows it, since later checkpoints and collections hide it, and again at the end.
- The default schedule's shape is checked at the heal, before the hand over adds a stop in order and a takeover of its own.
- A call or a return in the history is `w.now()`, the bubble's time with a count below it: by the time alone porcupine takes the operations of one instant as concurrent, and passes an answer followed at once by a stale read.
- A panic prints its schedule beside the goroutine in the traceback, as `{schedule: "16:fail,28:nth=3"}`, and not the trace: `KITVA_SIM_SCHEDULE` takes it as it stands.
- The shared journal's checks are one set, `sim.Shared`, which the ledger's tests and the simulation both use; a rule checked on every call is added there.
- A new kind of departure comes with a test in `internal/sim` that makes it at a named step and checks its outcome, and the hand counts of the tests of the search change with it; a check of the harness comes with a test that fails without it, `Explore`'s own in a child process.
- The search keeps runs and never their children, so its memory does not grow with the schedules of the last depth.
- `KITVA_SIM_PART=2/22` runs the second of twenty-two parts of a search, and what a part leaves out is decided in one place, where `explorer.take` makes the children of the default schedule: a change there keeps `TestThePartsOfASearchRunEachOfItsSchedulesOnce`, which compares the parts with the whole by their schedules' names.
- The scenario runs on the memory journal whatever `KITVA_TEST_JOURNAL` says, and its checks run after the heal on every schedule; none is skipped to fit the time.
- A change that makes the default schedule longer grows two departures as its square: time `GOMAXPROCS=2 make simulation` and `GOMAXPROCS=2 make fork-simulation` before it goes in, and move the floors of `TestTwoWriters` and `TestAForkBesideItsSource` with it, round figures below what the search counts, whose shares the smallest part of `nightly-simulation.yml` reaches too.
- `TestAForkBesideItsSource` runs on the same harness and the same `world` of a prefix as `TestTwoWriters`, with the fork as a process of its own, and all of the above holds for it.
  The source's first writes and checkpoint are made around the gate, so they are no steps; a fork that fails is no failure of the run, and what its message says of the child's prefix is what the run must find there.

# The simulation of the directory's log

`TestLogSimulation` (`internal/journals/file/sim_test.go`, on the disk of `simdisk_test.go`) runs the directory journal alone, and shares nothing with the simulation above.

- Everything of a history is drawn from its seed by one source, and one goroutine runs at a time between two system calls; `TestAHistoryRunsTheSameTwice` checks it, so an iteration over a map that reaches the disk or the source is sorted.
- Every system call of a log goes through `disk`, and a new one is added to `simDisk` with what a kill and a loss of power do to it; no hook for a test goes into `log.go`.
- A change to a rule of the log is tried by breaking the rule: the simulator or a test of its own must fail, and one that the simulator finds in fewer than one history of a hundred gets a test of its own.
- A failure that comes of the disk's model and not of the log is mended in the model only with what a kernel does, named in [docs/decisions/proving-it.md](../../docs/decisions/proving-it.md).
- `simEvents` lists what a run must have in it; a new kind of fault is added there.
