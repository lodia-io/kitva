# Kitva is no dearer and no slower than etcd in what is its own, and a benchmark on every pull request holds it

Decided 2026-12-14.
Built; `test/bench` holds it, `make bench` runs it, the job `bench` of `ci.yml` runs it on every pull request and the job `bench-nightly` of `nightly-bench.yml` runs a longer one every night.

## Decision

- **The promise** is that Kitva costs no more and answers no slower than etcd in what is its own, the code above the journal.
  With no journal or a journal in memory it uses no more CPU for a put or a get, and serves no fewer puts and gets a second, than etcd with its fsync off; for a tenant's work it keeps no more resident memory, with no journal or on a directory, than etcd with its fsync; at rest it asks the journal for nothing but its lock.
  What the journal itself costs, its syncs on a directory and its requests to a bucket, is not this promise.
  A directory has a bound of its own, since there a put waits for the disk as etcd's does: one client on `file://` gets at least 0.75 of the puts a second that etcd gives it on the same disk.
- **etcd's own `benchmark` sends the load** of every workload but `tenant`, whose work the harness sends itself through `clientv3`, since `benchmark` has no such load; `benchmark` is built from the module proxy at v3.7.4 beside `etcd` itself, by the `tool` lines of `test/bench/go.mod`, and Kitva is built from the tree.
  All three are built as the image builds Kitva, `CGO_ENABLED=0 go build -trimpath -ldflags='-s -w'`.
  Each server is a process of its own on 127.0.0.1, fresh for each round, with its data in a temporary directory, and is stopped in order at the end of the round.
  A server that dies, or a load that fails by its exit or by one failed request in its report, fails the run with the server's log.
  etcd runs with `--quota-backend-bytes 8589934592`.
  The load is `put` with `--sequential-keys --key-space-size=<total> --val-size 1024`, and `range` of one key, linearizable.
- **The numbers come from one reader for both servers.**
  CPU seconds and resident memory are read with gopsutil from the operating system before and after each load, and Kitva's `kitva_journal_requests_total` from its `/metrics`.
  `benchmark --report-perfdash` writes only the 50th, 90th and 99th percentile of the latency to a file, and `--precise` prints the rate in full, so the rate is read from the `Requests/sec` line of the report, and a report that has an `Error distribution` fails the run, since `benchmark` exits 0 whatever failed.
- **The workloads.**

| name | servers | load |
|---|---|---|
| `software` | Kitva `-memory`; Kitva on `mem://`; etcd `--unsafe-no-fsync` | puts from 1 client, puts from 32 clients on 32 connections, gets from 1 client, gets from 32 on 32 |
| `disk` | Kitva on `file://`; etcd with its fsync | puts from 1 client, puts from 32 on 32, both directories on one filesystem |
| `tenant` | Kitva `-memory`; Kitva on `file://`; etcd with its fsync | a small cluster's work: about 700 keys of 4.1 MB, then 4,400 writes of 23 MB in all with a watch with `prev_kv` on each of 70 resources open, a compaction at the newest revision, and 10 s of rest |
| `rest` | Kitva on `mem://` | 2,000 puts, then nothing for 60 s, ten minutes at night, in one round |
| `crowd`, at night only | Kitva on `mem://`; etcd `--unsafe-no-fsync` | puts and gets from 1,000 clients on 100 connections |

  The tenant is generated from a fixed seed and never recorded, since a recording would hold a cluster's Secrets.
  It sends each write as `kube-apiserver` does, a transaction that compares the key's mod revision, with creates and deletes among them so that the number of keys ends where it began, and every watch must get the event of each write to its resource, at its key, its revision and its type, with the value written and, in `prev_kv`, the value before it, in the order written, none twice and none missing.
  The values are words of a small dictionary, so that they are text as objects are.
- **A run checks itself.**
  After the compaction of `tenant`, a read at the revision before it must answer `ErrCompacted`.
  After the gets, the key they read is read once through `clientv3` and must hold one value of the size the puts wrote, since `benchmark` does not look at what a get answers.
  A get that the server refuses, as with "no leader", is sent again by the client and counted once, so a refusal shows in gets a second and not as a failed request.
- **Noise is handled by rounds.**
  A workload runs in rounds, each round every server once, in an order that turns by one each round: three rounds on a pull request and five at night.
  A bound compares the medians of the rounds, never one round.
  A bound that is broken is measured again, the same workload over as many rounds more, and is broken only if the median of all the rounds breaks it too.
  A bound that held at the first rounds is not judged again.
  `rest` is a count and not a measurement: one request at rest is a fault, so its bounds hold in every round and are not measured again, and it runs one round, on a pull request and at night.
- **The bounds** are data in `test/bench/bounds.go`, each a workload, a server, a figure, a comparison and what it is held to, and a function that tests reach with made-up numbers evaluates them.
  A bound against etcd is held to a factor of etcd's median, and its printed name says the factor; so does one against another figure of its own server, when the factor is not 1.
  A bound that names a server with no figure, or a figure with no factor, is an error, as a misspelt one is.

| `software`, held to etcd's | `-memory` | `mem://` |
|---|---|---|
| CPU a put, 1 client | at most 0.75 | at most 0.85 |
| CPU a put, 32 clients | at most 0.65 | at most 1 |
| CPU a get, 1 client | at most 0.8 | at most 0.85 |
| CPU a get, 32 clients | at most 0.7 | at most 0.7 |
| puts a second, 1 client | at least 1.2 | at least 1.1 |
| puts a second, 32 clients | at least 1.4 | at least 1 |
| gets a second, 1 client | at least 1.1 | at least 1.1 |
| gets a second, 32 clients | at least 1.2 | at least 1.2 |

  `tenant`: resident memory after the writes, and 10 s after the compaction, for `-memory` and for `file://`, each at most 0.75 of etcd's; and 10 s after the compaction at most 2 of the same server's when empty.
  `rest`, for `mem://`: no journal request but a get; no more gets than one every `-lock-renew` and two over; exactly one append for each of the 2,000 puts.
  `disk`, for `file://`: puts a second from 1 client at least 0.75 of etcd's; from 32 clients they are only reported.
- **A report** is a Markdown table for each workload, the median and the lowest and highest round of each figure, etcd's beside it and the ratio, then its bounds, or the first line of the error it ended with; every round's raw figures, with the machine's core count, its operating system and the commit, are `work/bench/rounds.json`.
  When a workload ends, its table is printed to the test's log and appended to the job's step summary, and `work/bench/report.md` and `rounds.json` are written again, so that a run that ends in a timeout keeps what it measured.
  The commit is the pull request's head, which the workflow passes, since the runner checks out a merge of it, and `git rev-parse HEAD` otherwise.
- **`make bench` reads** `KITVA_BENCH`, `all` or workload names separated by commas; `KITVA_BENCH_NIGHTLY=1`, five rounds, ten minutes of rest and `crowd`; `KITVA_BENCH_ROUNDS`, the rounds of a workload that is measured, over three or five; `KITVA_BENCH_DIR`, where the servers' data lives, a temporary directory by default; `KITVA_BENCH_OUT`, where the report goes, `work/bench`; `KITVA_BENCH_COMMIT`, the commit the report names; and `KITVA_BENCH_TIMEOUT`, the timeout of `go test`, 25 minutes.
  The test also appends to the file `GITHUB_STEP_SUMMARY` names, when the runner sets one.
- **`kitva run -pprof`** serves `net/http/pprof` under `/debug/pprof/` on the `-admin` port, off by default as etcd's `--enable-pprof` is, so that a running Kitva can be profiled.

## Why

- **The other side is etcd, not the pull request's base.**
  The promise is "no dearer than etcd", and a bound against etcd cannot creep: a pull request that costs 3 % more passes against its base every time, and thirty of them double a figure.
  The cost is that a bound is as loose as the gap to etcd, which today is 1.1 to 2 times in CPU, less the quarter each bound leaves for another runner and for honest change; a bound is made tighter only by what the runner shows.
- **Memory after a compaction is held to the server's own when empty as well**, since etcd's stays at 122 to 130 MiB there and a Kitva that gave nothing back, at 72 and 74 MiB, was far under 0.75 of it.
  Memory is given back once a compaction has dropped 1 MiB ([watch and compaction](watch-and-compaction.md)), which brings the tenant to 1.6 to 1.8 times its own when empty; the bound stands at 2, about a tenth above the highest round.
- **How others do it.**
  [bbolt](https://github.com/etcd-io/bbolt/blob/main/.github/workflows/benchmark-template.yaml)'s workflow fails when the geometric mean of its benchmarks is more than 5 % off the base's, and its [script](https://github.com/etcd-io/bbolt/blob/main/scripts/compare_benchmarks.sh) runs all ten rounds of the pull request and then all ten of the base on one machine, and measures nothing again.
  [CockroachDB](https://github.com/cockroachdb/cockroach/blob/master/pkg/cmd/microbench-ci/config/pull-request-suite.yml)'s config has 15 iterations and a threshold for each metric, and `retries: 3`, which [its loop](https://github.com/cockroachdb/cockroach/blob/master/pkg/cmd/microbench-ci/run.go) takes as three attempts in all, two more than the first, each running the new and the old binary alternately, and a further one only while a metric keeps the same change.
  [etcd](https://github.com/kubernetes/test-infra/blob/master/config/jobs/etcd/etcd-benchmarks-periodic.yaml)'s job is a periodic that runs its `make bench-put` every 24 hours and tags the result for a performance dashboard.
  Kitva takes from them both sides on one machine in one job, several rounds of each, a threshold in the repository, and from CockroachDB alternating rounds and a second measurement before a failure.

## Consequences

- **The factors come from two runs on GitHub's runner**, a pull request's and a night's, on machines of different speed; most rounds of a run lie within 2 % of their median, and the furthest 14 % from it.
  Kitva's median over etcd's was

| figure | `-memory` | `mem://` |
|---|---|---|
| CPU a put, 1 client | 0.58, 0.51 | 0.69, 0.62 |
| CPU a put, 32 clients | 0.51, 0.50 | 0.89, 0.90 |
| CPU a get, 1 client | 0.61, 0.53 | 0.69, 0.56 |
| CPU a get, 32 clients | 0.55, 0.49 | 0.56, 0.49 |
| puts a second, 1 client | 1.49, 1.68 | 1.33, 1.47 |
| puts a second, 32 clients | 1.71, 1.75 | 1.10, 1.07 |
| gets a second, 1 client | 1.39, 1.52 | 1.34, 1.50 |
| gets a second, 32 clients | 1.52, 1.61 | 1.50, 1.63 |

  Each bound stands about a quarter from the worse of the two, for another runner and for honest change, but for two on `mem://` with 32 clients, puts a second and the CPU of a put, which stand at the promise itself, 7 and 10 % away; the second set of rounds is what keeps noise from failing a pull request there.
  Three runs on a Mac on 2026-12-19 gave, at the medians of their rounds,

| figure | `-memory` | `mem://` |
|---|---|---|
| CPU a put, 1 client | 0.52 to 0.58 | 0.64 to 0.71 |
| CPU a put, 32 clients | 0.60 to 0.64 | 0.72 to 0.75 |
| CPU a get, 1 client | 0.48 to 0.56 | 0.49 to 0.57 |
| CPU a get, 32 clients | 0.63 to 0.68 | 0.63 to 0.68 |
| puts a second, 1 client | 1.23 to 1.34 | 1.14 to 1.25 |
| puts a second, 32 clients | 1.69 to 1.77 | 1.47 to 1.51 |
| gets a second, 1 client | 1.18 to 1.33 | 1.25 to 1.34 |
| gets a second, 32 clients | 1.25 to 1.32 | 1.27 to 1.30 |

- **`tenant`** ends with Kitva, in two runs in a container of four processors on that Mac, at 0.56 and 0.58 of etcd's resident memory after the writes with `-memory` and at 0.69 and 0.71 on `file://`: 73 and 75 MiB, and 91 and 93, against 131 and 132.
  In the three runs on the Mac itself they were 0.62 to 0.63 and 0.73 to 0.75, 77 MiB and 90 to 93 against 124.
  Kitva's counts the garbage beside what lives, which Go collects once the heap has grown by 75 % ([watch and compaction](watch-and-compaction.md)).
  etcd's counts its database file where it is mapped, about 33 MiB.
  10 s after the compaction, in the container, `-memory` ends at 43 and 44 MiB and `file://` at 51 and 52, 0.31 to 0.38 of etcd's 136, and 1.6 to 1.8 times their own when empty, at 26 to 30 MiB.
- **`disk`** gives one client 1.34 and 1.36 of etcd's puts a second, and 32 clients 1.87 and 1.97, in two runs in a container of four CPUs on ext4.
  Before the entries of a log [shared a file](journals.md#the-log-on-a-directory) the same container gave 0.40 twice and 0.83 and 0.87, and GitHub's runner 0.58 and 0.63 and 1.09 and 1.05.
  On GitHub's runner a pull request's run and a night's give one client 1.21 and 1.13 of etcd's puts a second, and 32 clients 1.24 and 1.26, for 0.84 and 0.80 of etcd's CPU a put.
  The bound stands at the promise, 0.75, a third below the lower of the two.
- **`rest`** counts 2,000 appends for the 2,000 puts, 30 gets in 60 s where 32 are allowed, and no other request.
  A Kitva with a journal appends three more at its start, which the probe of the journal's contract and the first record of a term make, so the appends are counted from the end of the start to the last put.
- **The job takes 5 to 6 minutes and a night's run under 20**, 10 of them the rest.
  A broken bound doubles the rounds of its workload, so the test of the job `bench` is allowed 25 minutes and that of `bench-nightly` 45.
- A failed request fails the run, so a runner so loaded that etcd answers "request timed out" fails it as a broken server would; the run is then repeated whole.
- The Mac's own fsync, `F_FULLFSYNC`, makes `disk` take minutes there, and the figures of a Mac with other work on it vary by several times; the bounds are meant for the runner.
  On macOS the two bounds to a server's own memory when empty do not hold and are left out: what Go gives back still counts as resident there, 77 MiB for `-memory` and 90 to 94 for `file://` after the compaction as before it.

## Code

- `test/bench` — the harness; `bounds.go` holds the bounds, `workloads.go` the workloads, `rounds.go` the rounds and the second measurement, `report.go` the report; `make bench` in the `Makefile`; the job `bench` in `.github/workflows/ci.yml` and the job `bench-nightly` in `.github/workflows/nightly-bench.yml`.
- `cmd/kitva/main.go` — `-pprof`, with `cmd/kitva/main_test.go`.
