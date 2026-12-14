# Kitva is no dearer and no slower than etcd in what is its own, and a benchmark on every pull request holds it

Decided 2026-12-14.
Built; `test/bench` holds it, `make bench` runs it, the job `bench` of `ci.yml` runs it on every pull request and `nightly-bench.yml` runs a longer one every night.

## Decision

- **The promise** is that Kitva costs no more and answers no slower than etcd in what is its own, the code above the journal.
  With no journal or a journal in memory it uses no more CPU for a put or a get and no more resident memory for a tenant's work, and serves no fewer puts a second, than etcd with its fsync off; at rest it asks the journal for nothing but its lock.
  What the journal itself costs, its syncs on a directory and its requests to a bucket, is not this promise, and the `disk` workload only reports it.
- **etcd's own `benchmark` sends the load**, built from the module proxy at v3.7.4 beside `etcd` itself, by the `tool` lines of `test/bench/go.mod`, and Kitva is built from the tree.
  All three are built as the image builds Kitva, `CGO_ENABLED=0 go build -trimpath -ldflags='-s -w'`.
  Each server is a process of its own on 127.0.0.1, fresh for each round, with its data in a temporary directory, which `KITVA_BENCH_DIR` may name, and is stopped in order at the end of the round.
  A server that dies, or a load with one failed request, fails the run with the server's log.
  etcd runs with `--quota-backend-bytes 8589934592`.
  The load is `put` with `--sequential-keys --key-space-size=<total> --val-size 1024`, and `range` of one key, linearizable.
- **The numbers come from one reader for both servers.**
  CPU seconds and resident memory are read with gopsutil from the operating system before and after each load, and Kitva's `kitva_bucket_requests_total` from its `/metrics`.
  `benchmark --report-perfdash` writes only the 50th, 90th and 99th percentile of the latency to a file, and `--precise` prints the rate in full, so the rate is read from the `Requests/sec` line of the report, and a report that has an `Error distribution` fails the run, since `benchmark` exits 0 whatever failed.
- **The workloads.**

| name | servers | load |
|---|---|---|
| `software` | Kitva `-memory`; Kitva on `mem://`; etcd `--unsafe-no-fsync` | puts from 1 client, puts from 32 clients on 32 connections, gets from 1 client, gets from 32 on 32 |
| `disk` | Kitva on `file://`; etcd with its fsync | puts from 1 client, puts from 32 on 32, both directories on one filesystem |
| `tenant` | Kitva `-memory`; Kitva on `file://`; etcd with its fsync | a small cluster's work: about 700 keys of 4.1 MB, then 4,400 writes of 23 MB in all with a watch with `prev_kv` on each of 70 resources open, a compaction at the newest revision, and 10 s of rest |
| `rest` | Kitva on `mem://` | 2,000 puts, then nothing for 60 s, ten minutes at night |
| `crowd`, at night only | Kitva on `mem://`; etcd `--unsafe-no-fsync` | puts and gets from 1,000 clients on 100 connections |

  The tenant is generated from a fixed seed and never recorded, since a recording would hold a cluster's Secrets.
  It sends each write as `kube-apiserver` does, a transaction that compares the key's mod revision, with creates and deletes among them so that the number of keys ends where it began, and every watch must get every event of its resource.
  The values are words of a small dictionary, so that they are text as objects are.
- **Noise is handled by rounds.**
  A workload runs in rounds, each round every server once, in an order that turns by one each round: three rounds on a pull request and five at night (`KITVA_BENCH_ROUNDS`).
  A bound compares the medians of the rounds, never one round.
  A bound that is broken is measured again, the same workload over as many rounds more, and is broken only if the median of all the rounds breaks it too.
  A bound that held at the first rounds is not judged again.
- **The bounds** are data in `test/bench/bounds.go`, each a workload, a server, a figure, a comparison and what it is held against, and a function that tests reach with made-up numbers evaluates them.

| workload | server | figure | held to |
|---|---|---|---|
| `software` | `-memory` and `mem://`, each | the server's CPU a put from 1 client, a put from 32 clients, a get from 32 clients | at most etcd's |
| `software` | `-memory` and `mem://`, each | puts a second from 1 client and from 32 clients | at least etcd's |
| `tenant` | `-memory` and `file://`, each | resident memory after the writes, and 10 s after the compaction | at most etcd's |
| `rest` | `mem://` | journal requests but gets | none |
| `rest` | `mem://` | gets | at most one every `-lock-renew` and two over |
| `rest` | `mem://` | appends | exactly one for each of the 2,000 puts |

  The `disk` workload has no bound yet: the journal on a directory syncs the staged file and then the directory for each commit, and the bound comes when it pays fewer.
- **A report** is a Markdown table for each workload, the median and the lowest and highest round of each figure, etcd's beside it and the ratio, printed to the test's log, written to `work/bench/report.md` and appended to `$GITHUB_STEP_SUMMARY`; every round's raw figures, with the machine's core count, its operating system and the commit, are `work/bench/rounds.json`.
- **`kitva run -pprof`** serves `net/http/pprof` under `/debug/pprof/` on the `-admin` port, off by default as etcd's `--enable-pprof` is, so that a running Kitva can be profiled.

## Why

- **The other side is etcd, not the pull request's base.**
  The promise is "no dearer than etcd", and a bound against etcd cannot creep: a pull request that costs 3 % more passes against its base every time, and thirty of them double a figure.
  The cost is that a bound is as loose as the gap to etcd, which today is 2 to 4 times in CPU; the bounds are tightened from the runner's measured noise, not from a guess.
- **How others do it.**
  [bbolt](https://github.com/etcd-io/bbolt/blob/main/.github/workflows/benchmark-template.yaml) runs base and head on one runner, ten times each, and fails past 5 %.
  [CockroachDB](https://github.com/cockroachdb/cockroach/blob/master/pkg/cmd/microbench-ci/config/pull-request-suite.yml) runs 15 times, retries three times before a regression counts, and has a threshold for each metric.
  [etcd](https://github.com/kubernetes/test-infra/blob/master/config/jobs/etcd/etcd-benchmarks-periodic.yaml) charts its own benchmark daily and gates nothing.
  What they share, and Kitva takes, is both sides on one machine in one job, several alternating runs, a threshold in the repository, and a second measurement before a failure.

## Consequences

- **Measured on 2026-12-14, in a container of four CPUs on a Mac**, which is what a runner has, six runs of `software` of three rounds each, the ratio being Kitva's median over etcd's:

| figure | `-memory` | `mem://` |
|---|---|---|
| CPU a put, 1 client | 0.52 to 0.75 | 0.62 to 0.82 |
| CPU a put, 32 clients | 0.42 to 0.51 | 0.63 to 0.94 |
| CPU a get, 32 clients | 0.40 to 0.56 | 0.40 to 0.47 |
| puts a second, 1 client | 1.06 to 2.55 | 1.19 to 2.19 |
| puts a second, 32 clients | 1.83 to 2.24 | 1.20 to 1.72 |

  The tightest is the CPU of a put from 32 clients on `mem://`, 0.94 of etcd's in the worst run, where the second set of rounds is what keeps noise from failing a pull request.
  A bound is made tighter only by what these runs show on the runner.
- **`tenant`** ends with Kitva at 75 MiB after the writes and etcd at 123, and after the compaction Kitva is still at 75 and etcd is at 128.
  Kitva on `file://` uses 0.99 s of CPU for the writes and etcd 0.77 s, where `-memory` uses 0.27 s; no bound holds that figure, since it is the journal's.
- **`disk`** is where Kitva is behind: 1,258 puts a second from one client against etcd's 3,707, and 18,478 against 21,343 from 32, on Linux in a container.
- **`rest`** counts 2,000 appends for the 2,000 puts, 30 gets in 60 s where 32 are allowed, and no other request.
  A Kitva with a journal appends three more at its start, which the probe of the journal's contract and the first record of a term make, so the appends are counted from the end of the start to the last put.
- **A run of the job takes about 7 minutes in that container with the caches empty**: 50 s for the module's own tests, 27 s to build, 41 s for `software`, 19 s for `disk`, 2 minutes for `tenant` and 3 for `rest`.
  A failing bound doubles the rounds of its workload.
- A failed request fails the run, so a runner so loaded that etcd answers "request timed out" fails it as a broken server would; the run is then repeated whole.
- The Mac's own fsync, `F_FULLFSYNC`, makes `disk` take minutes there, and the figures of a Mac with other work on it vary by several times; the bounds are meant for the runner.

## Code

- `test/bench` — the harness; `bounds.go` holds the bounds, `workloads.go` the workloads, `rounds.go` the rounds and the second measurement, `report.go` the report; `make bench` in the `Makefile`; the job `bench` in `.github/workflows/ci.yml` and `.github/workflows/nightly-bench.yml`.
- `cmd/kitva/main.go` — `-pprof`, with `cmd/kitva/main_test.go`.
