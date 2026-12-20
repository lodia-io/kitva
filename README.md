# Kitva

Kitva is an etcd v3 API server for Kubernetes whose state lives in a journal.
A `kube-apiserver` talks to it as it talks to etcd; Kitva keeps the state in memory and writes every change to a journal, and nowhere else: a bucket (S3, S3 Express One Zone), a DynamoDB table, a directory on this machine, or a provider of its own that serves a Unix socket.

**It is a draft and not for production.**
It has no followers.

## What it gives

- **A control plane that stops to nothing and starts from the journal in seconds.**
  Nothing but the journal holds state: a site lost with everything on it is replaced from the journal alone.
- **A second cluster out of a running one, in the same journal or in another.**
  A fork writes the state of one prefix anew under another and asks nothing of the writer of the first ([forks](docs/decisions/forks.md)).
- **A second writer beside a living one never writes the log.**
  The log is a row of segments, each appended at the next index, which succeeds only if that index is absent, so a writer whose next index is taken has been replaced.
  A takeover is itself a write to the log, and a lock replaced under its tag keeps a second writer from trying and carries the floor that every collection raises before it trims, so that no answer, acknowledgement or start rests on any value at an index but the first one written there.

## What it is not

It is not a faster or cheaper etcd for a busy cluster.
Kitva keeps every key and its history, back to the oldest revision it holds, in memory, which is right for a state of tens to hundreds of MiB and wrong past a few GiB.
A write waits for one conditional append to the journal, which on S3 is a conditional `PUT` and is slower than a local disk.

Prior art: [etcd](https://etcd.io) and [kine](https://github.com/k3s-io/kine), which serves etcd's API over SQL.
Why Kitva is built as it is, and where it differs, is in [docs/decisions](docs/decisions/).

## Build and test

Go is the version in `go.mod`; `buf` is needed only to regenerate the protobuf code.

```sh
go build -o bin/kitva ./cmd/kitva
make test        # the unit tests under the race detector, the differential test against an embedded etcd among them
make generate    # the protobuf code, after a change in proto/kitva
make image       # the image kitva:dev, which needs Docker
make binaries    # bin/kitva-linux-amd64 and bin/kitva-linux-arm64, which the workflow image.yml pushes to GHCR
make bench       # Kitva beside etcd v3.7.4 on this machine, with bounds that fail; about a quarter of an hour on a Mac
make pod         # Kitva in a container with a memory limit, filled and rewritten, never killed; about two minutes, with Docker
make size        # Kitva at 1 GiB, rewritten, checkpointed, started again and forked in a container of 3.5 GiB, never killed; about a minute and a half, with Docker
```

The tests run on a journal in memory.
`KITVA_TEST_JOURNAL`, a URL as `-journal` takes it (see "Run it"), runs the server's tests and the conformance kit on that journal instead.
Each server test works under a prefix of its own, `test/<time>/<test name>/`, below the URL's `prefix`, and the run leaves those objects where they are, since a journal lists no log and so cannot clear one.
`file:///tmp/kitva?prefix=ci/` needs no service, and CI runs the tests of `internal/server` and `internal/journals` a second time that way.
`KITVA_TEST_SCALE` multiplies the lock's times for a journal a network away, and `KITVA_TEST_LOG` shows the server's log.
The DynamoDB journal's own test runs only when `KITVA_TEST_JOURNAL` is a `dynamodb://` URL.

`make simulation` runs two Kitva processes on one journal in memory through every schedule within two departures from a default one, 137,934 of them, in about four minutes at two cores of a Mac, which CI runs as two parts side by side: a departure delays, fails, drops or reorders a journal call, loses its answer, answers an error while the call is still in flight, stalls the journal, damages an object of a checkpoint as it is written or as it is read, fails every read of one until the heal, damages an entry of the log as it is read, fails a question from one process to the other, or kills or pauses a process ([proving it](docs/decisions/proving-it.md)).
A failing schedule is printed with the trace of its calls, and `KITVA_SIM_SCHEDULE`, set to the schedule, replays it alone; a panic prints its schedule beside the goroutine in the traceback.
`KITVA_SIM_DEPTH` sets the number of departures, one under `make test`: three give 34.2 million schedules, about 1.5 KB of memory each, which Go's runtime never frees, and 9.2 million of them took about an hour on all 16 cores and peaked at about 19 GB ([proving it](docs/decisions/proving-it.md)), so three run in parts with `KITVA_SIM_PART`, as the nightly does, a part by a command such as `make simulation KITVA_SIM_DEPTH=3 KITVA_SIM_PART=1/32 KITVA_SIM_TIMEOUT=150m`.
`KITVA_SIM_PART=2/22` runs the second of twenty-two parts of the search: each runs the default schedule, and every other one is in exactly one of them.

`make fork-simulation` does the same with a process that writes, a fork of its prefix and a process that starts on the fork, 453,034 schedules within two departures, in about sixteen minutes.
It takes the same variables but for its timeout, `KITVA_FORK_SIM_TIMEOUT`, and is three searches, one for each moment that process starts at; `KITVA_SIM_SCHEDULE` replays a schedule of one with `go test -v -run '^TestAForkBesideItsSource$/^a_node_starts_with_it$' ./internal/server`, under the name that the failure gives.

`make log-simulation` runs the directory journal's log alone, three processes on a disk in memory that are stopped and killed and lose their power, in 2,000 histories drawn from a random start that it prints, in about two seconds ([proving it](docs/decisions/proving-it.md)).
`KITVA_LOG_SIM_HISTORIES` sets their number and `KITVA_LOG_SIM_FOR`, such as `20m`, a time in its place; a failed seed is printed with its steps, and `make log-simulation KITVA_LOG_SIM_START=<seed> KITVA_LOG_SIM_HISTORIES=1` runs it again alone.

Three of upstream's suites run against Kitva's binary ([proving it](docs/decisions/proving-it.md)):

```sh
make storage              # Kubernetes' storage tests, the etcd3, cacher, delegator, factory and registry packages of k8s.io/apiserver; about 5 minutes
make robustness KITVA_ROBUSTNESS_FOR=10m  # etcd's robustness tests; 30 minutes by default
make conformance          # Kubernetes' conformance on kind; about 45 minutes, with Docker
```

`TestRobustness` draws scenarios until `KITVA_ROBUSTNESS_FOR` is up, one without it, and stops at the first scenario that fails: a violation, a process that crashed or stopped with an error other than another writer's having taken the log, a cluster that does not start or serve, or any other of its checks.
`KITVA_ROBUSTNESS_PROFILE`, `KITVA_ROBUSTNESS_FAILPOINT` and `KITVA_ROBUSTNESS_PROCESSES` narrow the draw, and a failed scenario's report stays under `RESULTS_DIR`: `make robustness` sets it to `work/robustness` unless you do, and `go test` run directly leaves it unset, so the report is under the system's temporary directory.
`make robustness` ends `go test` at `KITVA_ROBUSTNESS_TIMEOUT`, 45m by default, and a run that hits it fails with no violation.
The scenario drawn last starts before `KITVA_ROBUSTNESS_FOR` is up and is validated after it, so keep the timeout 15 minutes above `KITVA_ROBUSTNESS_FOR`: raise it when `KITVA_ROBUSTNESS_FOR` is above 30m, as in `make robustness KITVA_ROBUSTNESS_FOR=60m KITVA_ROBUSTNESS_TIMEOUT=75m`.
`make mutants` applies each patch of `test/mutants/patches` to a copy of the tree, two at a time, and requires the tests the patch names to fail; `KITVA_MUTANTS=name,name` runs some, and a run takes about 100 seconds at 16 cores of a Mac.
`make storage`, `make robustness`, `make simulation`, `make fork-simulation`, `make log-simulation`, `make mutants`, `make bench`, `make pod`, `make size`, `make conformance`, `make conformance-check` and `make conformance-cleanup` keep their output in `work/<name>.log` and fail unless it holds the `--- PASS:` line of their test, since `go test -run` exits 0 when no test matches.
`make conformance` keeps a run's artifacts in a directory under `work/conformance/_artifacts/TestConformance/`, which the log's `=== ARTIFACTS` line names, and `make conformance-check DIR=<that directory>` checks them again without a run.
A run removes the cluster, the container, the volume and the image tag it made, also after a first ^C; one killed before that, by a second ^C during its cleanup, by `go test`'s timeout or by a signal it does not catch, leaves them, and `make conformance-cleanup` removes what bears the id of each run under `work/conformance` whose process has ended.
A run records its process id in `run-pid` beside its `run-id`.
The cleanup cleans a run whose recorded process has ended and a run with no `run-pid`, and leaves a run whose recorded process lives alone, a process id that another process reused included; it signals no process.
CI runs the search of two writers, in two parts side by side, the log's simulation, the storage tests, the robustness harness's own tests and the benchmark on every pull request.
The robustness, conformance, mutants and bench workflows run on demand and on a pull request that changes them or the Makefile, the mutants also on one that changes the simulation, and every night.
The workflow `nightly-simulation.yml` runs three departures in thirty-two parts, two of the search with a fork in four, and the log's simulation for 20 minutes, on demand, on a pull request that changes it or the simulation and every night.
A cancel, or the step's own 80-minute timeout, ends only the step's shell, so the conformance run lives on until the job ends, and the cleanup step, `make conformance-cleanup`, leaves it and saves no logs of kind or Kitva; the upload after it still saves the run's own output.
`go test`'s 75-minute timeout ends a hung run, and the cleanup then removes what bears its id and saves its logs.

## Run it

```sh
kitva run -journal 's3://tenants?endpoint=http://bucket:9000&prefix=t1/'   # serves what the journal holds under t1/
kitva run -memory                                                          # keeps nothing
kitva fork -from 's3://tenants?endpoint=http://bucket:9000&prefix=t1/' -to 's3://copies?endpoint=http://bucket:9000&prefix=t1/'
kitva journal test -journal 'file:///var/lib/kitva'                        # checks a journal against the rules of its contract
```

A journal is named by a URL, with Kitva's prefix in the journal as the parameter `prefix`, empty or ending in a slash:

| journal | URL | parameters besides `prefix` |
|---|---|---|
| S3, or an S3-compatible store with conditional writes | `s3://<bucket>?prefix=t1/` | `endpoint`, `profile`, `region` |
| S3 Express One Zone | `s3://<name>--<zone>--x-s3?prefix=t1/` | the same |
| DynamoDB | `dynamodb://<table>?bucket=<bucket>&prefix=t1/` | `bucket`, required, for what an item cannot hold; `endpoint` for the table; `bucket_endpoint` for the bucket; `profile` and `region` for both |
| a directory on this machine | `file:///var/lib/kitva?prefix=t1/` | |
| memory, for tests | `mem://?prefix=t1/` | |
| a provider of its own | `unix:///run/kitva/journal.sock?prefix=t1/` | |

Credentials and the region are read as the AWS SDK reads them, and `region` overrides the region.
`profile` names a profile of the SDK's shared files and goes before the credentials in the environment, so the two URLs of a fork may have two sets of credentials; a region in the environment goes before the profile's.
An `endpoint` names a store that is not AWS and is reached by path style.
A URL with a path on `s3://`, `dynamodb://` or `mem://`, a host on `file://` or `unix://`, a parameter the scheme does not take, a repeated parameter, a fragment, user information, or a prefix that does not end in a slash, is longer than 128 bytes or has a segment that is empty, is longer than 100 bytes, starts with a dot or holds anything but ASCII letters, digits, `.`, `_` and `-` is refused; the prefix is a parameter, not a path, so that two tenants never share one by a mistake of spelling.
The directory of a `file://` journal must exist, its filesystem must be local and have hard links (ext4, XFS, btrfs, APFS, tmpfs; not NFS, SMB or FUSE), and several processes may share it.
Run Kitva there as the user that owns the directory, `kitva fork` too; root may fork out of it, since it gives each file of a log it begins to that user, and is refused as the one who forks into it, and a process of any other user cannot begin a file of a log, so its server does not start.
A user namespace that does not map that user shows the overflow user, `nobody`, in its place: where it maps `nobody`, as Docker's `userns-remap` does, root there gives its files to `nobody` and a process of `nobody` passes for the owner, either of which shuts the owner's server out; where it maps neither, root there is refused too.
After a change of user, give the directory to the new one with `chown -R <user> <directory>`.
There the lock and each object of a checkpoint are a file, and the log is files of up to 16 MiB that hold its entries one behind another, so an entry is no file to look at ([journals](docs/decisions/journals.md#the-log-on-a-directory)).
A provider is a process that serves `kitva.journal.v1` ([`proto/kitva/journal/v1`](proto/kitva/journal/v1/journal.proto)) on the socket, which Kitva dials and never starts.

`kitva run` serves `/metrics`, `/livez` and `/readyz` first, then opens the journal and checks it against the contract, which takes 27 requests; it stays unready and tries again, pausing from 100 ms and doubling up to 2 s, while the answers are not known: a store that cannot be reached, a socket nobody serves, a directory that does not exist yet.
It exits on a journal that breaks a rule of the contract, on a provider that does not serve `kitva.journal.v1` and on one whose `Info` names no store, which no wait mends.
`kitva fork` takes the URL of the state, which a node may be serving, and the URL of a prefix where nothing is yet, of the same journal or of another; it holds the whole state in memory as a node does, opens each journal in three tries, ends where a node would try for ever, and prints the revision, the number of keys and the index it was taken at.
When it fails its error says whether it can be run again into the same prefix or another one is needed.
`kitva journal test` runs the kit on one or two `-journal`s of one prefix, two being two provider processes on one store, writes only under `<prefix>journaltest/`, prints what each check found, and exits non-zero when any failed; it refuses `mem://`, which no other process reaches.

`:2379` serves etcd's API; `:9090` serves `/metrics`, `/livez` (200 once the process can read its state, a standby and a start still opening the journal included; 503 when the state stays locked until the request ends, as at a prober's timeout), `/readyz` (200 while this process is the writer, its lock is valid and it is not stuck), `/alive` (the writer's id, its term and the index of the log's end as JSON, 200 while `/readyz` is, 503 with `-memory`) and `POST /checkpoint`, in plain HTTP.
`-pprof` serves `net/http/pprof` under `/debug/pprof/` on the `-admin` port, as etcd's `--enable-pprof` does, to whoever reaches that port, with no authentication, and `/debug/pprof/cmdline` shows the command line; it is off by default.
The writer reads its lock every `-lock-renew`, 2 s by default, and writes it only for a reason, so at rest it writes nothing; once the last read that showed the lock its own and unchallenged is older than five sixths of `-lock-ttl`, 6 s by default, it refuses reads with etcd's "no leader" until one does; it takes writes meanwhile, since the append of each proves that no other writer has taken the log.
`kitva run` refuses a `-lock-renew` of zero or less, and one of which two do not fit in those five sixths.
A writer is stuck once its append has not landed for `-lock-ttl` past the append's first deadline, 8 s after the send for a small one, and then refuses new writes too, until that append lands.
`kitva run` reads the limit on its container's memory once as it starts, and compacts the history once it weighs more than an eighth of that limit, 256 MiB at most and where nothing limits it, and more than half of what lives ([watch and compaction](docs/decisions/watch-and-compaction.md)).
Writes that are being read or wait for their answers take an eighth of that limit together, 12 MiB at least, and 256 MiB at most and where nothing limits it, and one there is no room for waits with its client.
`-quota-bytes` is what the versions that live may weigh, each its key, its value and 256 bytes, and the leases 256 bytes each, before a create is refused with etcd's "database space exceeded"; an update that grows, and a grant, are refused a sixteenth past it, and nothing that does not grow the state is.
It is a third of the limit, 2 GiB at most and where nothing limits it; one given above a third, 0 for none among them, is taken with a warning at the start.
Give every node of one log the same memory: only the writer bounds the history, from its own limit, and a standby holds what its writer allows.
`kitva run` sets Go's memory limit to 90 % of the container's limit, or of the machine's memory where nothing limits it, through automemlimit, as Prometheus does, so a large state keeps the process near 90 % of its container, and a pod should ask for as much memory as its limit.
A `GOMEMLIMIT` in the environment is left as it is, and so is an `AUTOMEMLIMIT`, which the library takes as the fraction in place of 0.9, or as `off`.
`kitva run` also has Go collect once the heap has grown by 75 %, where Go's default waits for it to double, unless `GOGC` is in the environment.
Point `kube-apiserver` at it with `--etcd-servers=http://<host>:2379`, or over TLS with `https://` and `--etcd-cafile`, `--etcd-certfile` and `--etcd-keyfile`.

etcd's flags serve its API over TLS, with etcd's meaning:

| flag | what |
|---|---|
| `-cert-file`, `-key-file` | the server's certificate and key, read at the start, so that a file that cannot be read or parsed stops it, and again at every handshake, so that a pair replaced on disk is served from the next one without a restart; a handshake whose files cannot be read fails and is logged |
| `-trusted-ca-file` | the CAs, read once at the start, one of which must have signed a client's certificate; a client without one is refused, and a file with no certificate or with one that does not parse stops the start, where etcd starts on a file with no certificate and refuses every client |
| `-client-cert-auth` | a client must present a certificate that `-trusted-ca-file`, or else the system's roots, verify |

`-listen` takes no scheme: TLS is on when `-cert-file` and `-key-file` are both given, where etcd turns it on by an `https://` client URL.
Without them the API is served in plain text; one of them without the other, or `-trusted-ca-file` or `-client-cert-auth` without both, stops the start.
TLS 1.2 is the oldest version served, and neither the versions nor the ciphers have flags.

Starting a second `kitva run` on a prefix a first one holds leaves the second waiting.
Give both `-advertise <host>:<port>`, the address at which other nodes reach their `-admin` port.
The second then asks the first there, every twelfth of `-lock-ttl`, whether it lives, and sends the journal nothing while nothing is written.
At the defaults it takes over 6 to 7 s after the first was killed, or within half a second after it released the lock on a stop in order.
Without `-advertise`, or where that address cannot be reached, the second challenges the first in the lock, at its start, after one, two and four `-lock-ttl`s and then every five.
At the defaults it then takes over 4 to 38 s after a kill, or within 2 s after the release.

## Recipes

- [k3s on one host](docs/recipes/k3s.md): Kitva and a scratch for Events and Leases beside k3s, the journal in a bucket.
- [vCluster](docs/recipes/vcluster.md): two Kitvas, a writer and a standby behind one Service, and a scratch, under a virtual cluster on kind.

CI runs each document as it stands every night ([recipes](docs/decisions/recipes.md)).
The image `ghcr.io/lodia-io/kitva` is private until the first release, so the recipes build `kitva:dev`.

## The lab

```sh
make image && python3 lab/run.py lost r1
```

builds the image and runs one scenario from zero: a real `kube-apiserver` and kubelet on Kitva, on a RustFS bucket in Docker; the serving site is removed with everything it held and another starts from the bucket alone.
A run fails when a wait runs out or when its result, `lab/results/lost-r1.json`, holds a fault: a lost acknowledged write, a pod made anew, a write the replaced site acknowledged.
`scratch`, `idle` and `stream` only measure.
CI runs ten of the scenarios each night ([proving it](docs/decisions/proving-it.md)).
`JOURNAL=file python3 lab/run.py lost r1` keeps the journal on a Docker named volume that every site mounts, as a `file://` journal.
It needs Docker, Go, `kubectl`, `python3`, `curl` and `openssl`, listens on `127.0.0.1` only (ports 27910 to 27951), and never reads a kube context: every `kubectl` call names `lab/.work/admin.kubeconfig` or `lab/.work/k3s.kubeconfig`.
`lab/run-all.sh <label>` runs every scenario and `lab/sequences.sh` the five takeover sequences.
`lab/lab.sh` also starts etcd in Kitva's place for the comparisons.

Every Kitva and every etcd the lab starts serves TLS and refuses a client without a certificate.
`lab.sh init` makes a CA, a server certificate for each of their containers (its name on the lab's network, `localhost` and `127.0.0.1`) and one client certificate, `etcd-client`, under `lab/.work/pki`; the API servers, k3s and `lab/tool` present it, and the API servers run at `-v=4`.
`APISERVER_FLAGS` adds flags to the API servers a command starts, and `lab.sh apiserver-restart <site>` removes a site's API server and starts it again.

What `kube-apiserver` and k3s need of Kitva is checked in four runs, each from a lab with nothing in it (`lab.sh clean`); `lab/lab.sh` with no argument lists its commands.

```sh
cd lab && ./lab.sh clean && ./lab.sh init && ./lab.sh ledger-up a
until curl -sf http://127.0.0.1:27921/readyz; do sleep 0.2; done       # the ledger leads
./lab.sh site-up a && ./lab.sh door a && ./lab.sh node-up
K=(kubectl --kubeconfig .work/admin.kubeconfig)
until "${K[@]}" get node sl-node >/dev/null 2>&1; do sleep 1; done    # the kubelet registers
"${K[@]}" wait --for=condition=Ready node/sl-node --timeout=120s
docker logs sl-a-apiserver 2>&1 | grep -c 'falling back to paginated list'   # 0
"${K[@]}" get --raw /api/v1/namespaces/default/events >/dev/null       # a list that reaches storage
"${K[@]}" get --raw /metrics | grep -E '^(apiserver_storage_list_duration_seconds_count|etcd_request_duration_seconds_count.*listStream)'
curl -s http://127.0.0.1:27921/metrics | grep 'grpc_code="OK",grpc_method="RangeStream"'
./lab.sh rotate a                                                      # a new serial, the container not restarted
"${K[@]}" get nodes
```

- **Lists stream.** The API server's log at `-v=4` has no line "falling back to paginated list"; the watch cache's lists at its start are counted as `listStream` in `etcd_request_duration_seconds`, and a list that reaches storage (events, which no watch cache serves) as `streamed="true"` in `apiserver_storage_list_duration_seconds`; the ledger's `grpc_server_handled_total` counts `RangeStream` calls answered OK.
- **Both ways.** `python3 lab/run.py stream r1` puts 5,000 ConfigMaps of 10 KiB in one namespace and starts the API server twice with `--feature-gates=EtcdRangeStream=false` and twice without it, each time on a ledger restarted so that its memory is what the journal alone gives.
  It prints, in a table, the start's lists of ConfigMaps (A, through the watch cache), a list of the namespace with the watch cache off for ConfigMaps (B, which `apiserver_storage_list_duration_seconds` counts, `streamed` false or true) and the ledger's peak `process_resident_memory_bytes`, sampled every 200 ms from the API server's start.
- **k3s.** `./lab.sh k3s-up` starts a Kitva with TLS under the prefix `k3s/` of the lab's journal and `rancher/k3s` (`K3S_IMAGE`) with `--datastore-endpoint=https://…`, the three `--datastore-*file` flags and a token of the lab's own, traefik, servicelb, metrics-server and local-storage off, writes `.work/k3s.kubeconfig` for 127.0.0.1:27950, and returns once the node's kubelet of this start has reported.
  Then `kubectl --kubeconfig .work/k3s.kubeconfig wait --for=condition=Ready node --all`, `create deployment web --image=registry.k8s.io/pause:3.10 --replicas=2`, `rollout status deployment/web`, `set image deployment/web '*=registry.k8s.io/pause:3.9'`, `rollout status deployment/web` again and `rollout history deployment/web`, which lists two revisions.
  `./lab.sh k3s-down` removes both containers and leaves `k3s/` in the journal, so that the next `k3s-up` continues from it; `./lab.sh clean` removes it.
- **Rotation.** `./lab.sh rotate a` writes a new certificate and key over the files of site A's ledger, which reads them again at every handshake, and prints the serial that a handshake to its port 27920 was served before and after, and that the container's start time is the same.
  Docker Desktop's bind mount can show a file replaced by a rename as missing for a moment, so the first handshake after the replacement can fail with "no such file" and is logged at warning.
  `rotate` tries again and prints how many failed.

A large cluster on etcd or on Kitva: `lab/kwok/docker.sh <name> etcd|<journal URL>` runs `kube-apiserver`, the controller manager, the scheduler and KWOK's simulated nodes and pods on one store, in a Linux container of its own that needs only Docker, and `lab/kwok/setup.sh` and `run.sh` do the same on a Linux machine with Go, Python 3, curl and OpenSSL.
It grows the cluster in steps (`STEPS`, default `100:3000`, nodes and pods), and once every node is Ready, every pod available and a minute has passed, it measures the memory of the store and of the API server, the store's size, creates through the API server, puts straight to the store, `QUIET` seconds (180) of the journal's requests at rest, and a restart of the store.
`python3 lab/kwok/report.py lab/kwok/.work/runs/*` prints the runs as one table, with the month's price of the requests at rest on S3 Standard and S3 Express.
A `file://` journal goes on the container's own disk (`file:///var/tmp/f1`), where etcd's data directory is too, and neither may be a tmpfs; a `mem://` journal is not restarted, since it ends with the process.
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` and `AWS_REGION` reach the container when set, for an `s3://` or `dynamodb://` journal.
At 100 nodes and 3,000 pods a run takes 1.4 minutes on etcd and 4.2 on Kitva in the container's 4 cores and 8 GB, where the API server holds 600 to 700 MiB, the store 70 to 150 MiB, and the container peaks at 1.2 GiB.
At 5,000 nodes and 150,000 pods, with the scripts this grew from on one machine of 8 cores and 61 GiB in AWS, every node stayed Ready on etcd, on S3 Express and on S3 Standard; the store held 1,779 MiB on etcd and about 1,330 MiB on Kitva, and a create through the API server took 3.4 ms on etcd, 14.7 ms on Express and 46.2 ms on Standard.

## Layout

| path | what |
|---|---|
| `cmd/kitva` | the binary |
| `internal/mvcc` | the state in memory |
| `internal/ledger` | the lock, the log, checkpoints and forks in the journal |
| `internal/server` | etcd's services, the committer, the watch streams; the tests |
| `internal/sim` | the harness of the simulation: it holds every journal call of a process and searches the schedules |
| `internal/journals` | the URLs of journals and how they are opened; `s3`, `dynamodb`, `file` and `mem` are the journals built in |
| `journal` | the contract every journal keeps; `journaltest` is its conformance kit, `remote` carries a journal over a Unix socket and `journalpb` is the generated code of `kitva.journal.v1` |
| `examples/journal-sqlite` | an example provider, a journal in one SQLite file served on a socket, in a Go module of its own |
| `internal/kitvapb` | the generated code of `proto/kitva/v1`, the format of the log and of a checkpoint |
| `proto` | `kitva/v1` is Kitva's own, `kitva/journal/v1` is the service of a provider; `etcd` is etcd's API at v3.7.0, stripped by `proto/vendor.py` |
| `lab` | the lab, `lab/tool`, a small client of it, and `lab/kwok`, a control plane over simulated nodes on etcd or on Kitva |
| `test/storage` | Kubernetes' storage tests against Kitva, in a Go module of its own |
| `test/robustness` | etcd's robustness tests against Kitva, in a Go module of its own |
| `test/bench` | Kitva beside etcd on one machine, with bounds that fail a pull request, in a Go module of its own |
| `test/conformance` | Kubernetes' conformance on kind with Kitva as the only store, in a Go module of its own |
| `test/mutants` | the patches that break the ledger and the server one rule at a time, and `TestMutants`, which applies each and requires the tests it names to fail |
| `docs/decisions` | the decisions behind the code |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache License 2.0](LICENSE).
