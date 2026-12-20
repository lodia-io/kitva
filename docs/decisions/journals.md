# A journal is objects and logs behind eight calls and twelve rules, named by a URL, and checked by a kit and a probe

Decided 2026-12-08, changed 2026-12-14, 2026-12-18 and 2026-12-20.
Built; `journal/journal.go` holds the contract, `internal/journals` the URLs, the journals built in and the request counts, `journal/remote` with `proto/kitva/journal/v1/journal.proto` the provider's wire, `journal/journaltest` the kit, and `internal/ledger/probe.go` the probe.

## Decision

- **A journal holds objects and logs.**
  An object is a whole value under a key: created if absent, replaced under a tag, read with its tag, listed by directory and deleted (`Get`, `Create`, `Replace`, `List`, `Delete`).
  A log is named by a string and holds entries at indexes from 1: an entry is appended if its index is absent, read and trimmed (`Append`, `Read`, `Trim`), and a log is never listed.
  Kitva's objects are `<prefix>lock`, a checkpoint's header object `<prefix>checkpoint/<20 digits>` and its parts `<prefix>checkpoint/<20 digits>.<64 hex digits>`, and the probe's `<prefix>probe/<id>/objects/…`.
  Its logs are the one its own prefix names and the probe's `<prefix>probe/<id>/`.
  An entry of its own log holds a segment as the next piece of a zstd stream, behind the CRC-32C of the entry's bytes ([the log](the-log-and-the-revision.md)), and the probe's entries hold the probe's own bytes.
  A prefix is empty or ends in a slash.
  A key is segments joined by slashes, each one or more of the ASCII letters, the digits, `.`, `_` and `-`, none starting with a dot: Kitva sends no other name, each is a name of its own, in the case of a letter too, and no byte of one is a pattern.
  A segment is at most 100 bytes and a name at most 300, `journal.MaxSegment` and `journal.MaxName`.
  The directory journal writes an upper-case letter in two bytes and a filesystem holds a segment of 255, S3 holds a key of 1,024, and Kitva's longest name is a checkpoint's part, 96 bytes past a prefix of 128 at most; a length that is stated and tested is what CSI does for a volume's name, 128 bytes in [its specification](https://github.com/container-storage-interface/spec/blob/master/spec.md#size-limits) and a volume of that length in csi-sanity.
- **The log is apart from the objects**, so that a journal lays entries out for its store: S3 keeps an entry as the object `<log>log/<20 digits>`, DynamoDB as an item of its own, and the directory as a record in a file of many.
  Kitva names no object under `<log>log/` for any log it writes.
- **A call has three outcomes.**
  Done: it returned nil and has taken effect.
  A fact the store stated: `ErrRefused`, when the store evaluated the call's condition against committed state and it did not hold, or `ErrNotFound` from `Get` and `Read`, when the store said that the key or index is absent from committed state.
  Not known: every other error, and the write may still take effect later.
  The ledger sends a call whose outcome is not known again, settles every refusal by reading, and acts on not found as on a fact.
- **The twelve rules** are the documentation of `journal.Journal`, in RFC 2119 words.
  In short, with the reason for the ones nobody would guess:
  1. Outcomes, as above.
  2. A journal never reports an answer that is not known as refused or as not found.
     A 409, a 5xx, a 429, a timeout, a cancelled call, a dropped connection and a 404 that does not name the key, a missing bucket's or a gateway's, are not known, and a journal maps its store's answers by status and code, never by class.
     The ledger takes not found as a fact, an absent lock as a floor of 0 and an absent entry as the log's end, so a false one would skip a reader's check or end a start early.
  3. A refusal may be the caller's own write, from an attempt whose answer was lost: the caller settles every refusal by reading.
  4. `Replace` of a missing key is refused, so that a write of the lock by its holder cannot put back one that was deleted.
  5. `Delete` and `Trim` of something absent succeed and report anything they failed to delete, since a collection moves `collected` past a batch whose trim returned nil, and an index it failed to delete is not visited again.
  6. A delete reopens its key or index: the name is absent, as one never written, so a `Create` or `Append` there is answered as on such a name, and the caller guards, by the lock's floor, the terms' first segments and the readers' restart ([the lock](the-lock.md)).
  7. Tags are not empty, are opaque and are passed back byte for byte; other bytes give another tag, and the same bytes may keep it, which is why the lock carries `seq`.
     The tag a `Create` or a `Replace` returns is one `Replace` accepts until another write lands, as the tag of `Get` is.
     An empty tag breaks the rule: the probe reports it, and the ledger, which can still meet one after a probe that passed, takes it as not known, since its writes of the lock chain on the tag and some stores take an empty `If-Match` as no condition at all.
  8. `List(dir)` returns, in any order, the objects directly under `dir`, a prefix that ends in a slash, as reads during the call would find them: an object whose create was answered, or that a read returned, before the call is listed unless a delete of it may have landed since, and one whose delete was answered before the call is not listed unless a create of it may have landed since.
     A write may have landed since when it was sent since, or sent earlier with an outcome that is not known.
     Kitva takes only the objects directly under a directory, so a journal may list one level or all.
  9. Each key and each index is atomic and linearizable: a read returns one write's bytes, two conditional writes never both succeed against the same state, and a write that was answered, or that a read has returned, is seen by every later call from any process.
  10. Every write is durable within the failure domain the journal states, once any call has observed it, answered or returned by a read, since Kitva acts on a refusal it settled by reading.
      A store that can show a commit before it is durable is outside the contract unless the journal reads only what is durable, and so are asynchronous replication with failover, lifecycle expiry and last-writer-wins replication.
  11. Objects and entries are apart: an entry is reached only through `Append`, `Read` and `Trim`, never appears in a `List` of a directory Kitva lists, and a log's indexes are independent of other logs'.
  12. Every call is safe from many goroutines and processes at once.
- **A journal is named by a URL**, `-journal <url>` of `kitva run`, `-from` and `-to` of `kitva fork`, with Kitva's prefix in it as the parameter `prefix` on every scheme:

| Journal | URL | Parameters besides `prefix` |
| --- | --- | --- |
| S3, or an S3-compatible store with conditional writes | `s3://tenants?prefix=t1/` | `endpoint`, `profile`, `region` |
| S3 Express One Zone | `s3://<name>--<zone>--x-s3?prefix=t1/` | the same |
| DynamoDB | `dynamodb://<table>?bucket=<bucket>&prefix=t1/` | `bucket`, required, for what an item cannot hold; `endpoint` for the table; `bucket_endpoint` for the bucket; `profile` and `region` for both |
| a directory on this machine | `file:///var/lib/kitva?prefix=t1/` | |
| memory, for tests | `mem://?prefix=t1/` | |
| a provider of its own | `unix:///run/kitva/journal.sock?prefix=t1/` | |

  The prefix is empty or ends in a slash, and a prefix that does not is refused; so is one with a segment that is empty, starts with a dot or holds anything but ASCII letters, digits, `.`, `_` and `-`, a name no journal is asked to hold.
  A prefix longer than 128 bytes, which `<namespace>/<name>/` of two DNS labels has, or with a segment longer than 100 is refused too; without a bound `kitva run` waits for ever on a prefix its journal cannot hold.
  A URL is refused when it would reach the wrong journal: an unknown scheme; a path on `s3://`, `dynamodb://` or `mem://`, which would name a prefix that a reader may drop, so that `s3://tenants/t1/` and `s3://tenants/t2/` share one; a host or an empty path on `file://` and `unix://`, whose path is the directory or the socket; a parameter the scheme does not take; a repeated parameter; a query that cannot be read; a fragment, which can swallow the query; user information; an opaque URL; and `dynamodb://` without `bucket`.
  An `endpoint` names a store that is not AWS and is reached by path style.
  A `profile` is one of the AWS SDK's shared files and reaches every client the URL opens, a table's bucket too, so a fork between two accounts has two sets of credentials in one process.
  The SDK takes it before the credentials in the environment, and the environment's region before the profile's, so a URL that needs a region of its own names it.
  S3 Express needs no scheme of its own: the SDK routes a directory bucket by the `--x-s3` suffix of its name.
  Two URLs name one journal when only their prefixes, or the order of their parameters, differ; `URL.Journal` gives that name.
- **A provider is dialed and never started.**
  `kitva run` connects to the socket with `remote.Dial`, calls `Info` and runs the probe.
  Each try opens the journal again, so each is a new `Dial` and a new `Info`, and the identity is fixed for the process's life once the probe has passed: a setting mended while Kitva waits is taken up.
  `Dial` caps gRPC's reconnect backoff at a second.
  A `unix://` URL takes no parameter but `prefix`: a provider's own settings come from its own environment.
- **The service** `kitva.journal.v1.Journal` has nine calls.
  `Info` returns the provider's name, its version and the identity of its store.
  `Get` and `Read` stream their answer, a header first, with the tag and the body's length for `Get` and the length for `Read`, then chunks of at most 1 MiB.
  `Create`, `Replace` and `Append` are client streams: a header with the store, the key or the log and index, the tag for `Replace` and the body's length, then chunks.
  `List`, `Delete` and `Trim` are unary.
  A body whose chunks do not add up to its length, or an `OK` answer with no header, is not known on either side: a provider runs no write whose body is not whole, and Kitva takes no read whose body is not.
  Once the header of a `Get` or a `Read` has arrived, every error of the stream is not known, `NOT_FOUND` included, since the header says the object or entry is there.
- **The errors on the wire**: `ALREADY_EXISTS` is a refused `Create` or `Append`, `FAILED_PRECONDITION` a refused `Replace` and `NOT_FOUND` a `Get` or `Read` of what is absent; gRPC's transport never sends these three itself, so a lost answer cannot pass for one.
  `Serve` sends each only for the call it belongs to and only when the journal's error is the sentinel by `errors.Is`, and builds every other status afresh as `UNAVAILABLE`, since gRPC sends the code of a status wrapped anywhere in a handler's error.
  The client takes each code only from the call it belongs to, and every other status, `UNAVAILABLE` and `DEADLINE_EXCEEDED` among them, as not known.
- **One store for the process's life.**
  `Info` gives the identity of the provider's store, the client names it in every request, and a provider whose store is another runs no call, the reads included, and answers `UNAVAILABLE`.
  `Dial` refuses an `Info` whose `store` is empty with `remote.ErrNoStore`, since a provider restarted on another store that also names none would pass the check.
  So a provider restarted on another store, or a setting changed under it, neither acknowledges a write there nor leaves one behind for a later start to replay; the writer cannot read its lock and refuses reads once its window ends, and is served again once the provider is back on its own store.
  The identity must name everything that decides where the data lives, a database and its table, a bucket and the provider's own prefix, and stay the same across restarts with the same settings; one kept in the data is joined with the settings that select it, since a copy of the data carries it too.
  `Serve` takes a function that returns a journal and its store's identity together and calls it once per call, so the store it checks is the store it runs on.
- **`kitva run` waits for its journal.**
  It serves `/metrics`, `/livez` and `/readyz` first, then opens the journal, probes it and starts the node, and stays unready and tries again while the answers are not known: a store that cannot be reached, a socket nobody serves, a directory that does not exist yet.
  The pause between tries starts at 100 ms and doubles up to 2 s.
  It exits on a journal that breaks a rule of the contract (`ledger.ErrBrokenRule`), on a provider that does not serve `kitva.journal.v1` (`remote.ErrUnimplemented`), on a provider whose `Info` names no store (`remote.ErrNoStore`) and, before it serves anything, on a URL that is refused; no wait mends them.
  `kitva fork` and `kitva journal test` open their journals in three tries.
- **The memory journal** (`internal/journals/mem`) keeps objects and logs in a map with S3's conditional writes and tags that are SHA-256 digests of the content, so that writing the same bytes again leaves the tag as it was.
  It lists every level under a directory in a random order, so that every caller's sort is tested.
  `Before` runs ahead of a call and may fail it, `After` runs once the call has taken effect and may turn its answer into an error, which is a write whose answer was lost; each is shown a `Call`, a value with the operation, the keys or the log and its indexes, and the tag of a replace.
  `Indexes` returns the indexes a log holds, for tests, since the contract lists no log.
  Each open of `mem://` is a store of its own.
- **The S3 journal** (`internal/journals/s3`) keeps an object under its key and an entry as the object `<log>log/<20 digits>`.
  Its answers are mapped by call and by status and code: a 412 is refused for `Create`, `Replace` and `Append`; a 404 with `NoSuchKey` is not found for `Get` and `Read` and refused for `Replace`; every other answer, a 409 and a 404 without `NoSuchKey` included, is not known ([conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)).
  So is an answer to a read or a write without an `ETag`, which S3 never gives and which would be an empty tag.
  `List` lists every level and returns an error at a page that says it is truncated and gives no continuation token.
  `Delete` and `Trim` send keys in batches of 1,000, go on past a batch that failed, and return each key S3 did not delete and each batch whose answer is not known.
  The identity needs `s3:ListBucket` on the prefix besides the reads and writes: without it S3 answers a missing key with a 403, which is not known, and a read of the log's next index would never find its end.
- **The DynamoDB journal** (`internal/journals/dynamodb`) keeps an object as an item whose partition key is its directory and whose sort key is its name, and an entry as an item of its own, the partition key `/<log>log/<20 digits>` and the sort key `-`.
  `Create` and `Append` are a `PutItem` with `attribute_not_exists`, `Replace` a `PutItem` under the tag, `Read` and `Get` a consistent `GetItem`, `List` a consistent `Query` of one directory.
  A write's tag is 8 random bytes in hex, so writing the same bytes again changes it.
  A value over 350 KiB goes to the bucket as an object named `large/<key>/<tag>`, and the item names it; the bucket is the S3 journal's, reached through its `Create`, `Get` and `Delete`, and is required.
  A `Create` of a body that the bucket refuses is not known, since the table never evaluated the item's condition.
  `Delete` and `Trim` delete the item with `ALL_OLD` first, which names the body of the very item deleted, then that body, three tries, and go past a failure to return every one: a body whose delete still fails is left, named in the error.
  `Delete` runs 16 in flight.
  `Get` and `Read` that find the body gone read the item again: the item gone is not found, another body is a write that replaced it and is read, and the same body again is not known.
  `Trim` runs four in flight through a client of its own in the SDK's adaptive retry mode, which slows its own sending when the table throttles; every other call goes through a client that sends a throttled request again, ten attempts at most.
  A `ConditionalCheckFailedException` is refused; a throttle and a dropped answer are not known.
- **The AWS clients** (`internal/journals/awsclient`), the S3 journal's, the DynamoDB journal's and that of its trims, send through an HTTP client of Kitva's own, built on the transport of the one the SDK resolved, so that its proxies, `AWS_CA_BUNDLE` and its times to connect stay.
  The config both load (`awsclient.Load`) has a client that speaks HTTP/1.1 alone and leaves `h2` out of its TLS offer, and every client made from it does the same, so a call that runs out of time takes down the connection it was on.
  When a call runs out of time, before its answer or within its body, the client closes its idle connections too, since what silenced one connection, a NAT that forgot its flows or a host that went away, may have silenced them too: the next try goes out on a new connection, as [AWS recommends](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html).
  A call that is cancelled closes none.
  It keeps 64 idle connections to a host, as many reads as a start sends at once ([the lock](the-lock.md)), where the SDK's 10 would close most of a window's connections after it and open them again for the next.
  The client is not the SDK's frozen one, whose `CloseIdleConnections` reaches no transport.
  It follows no redirect, where the SDK's follows a 307 and a 308 of a request without a body: the answer of another address could pass for the store's, and so a redirect is not known.
- **A request that no caller bounds has a bound of its own**, since one that is never answered would hold its caller, or every caller, for good.
  The SDK refreshes credentials once for all callers and under no deadline of theirs, so the HTTP client of their config ends each request after 5 s.
  The sources of ECS and EKS Pod Identity take no client from the config and are given the same one by an option of their own; a `credential_process` is bounded only by the SDK ([todo.md](../../todo.md)).
  The journal's own calls leave that bound behind, since they take the transport of the config's client and not its time.
  The request for S3 Express's session has 5 s of its own and not the time of the call that sent it: in a session's last minute the SDK asks for the next one and goes on without the answer, so the call's end would cut each such request.
  The calls of that minute share one request, where the SDK sends one for each call until one is answered: unanswered, they would hold a connection each and, at their end, close the idle ones under the appends.
  A bucket that is no directory bucket has no session and is asked for none.
  A body in the DynamoDB journal's bucket that no item names is deleted even when its call is cancelled, with 2 s for each try.
  `remote.Dial` gives a provider's `Info` 30 s.
- **The directory journal** (`internal/journals/file`) keeps an object as the file at its key below a root that must exist, and a log in files of its own, [below](#the-log-on-a-directory).
  It needs a local filesystem with hard links: ext4, XFS, btrfs, APFS, and tmpfs for tests; not NFS, SMB or FUSE.
  Several processes may share it, a standby, `kitva fork` and the lab's sites among them.
  `Create` links a file synced in `<root>/.tmp/` to the key and syncs the directory, and ignores `ENOENT` when it removes its staging name afterwards; `Replace`, `Delete` and whatever writes to a log run under an exclusive `flock` on the key's or the log's own directory, never on a file in the root, since `file:///data?prefix=t1/` and `file:///data/t1` reach the same files by two roots and only the directory is the same for both.
  The tag is the SHA-256 of the content.
  The first time a process uses a directory it syncs each parent up to the root, whoever made it.
  Names are case-encoded as the module proxy protocol does ([case-encoded](https://go.dev/ref/mod#goproxy-protocol)), an upper-case letter written as `!` and its lower-case one, so that a filesystem that folds case keeps two keys apart; a key with a `!`, a byte at or above 0x80, a NUL, an empty segment or a segment that starts with a dot is refused.
  `.tmp/` is emptied at open, which may take another process's staging file: its `link` or `rename` then fails, which is not known, and its next try stages a new one.
  A failed `fsync` of a directory fails every later call of that journal value until it is opened again, since the kernel may have dropped entries it still shows.
  Its failure domain, which rule 10 asks a journal to state: a write that was answered, and an entry or a trim that any call has seen, survives the crash of any process and, as far as the filesystem's sync holds, a power loss; an object's write that another call has seen before the sync of its directory survives a crash of a process and may be lost to a power loss.
  A key that names a directory names no object: its delete succeeds and leaves the directory, and nothing removes one.
  Before it answers from an absence it checks that the root is still the directory it opened, and answers not known when it is not.
- **The kit** (`journal/journaltest`) checks any journal against the rules a client can see.
  It has 18 checks, each a function that returns what failed: the outcomes of every call, a refusal settled by reading, a replace of a missing key, deletes and trims of what is absent that remove nothing else, tags that change, a listing complete past one page, as objects come and go and beside sibling directories, entries never in a listing, names that differ only in case, names of 300 bytes, an object of 400 KiB, bodies of 8 MiB, calls cancelled midway on all eight calls, each write seen through a second client, and four races: many clients create one key and append one index, with one winner each; eight goroutines each raise a slot of one counter by replace until it ends exact; readers beside replaces see one write's bytes.
  The histories of the races are checked by porcupine.
  Its names keep to the contract's alphabet and hold the two bytes of it a store most likely takes as a pattern, `_` for SQL's `LIKE` and `.` for a regular expression: it lists `a_c/` and `a.c/` beside `abc/`, deletes the absent `a_c` and `a.c` beside a live `abc` and `p` beside `pa`, trims `l_c/` and `l.c/` beside `lbc/`, and reads each of those five names absent.
  Its longest names are two keys and two logs of 300 bytes whose last segment is 100 upper-case letters, each pair alike but for its last byte, so a store that cuts a name or a segment short by one byte or more, or folds case into more bytes than it holds, fails `names-of-300-bytes`.
  `journaltest.Run(t, open)` runs each check as a subtest in a provider's own tests; `journaltest.Test(ctx, prefix, open)` returns what each found, for a binary with no `testing.T`.
  `open` is called twice and gives two clients of one store, and every check that can runs across them.
  The kit writes only under `<prefix>journaltest/<random>/`, so it never touches a tenant's lock or log.
  A call whose answer is not known is sent again, four sends with a pause that doubles from 20 ms, the way the probe sends it, and one that stays not known ends its check with `error`, never with a rule, since a 409 under concurrent `If-Match` writes and a throttle are legal answers.
  A write whose answer was not known may still land at any later time, on a name its check has since removed or written again, and what it leaves there can look like a rule broken.
  So what a check finds after such an answer is `error: after a write whose answer was not known:` with the finding behind it, never a rule: the check fails, gives the journal no verdict, and the provider runs the kit again; a check whose every write was answered fails with its rule.
  The kit keeps no account of what a late write may explain, and runs no check again.
  Jepsen and etcd's robustness tests keep one as a model in which a call not known stays concurrent with every later call ([Jepsen](https://github.com/jepsen-io/jepsen/blob/main/doc/tutorial/06-refining.md), [etcd](https://github.com/etcd-io/etcd/blob/main/tests/robustness/validate/validate.go)); the four races here keep a model too, with porcupine, and `create-race`, `append-race` and `replace-race` end a write not known among those they race at the read that settles it, so what they find after one keeps its rule; an account written by hand beside the direct assertions of the other checks passed journals that break rules 1, 4 and 8, and a check run again under other names, three tries as Bazel gives a test marked flaky, passed a journal that answered one get with an empty tag, since a clean second try forgave the first.
  The verdict beside pass and fail is Jepsen's `:unknown`.
  `outcomes` creates its key and appends its entry again after it has removed them, so a journal whose delete or trim leaves a marker that refuses the name fails it.
  It leaves to a provider's own tests rule 10 and rule 2 beyond a cancelled call, which need the store's faults and a crash that no client can cause; a provider tests them with a fake of its store, as the S3 and DynamoDB journals do.
  After the last check it deletes once more what every check wrote, since a write cancelled or answered not known may land after its check has removed its names, and reports what it could not delete, `Test` under its check and `Run` on the parent test; it cannot see or remove a write that lands after that, nor what a journal stages outside the kit's directory for a write that is never answered.
  The kit passes a journal's panic on in the goroutine it came in and removes nothing after it, so what it wrote stays under its directory, and a check's other goroutines may still be in a call or make more; so it does after a call that ends the goroutine of a check as `t.Fatal` does.
  A journal ends no goroutine a check started: `testing` allows `t.FailNow` and `t.SkipNow` only on the goroutine of their own test, and after one the kit's verdict means nothing.
  A cleanup after a panic waits for ever on a journal that panicked while it held its own lock, and none reaches a panic in a goroutine of the journal's own; Go CDK's [`blob/drivertest`](https://github.com/google/go-cloud/blob/master/blob/drivertest/drivertest.go) deletes by `defer` in each test and promises nothing after a driver's panic.
  `kitva journal test -journal <url> [-journal <url>]` runs the kit in the binary against any URL and prints what failed.
  A second `-journal` of the same prefix names a second provider process on the same store, and the checks that run across two clients then run across the two processes.
  It refuses `mem://`, which no other process reaches.
  For each `unix://` URL it also runs `remote.Test`, which sends each of the eight calls with another store's identity and checks that each answers not known and changes nothing, and gives up on its cleanup after a minute.
- **The probe** (`internal/ledger/probe.go`) runs at every start, on objects under `<prefix>probe/<id>/objects/` and a log named `<prefix>probe/<id>/`, and removes what it wrote on every way out it controls.
  It creates an object and creates it again, refused; reads it; replaces it under the tag the read answered, then under the tag that replace answered; replaces under the old tag, refused, and under `"0"`, refused; replaces a missing key, refused; reads the object back, which must hold the last bytes accepted, and the missing key, which must be not found.
  It creates two names that differ only in case and lists both; creates, reads and deletes an object of 400 KiB, which on DynamoDB goes through its bucket; deletes the first object, finds it not found, and deletes it again.
  It appends an entry and appends at the same index again, refused; reads the first bytes; reads the next index, not found; trims the entry and reads it, not found.
  That is 25 requests and, to remove what it wrote, a delete and a trim, sent even after a stop and bounded together by the lock's validity, `-lock-ttl`, since a journal that does not answer within it could not keep a writer anyway.
  Every write carries bytes of its own, so a read says whose write it returns.
  A call whose answer is not known is sent again, four sends at most, and a refusal where success was due is settled by reading, since it may be the probe's own write whose answer was lost.
  Only an answer that no late write of the probe's own can explain breaks a rule and returns `ledger.ErrBrokenRule`: a write accepted that had to be refused, an empty tag, a tag unchanged by other bytes, a listing that misses a name, a read that returns bytes the probe never wrote, an entry at an index it never appended, and a refusal or not found from a call that cannot answer it.
  Any other failure ends the try without a verdict, and the next try runs under a new id.

## The log on a directory

The files of a log are `<log>log/<20 digits>.log`, numbered from 1 and read in order; each holds records one behind another, an entry or a trim (`internal/journals/file/log.go`, the bytes in `record.go`).
A commit is one `fdatasync`, which is one flush of the disk on ext4 and XFS and two on btrfs; an entry in a file of its own took four.

- **A file has one writer, the journal that began it, and nothing written is changed.**
  Whoever else has something to write begins the next file, and so does a writer after a write or a sync that failed.
  A process that was stopped and wakes, or whose sync failed, then harms nobody.
- **A file is whole before it has its name**: staged and synced in `.tmp/`, linked to its number and its directory synced, under the lock.
  It begins with the place where the file before it ends, and what is behind that place is nothing, for every reader and for good.
  Only the user that owns the log's directory, or root, begins one, as PostgreSQL's server must be started by the user that owns its data directory ([`checkDataDir`](https://github.com/postgres/postgres/blob/master/src/backend/utils/init/miscinit.c)).
  The owner's file stays its own, with the mode 0600, as every object; root gives its file to the directory's owner and group, and where it may not, as without `CAP_CHOWN`, its call fails; anyone else's call fails with an error that names both users.
  A user namespace that does not map the owner shows the overflow user, `nobody`, as the directory's owner: where it maps `nobody`, as Docker's `userns-remap` does, root there gives its file to `nobody` and a process of `nobody` passes for the owner ([todo.md](../../todo.md)); root's call fails only where the namespace maps neither the owner nor `nobody`, or neither the directory's group nor the overflow group.
  Where the log's directory is there, or else the prefix's own, as on the first start after a fork, anyone else is refused so already at the journal's open, before it empties `.tmp/` or takes the lock, as PostgreSQL's server is refused at its start, before it writes anything: the owner's server, run again as the error says, finds its lock as it was.
  So a `kitva fork` that root runs out of the directory may begin one, which the owner's server then opens; root is refused where it would fork into another user's directory ([forks](forks.md)), since an object stays its writer's; and a server that runs as another user than the directory's owner does not start until the directory is given to that user.
- **The last record that another journal wrote is in doubt**, since its sync may not have happened or have failed; those before it are certain, for a writer writes one only once the one before it is on the disk.
  Nothing is answered from a record in doubt: a call that needs it begins a new file with that record again, and so does anyone who writes behind it.
- **An append** takes the lock, reads what is new, checks its index and writes, and syncs after it has let the lock go.
  The calls of one process on one log take turns, each until its sync has answered, and a call whose context ends before its turn does nothing.
  An append that uses up the zeros ahead of the records writes the next ones behind its own, up to 1 MiB, since a sync that changes a file's size takes two flushes; a file is left at 16 MiB.
- **A read takes no lock**, but to settle a record in doubt, to judge what is not whole, or where the directory holds no file yet.
  It looks for the next file first and then whether the last one still has its name, which a file loses only after a later one is there.
- **A trim is a record**, and then the files it has gone past are removed, the oldest first and each removal durable before the next, so that no trim is lost while its entry is kept.
  What still lives in them is first written again to a new file; the last file stays, so that no number is used twice.
- **Damage is told from a write that died.**
  A record carries sums of its header, with the place where it stands, and of its body, and the count of its own sectors of zeros; what a kill or a loss of power left of the last write is nothing.
  Any other wrong byte of an entry fails the read of that entry, and of a header, a trim or the last record every call on the log, with an error that names the file and the byte.
- **On a full disk** a write that failed is cut back, since ext4 leaves it all the room there was, and the lock could not be renewed.
  A trim after it needs room for a new file, and so does a read of the last entry by a process that did not write it.
- **What it cannot tell**: files removed by hand at either end read as trimmed or never written, and so do the last records where a disk has lost them after their sync and shows zeros, and the last one where it shows zeros for a sector of it that held more, or for its last byte behind a body that is empty or ends in a zero byte, as every trim's does.
  Where whole records are left behind a lost one, that is damage, but a process that had read the log before sees it only once it takes the lock, and until then reads the lost one and those behind it as never written.
  A disk that answers a flush it did not make, or tears a sector of 512 bytes, is not covered.

Its tests are in the package: a disk in memory, with a page cache and names that a loss of power takes (`simdisk_test.go`), a crash at every system call (`crash_test.go`), a history for what the simulation seldom or never reaches (`log_test.go`), and processes that are stopped and killed on a real directory (`processes_test.go`).

## Why

- **The log apart from the objects** lets a provider lay entries out for its store and lets no caller list a log: `follow` reads by index and a collection trims by index ([the log](the-log-and-the-revision.md), [checkpoints](checkpoints.md)).
  DynamoDB gives each entry a partition key of its own, so no entry shares a partition with the rest of its log.
- **Refusals are facts only when the store evaluated the condition.**
  The ledger acts on a refusal after reading, and a store that answered a conflict, a throttle or a timeout as a refusal would make it settle a write that never happened; one that answered not found for a missing bucket would have a start take a log for empty.
  Hence rule 2, and the by-call mapping of every built-in journal.
- **The probe proves what could let two writers in or lose an acknowledged write**, at every start: that a create and an append are refused when the key or index exists, that a replace under a tag the object no longer has is refused, that tags change with the bytes, and that what was written is read back.
  The rest is the kit's, among it that the tag a create answered is one a replace accepts, and the races: the kit runs when a journal is written, not at every start.
- **The store's identity is a field of every request, not of every answer**, since a provider that answers from another store has already run the call; it is a field of the first message of a stream, in the proto, so that a provider written in another language sees it.
- **Streams**, because an entry and an object of a checkpoint are up to 8 MiB and gRPC's default limit for a message is 4 MiB.
- **The prefix is a parameter and not a path**, since a path is the directory of `file://` and the socket of `unix://`, and on `s3://` a path that a reader drops puts two tenants in one prefix by a mistake of spelling.

## Rejected

- **A listing of the log to find its end**, as the ledger did before: a standby's every poll listed the log, and S3 Express takes no `StartAfter`, so there it read every term start, which stay for good.
  `follow` reads the next index alone and reads more, in windows that double up to 64, only once that one is there.
  `List(dir)` has no `after` and no order, and `ledger.list` sorts what it returns and drops what lies deeper than `dir`.
- **A provider that Kitva starts**: Kitva dials the socket and waits for it, so that a provider may start before or after it, and `kitva journal test` may check one that is already running.

## Consequences

- **To add a store, a third party writes a provider.**
  In Go, it implements `journal.Journal` and serves it with `remote.Serve(ctx, listener, name, version, current)`; in another language, it serves `kitva.journal.v1` from `proto/kitva/journal/v1/journal.proto`.
  Kitva reaches it at `unix:///<socket>?prefix=<prefix>`.
  It maps its store's answers by status and code, states its failure domain, makes its identity name everything that decides where the data lives, passes `journaltest.Run` in its own tests, tests rule 2 and rule 10 with a fake of its store, and runs `kitva journal test -journal unix://…` against the process that serves it, with the flag twice for two processes on one store.
  A journal built into Kitva also needs a case in `journals.Open` and a row in its table of parameters; a provider needs neither.
  [`examples/journal-sqlite`](../../examples/journal-sqlite/README.md) is such a provider, on one SQLite file, a module of its own that imports only `journal`, `journal/remote` and `journal/journaltest`; the CI job `example` runs its tests, `kitva journal test` on two of its processes, a restart of it under `kitva run`, and the server's suite on its socket.
- **A start costs 27 requests of the probe**, and more where an answer is not known.
- **The metrics are named for the journal**: `journals.Counted` wraps any journal and counts each call by kind, `append`, `read` and `trim` among them, in `client_golang` vectors it registers on the process's registry: `kitva_journal_requests_total`, the histogram `kitva_journal_seconds` (`_bucket`, `_sum` and `_count`) and `kitva_journal_failed_total`.
  A `Get` or a `Read` that finds nothing is counted as a request and not as a failure: not found is an answer, and a standby's poll reads an absent index every time.
- **The provider's name and version are logged once**, when the journal is open; its store's identity is not logged and nothing of it is in `/metrics`.
- **Rule 10 and rule 2 rest on the journal's own tests**: the kit and the probe cannot cause a store's faults or a crash.

## Code

- `journal/journal.go` — `Journal`, `ErrNotFound`, `ErrRefused`, the twelve rules.
- `internal/journals/open.go` — `Parse`, `URL`, `URL.Journal`, `Open`; `internal/journals/counted.go` — `Counted`; `internal/journals/mem/mem.go`, `internal/journals/s3/s3.go`, `internal/journals/dynamodb/dynamo.go`, `internal/journals/file/file.go` — the journals built in; `internal/journals/awsclient/client.go` — `New`, the HTTP client of the two on AWS; `internal/journals/awsclient/config.go` — `Load`, their config.
- `proto/kitva/journal/v1/journal.proto` — the service; `journal/journalpb` — its generated code; `journal/remote/remote.go` — `Dial`, `Client`, `ErrUnimplemented`, `ErrNoStore`; `journal/remote/serve.go` — `Serve`; `journal/remote/check.go` — `remote.Test`.
- `journal/journaltest/kit.go` — `Run`, `Test`, `Listed` and the list of checks; `journal/journaltest/objects.go`, `journal/journaltest/listing.go`, `journal/journaltest/entries.go`, `journal/journaltest/cancel.go`, `journal/journaltest/race.go` — the checks.
- `internal/ledger/probe.go` — `probe`, `ErrBrokenRule`; `internal/ledger/ledger.go` — `Open`; `cmd/kitva/main.go` — `run`, `fork`, `journalCommand`, `again`.
- `internal/journals/open_test.go` — `TestParseTakesEachURLOfTheTable`, `TestParseRefusesWhatWouldReachTheWrongJournal`, `TestTwoURLsNameOneJournalWhenOnlyTheirPrefixOrTheOrderOfTheirParametersDiffer`; `internal/journals/counted_test.go` — `TestAbsentGetsAndReadsAreCountedAsRequestsAndNotAsFailures`.
- `cmd/kitva/main_test.go` — `TestRunWaitsUnreadyForAProviderStartedSecondAndThenServes`, `TestRunWaitsForADirectoryThatDoesNotExistYet`, `TestRunReturnsWhenTheServerOnTheSocketDoesNotServeTheJournal`, `TestRunReturnsABrokenRuleOfAJournalBehindAProvider`, `TestRunRefusesAURLItCannotParseBeforeServingAnything`, `TestForkTakesAServedPrefixOfOneJournalIntoAnotherWithAnEmptyPrefix`, `TestForkRefusesAJournalInMemoryOnEitherSide`, `TestForkRefusesRootAsTheWriterIntoADirectoryThatIsAnotherUsers`, `TestJournalTestPassesOnADirectory`, `TestJournalTestPassesOnTwoProvidersOfOneStore`, `TestJournalTestReportsWhatAProviderThatBreaksARuleFails`, `TestJournalTestRefusesWhatItCannotRun`.
- `internal/journals/s3/s3_test.go` — `TestEachCallMapsEachAnswerByItsStatusAndCode`, `TestAWriteTheStoreAppliedWhoseAnswerWasDroppedIsNotKnown`, `TestListFailsAtATruncatedPageWithoutAContinuationToken`; `internal/journals/dynamodb/journal_test.go` — `TestAnAnswerNotKnownIsNeitherRefusedNorNotFound`, `TestABodyFoundGoneSendsTheReadBackToItsItem`, `TestBodiesWhoseDeletesFailForGoodAreLeftAndEachNamed`, `TestTrimsGoFourInFlight`.
- `internal/journals/awsclient/client_test.go` — `TestOnlyACallThatRunsOutOfTimeClosesTheIdleConnections`, `TestNoRedirectIsFollowed`, `TestACallOutlivesTheTimeTheSDKsClientGivesOne`; `internal/journals/awsclient/config_test.go` — `TestARequestForCredentialsThatIsNeverAnsweredIsSentAgain`, `TestASourceOfCredentialsThatOffersHTTP2IsSpokenToInHTTP1`, `TestAWindowOfReadsGoesOutAgainOnTheConnectionsOfTheLast`; `internal/journals/s3/s3_test.go` — `TestAStoreThatOffersHTTP2IsSpokenToInHTTP1UnderTheEnvironmentsCABundle`, `TestTheCallsOfASessionsLastMinuteAskForTheNextOnceAndNoneOfThemCutsIt`, `TestASessionThatIsNeverAnsweredIsAskedForAgain`; `internal/journals/dynamodb/journal_test.go` — `TestATableThatOffersHTTP2IsSpokenToInHTTP1UnderTheEnvironmentsCABundle`, `TestADeleteOfABodyOutlivesItsCallAndGivesUpOnABucketThatNeverAnswers`.
- `internal/journals/file/file_test.go` — `TestADeleteOfAKeyThatNamesADirectoryLeavesItAndACreateBelowItSucceeds`, `TestARootRemovedUnderAnOpenJournalAnswersEveryCallNotKnown`, `TestACreateOrAReplaceWhoseStagingFileAnotherOpenSweptIsNotKnown`, `TestACreateIsSeenWholeOrNotAtAll`, `TestAWriterKilledMidWriteLeavesEveryAcknowledgedWriteWholeAndListsNoStagingFile`, `TestACounterRaisedByReplaceThroughTwoRootsOfOneDirectoryEndsExact`, `TestADirectoryThatCannotBeSyncedFailsEveryLaterCall`.
- `journal/remote/remote_test.go` — `TestAJournalsErrorCrossesAsASentinelOnlyFromTheCallThatOwnsIt`, `TestEachCallNamingAnotherStoreIsNotRunAndIsNotKnown`, `TestAReadWhoseBodyIsNotWholeIsNotKnown`, `TestAWriteWhoseBodyIsNotWholeIsNotRun`, `TestAProviderRestartedOnItsOwnStoreIsServedAgainAndOnAnotherIsRefused`, `TestDialRefusesAProviderThatNamesNoStore`, `TestDialWaitsForInfoHalfAMinuteAtMost`, `TestServeReturnsOnlyOnceEveryHandlerHasReturned`, `TestTheStoreChecksCleanupEndsWithinItsBound`, `TestTheKitPassesOverASocketWithTwoClientsOfOneStore`.
- `journal/journaltest/journaltest_test.go` — `TestEveryCheckHasARow`, `TestEachBrokenJournalFailsItsCheck`, `TestTheKitPassesWholeOnTheMemoryJournalWithTwoClientsOfOneStore`, `TestNoCheckEndsWithARuleWhereItsWritesNotKnownLandLater`, `TestAJournalThatBreaksARuleBesideWritesNotKnownFailsItsCheck`, `TestTheRacesOfSettledWritesKeepTheirRuleAfterAWriteNotKnown`, `TestTestRemovesNothingAfterAJournalEndsTheGoroutineOfACheck`, `TestTheKitSendsOnlyNamesOfTheContractAndTheLongestItAllows`; `internal/journals/mem/mem_test.go` — `TestTheKitPassesOnTheMemoryJournal`; `internal/journals/env_test.go` — `TestTheKitPassesOnTheJournalOfTheEnvironment`.
- `examples/journal-sqlite/journal_test.go` — `TestTheKitOnTwoHandlesOfOneFile`, `TestWritesBesideAHeldWriteLockAreNotKnownAndChangeNothing`, `TestReadsBesideAnExclusiveLockUnderARollbackJournalAreNotKnown`, `TestTheStore`; `examples/journal-sqlite/process_test.go` — `TestTheKitOverTheSocketsOfTwoProcessesOnOneFile`; `examples/journal-sqlite/with-kitva.sh` — what the CI job runs against `kitva`.
- `internal/ledger/probe_test.go` — `TestTheProbeFindsEachBrokenRule`, `TestTheProbePassesWhereItsOwnWritesExplainAnAnswer`, `TestTheProbeGivesNoVerdictWhereItsOwnWritesMayExplainAnAnswer`, `TestTheProbeRemovesWhatItWroteOnAWayOutWithoutAVerdict`, `TestTheProbeReturnsWithinTheLocksValidityOnceCancelledOnAJournalThatStopsAnswering`.
