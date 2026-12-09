# Todo

Findings that lie outside the change that found them, and every workaround, by area.
A workaround also has a `// @todo` comment at its site that says what to undo.
The rule is in [CONTRIBUTING.md](CONTRIBUTING.md).

## `kitva run` and `kitva fork`

- A prefix placed inside another prefix's `checkpoint/`, `pins/`, `log/` or `probe/` breaks that tenant.
  `kitva fork -from t/ -to t/checkpoint/` puts the branch's `root` among the source's checkpoints, and the source's later starts fail.
  On the directory journal a prefix `t/lock/` or `t/root/` beside the prefix `t/` does it too: one's key is the other's directory, and whichever starts second never serves.
  Whether `journals.Parse` refuses a prefix with such a segment is open.
- No length of a name is stated, and `journals.Parse` takes a prefix of any length: `kitva run` waits for ever on one its journal cannot hold.
  The directory journal holds a segment of 255 bytes, an upper-case letter counting two; S3 holds a key of 1,024 bytes, and the probe's longest is 47 past the prefix; `kitva fork` makes the branch's whole prefix one segment, its pin's name.
  Whether the contract states a length, `Parse` refuses a longer prefix and the kit writes names that long is open.
- `Fork` refuses a branch's prefix that holds a lock, but not a node that starts on that prefix while the fork runs: one that read `root` as absent serves the prefix's own log, and the next node there reads the source's log through `through` in place of it.
- A node whose `Begin` fails after it took the lock, on a stop among others, leaves the lock to run out: `Release` returns at once when the renewals never started, so the next node waits one validity.
- `-lock-ttl` and `-lock-renew` take any duration: with a validity of zero or less no node ever serves, and the probe's cleanup is sent under a context that has ended, so it removes nothing where the journal looks at its context; the directory journal does not.
- The provider's name and version are logged once, when the journal is open.
  Its store's identity is not logged, and none of the three is in `/metrics`.

## The probe

- A start killed inside the probe leaves the probe's objects, up to 400 KiB, under `<prefix>probe/<id>/`.
  Nothing sweeps `probe/`, whose levels are deeper than any directory Kitva lists.
- The probe's cleanup, one `Delete` and one `Trim`, is sent once: a cleanup whose answer is not known leaves the probe's objects under `<prefix>probe/<id>/` as well.

## The S3 journal

- `List` goes through the SDK's paginator without `StopOnDuplicateToken`: a store that repeats its continuation token loops until the context ends.
- A per-key `NoSuchKey` inside the answer of a `DeleteObjects`, which S3 never sends and an S3-compatible store might, is reported as a key not deleted.
- A 2xx with no body from something that is not the store reads as the store's answer: an empty listing, and a delete that landed.
- The fake in `internal/journals/s3/s3_test.go` answers 409 only to two `If-Match` writes in flight together.
  It does not answer AWS's 409 for an `If-None-Match` write beside a delete, nor its 404 for an `If-Match` write beside one.
  Its code for a cut body, `IncompleteBody`, is not checked against AWS's list.

## The DynamoDB journal

- Nothing of its layout, its trims' adaptive mode or its spellings of errors has run against AWS.
- A body is left in the bucket, named by no item, when a `DeleteItem`'s answer is lost after it landed, when a large write's `PutItem` never landed, when a `Replace`'s answer is lost after it landed, when the delete of a replaced body fails, and when the process dies between an item's write or delete and the delete of the body it replaced or named.
  A body whose delete fails three times is named in the error and left.
  Nothing sweeps `large/`.
- A 2xx with no body from something that is not the store reads as the store's answer: an absent item, an empty listing, and a write that landed.
- A run of the kit leaves in the bucket the bodies its cancelled writes staged, 96 MiB on the fake.
- A body's delete that runs after its call was cancelled has no deadline of its own, so a bucket that takes the request and never answers holds the call.
- The lab's `bucket_list` in `lab/run.py` reads the table's items by attribute name, unchecked against the layout of an entry's item, and the lab runs on DynamoDB only in AWS.

## The directory journal

- It never removes a directory.
  Each start's probe leaves four empty ones under `<prefix>probe/<id>/`, and a deleted tenant's tree stays as empty directories.
- A root renamed away under a running process goes on answering from its own tree, creates, appends and a replace under a held tag among them, while a journal opened at the path answers from another.
  Only an answer from an absence checks the root, and closing this needs a `stat` before every answer.
- A file that an outsider replaces with an empty directory between a delete's `Lstat` and its `Remove` is removed, since `os.Root.Remove` falls back to `rmdir`.
- A directory removed from outside under a running journal makes the creates into it not known until the journal is opened again, and one made again by a deeper first use leaves its entry in its parent unsynced.
- A process stopped while it holds a directory's `flock` blocks every replace, delete and trim there until it resumes or dies.
- No test names a filesystem, and none loses power: ext4, XFS, btrfs, APFS and the durability of a write through a power loss are not tested.
- `kitva fork` on this journal can make its pin and the branch's `root` durable over a checkpoint of the source that a power loss then loses, on a filesystem that does not order directory syncs.
  The branch then never starts and its pin holds the source's log; suspected, not shown, and btrfs and APFS are the ones not shown to order them.
- A failed directory sync fails only the later calls of the same journal value: a call in flight beside it, and other processes on the directory, do not learn of it.
  The test of it makes the directory unopenable by its mode and does not make `fsync` fail, and a first use of a directory that syncs no parent has no test.

## Providers and the kit

- A server on the socket that speaks no gRPC at all reads as not known, so `kitva run` waits on it.
- `List` over the socket is one message, so a listing past about 4 MiB, gRPC's default limit, is not known; Kitva lists small directories.
- The reconnect backoff's cap of a second in `remote.Dial` has no test.
- The kit cannot remove a write, cancelled or answered not known, that lands after it has ended.
- A journal that answers not known in each of a check's three tries gets `error` from the kit and no verdict.
  A model of every check's calls, as the races have, would give one.

## The example provider

- A file replaced at its path under a running `journal-sqlite` is served under the identity taken at start, since `database/sql` may open its next connection to the new file.
- A body past SQLite's limit of 1 GB, an index at or above 2^63, which `database/sql` does not bind, a `Delete` of more than 32,766 keys and a `Trim` of more than 32,765 indexes answer not known.
- The provider processes its test starts outlive a `go test` killed by its timeout, whose cleanups do not run.
- Only the writes of one `journal-sqlite` process take turns: a writer in another process on the file waits by SQLite's sleeps, up to 100 ms at a time, and a renewal of the lock can wait past its deadline there.
- Its CI job has not run: the sync's cost on Linux, the runner's two cores and `modernc.org/sqlite` under the race detector there are untried.
