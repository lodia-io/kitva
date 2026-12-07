# A checkpoint is one object taken from pointers beside the writes, and a branch is a prefix that names its source and copies nothing

Decided 2026-12-07.
Built, but for the gaps under Consequences; `internal/ledger/ledger.go` holds it (`Checkpoint`, `collect`, `Fork`), `kitva fork` and `POST /checkpoint` call it.

## Decision

- **A checkpoint is one object**, `checkpoint/<index>`: a header (the revision, the log's index, the term, the leases) and every key that lives at that revision, each a length-delimited `mvccpb.KeyValue`.
  It is taken between two batches, where the state and the log's end agree, from pointers, and the upload runs beside the writes.
- **When one is written.**
  Once the log after the last has 4,096 segments (`-checkpoint-segments`), or 64 MiB (`-checkpoint-bytes`) and no less than the state holds, and on `POST /checkpoint` on the admin port.
- **Garbage collection.**
  The two newest checkpoints are kept, and the log after the older of them, so a checkpoint that cannot be read still leaves a start.
  Everything older is deleted after each checkpoint, 100 objects to a request.
- **A branch is a prefix whose `root` object names its source**: `{parent, checkpoint, through}`, the source's newest checkpoint and the last segment of its log.
  It starts from that checkpoint and the source's segments up to `through`, read in place, and writes its own log from `through + 1` under its own prefix.
  A branch is therefore taken at the source's last write, not at its last checkpoint, without asking the source's writer for anything, and copies nothing.
- **A pin keeps what a branch reads.**
  `pins/<branch>` in the source names the checkpoint and the segments the branch reads, and collection never deletes past it; the branch deletes the pin once it has a checkpoint of its own.
- **`kitva fork -from <prefix> -to <prefix>`** makes the branch, in a prefix that is empty.

## Why

- **A checkpoint costs as much as the state is large**, so the log must have grown as much to be worth one.
  A rule of a checkpoint every 512 segments whatever the state's size made a writer holding 200 MiB hold 1.7 GiB.
- **Two checkpoints are kept** because a start must survive the newest being unreadable.
- **A branch that reads its source in place** is ready as soon as its `root` exists: in the lab, registered in 0.2 s with its instance leading at 0.4 s, its prefix holding 7 objects of 765 bytes and the source never asked for anything.

## Rejected

- **A checkpoint at a fixed number of segments.**
- **A branch made by copying a checkpoint**, or taken at the source's last checkpoint, which a source that is not checkpointing would have to be made to write.

## Consequences

- **The pin's gap is open.**
  The pin is written after the source's objects are listed, and a collection that runs between the two can delete what the pin names.
  `Fork` reads the last segment again after pinning and fails if it is gone, which narrows the gap and does not close it; a pin the collector must see before it deletes, or a grace period, would.
- **A checkpoint is built in memory and sent as one `PUT`**: a state of 1 GiB needs 1 GiB more for the moment, and S3's limit for one `PUT` is 5 GiB ([uploading objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UploadingObjects.html)).
  A multipart upload from a stream is the fix.
- **A checkpoint is neither compressed nor incremental.**
- **The collection shares the bucket with the lock's renewal**, and a bucket that stalls under a large delete makes the renewal miss its window ([the lock](the-lock.md)).

## Code

- `internal/ledger/ledger.go` — `Checkpoint`, `collect`, `Fork`, `pinKey`; `proto/kitva/v1/kitva.proto` — `CheckpointHeader` and `Root`.
- `internal/server/server.go` — `checkpoint`, the rule for when one is written; `cmd/kitva/main.go` — `fork`, `POST /checkpoint`.
- `internal/server/takeover_test.go` — `TestACheckpointBoundsTheLog`, `TestABranchSharesNothingItWrites`, `TestAStartThroughRefusedReads`.
