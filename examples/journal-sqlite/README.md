# journal-sqlite

An example provider of Kitva's journal, written as a third party would write one: a journal in one SQLite file, served as `kitva.journal.v1` on a Unix socket.
It is a Go module of its own, uses `modernc.org/sqlite` (no cgo), and takes from Kitva only the contract (`journal`), the service (`journal/remote`) and the conformance kit (`journal/journaltest`).
Kitva never compiles it.

## Run it beside Kitva

```sh
go build -o journal-sqlite .
./journal-sqlite -file /var/lib/kitva/journal.db -socket /run/kitva/journal.sock &
kitva journal test -journal 'unix:///run/kitva/journal.sock'
kitva run -journal 'unix:///run/kitva/journal.sock?prefix=t1/'
```

Kitva dials the socket and never starts the provider; in a pod the provider is a second container that shares the socket's directory.
Several providers may serve one file, one beside each Kitva process.
A provider stops on SIGTERM and, at its start, removes a socket at its path that no process serves.

`go test -race ./...` runs the kit in process on two handles of one file, the kit over the sockets of two processes on one file, the tests of rule 2 and of the store's identity.
`./with-kitva.sh` runs the rest of CI's job: `kitva journal test` against two providers on one file, a provider restarted under a running `kitva run`, and Kitva's server suite on a provider's socket.

## What the kit cannot check for you

The kit checks every rule a client can see.
A provider must get three more things right on its own, and this one does each so:

1. **Rule 2: a fault is never refused and never not found.**
   A refusal or a not found must come only from the store's answer about committed state; a busy or locked store, a timeout, a cancelled call and any other error are answers not known.
   Here a write is refused only when its statement ran and changed no row, and a read is not found only when its query ran and returned none, so `SQLITE_BUSY`, `SQLITE_LOCKED` and every other error stay not known.
   No client can make a store busy, so the provider tests it itself: `journal_test.go` holds the write lock from a second connection against every write, and an exclusive lock under a rollback journal against every read.
2. **Rule 10: a write is durable once anyone has seen it, within a failure domain the provider states.**
   Here the file is in WAL mode with `synchronous` FULL, so a commit is synced before it is answered and before another connection can read it, and `fullfsync` makes that sync an `F_FULLFSYNC` on macOS.
   The failure domain is one machine: an answered write survives a crash of the process and of the machine, as far as the filesystem keeps what it synced; the file must be on a local filesystem, not NFS.
3. **The store's identity: one store for the process's life.**
   `Info` answers an identity that Kitva sends with every call, and a provider whose store is another runs no call; it must name everything that decides where the data lives, and stay the same across restarts on the same store.
   Here it is a random value kept in the file joined with the file's absolute path, since a copy of the file carries the value too.

One more thing is no rule and still decides whether Kitva can lead on a store: the answer to a standby that asks whether the writer lives is a write of Kitva's lock with a deadline.
SQLite has one write lock and no queue for it, and a connection that finds it taken sleeps and looks again, up to 100 ms at a time, so that write can wait past its deadline behind a stream of other writes.
Here the writes of one process enter the database one at a time, in the order they came; writers in other processes on the file still wait SQLite's way.
