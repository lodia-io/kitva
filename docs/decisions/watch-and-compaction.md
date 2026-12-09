# Each watch stream has one queue filled under the lock that makes a revision visible, and history lives in memory back to the compacted revision

Decided 2026-12-07.
Built; `internal/server/watch.go` and `internal/mvcc` hold it.

## Decision

- **History.**
  The state keeps every version of every key back to the compacted revision, and the list of events of every revision after it, each event pointing at the same key-values the state holds.
  A watch from any revision after the compacted one is answered from that list, then from the commits as they come.
- **Order.**
  Each gRPC stream has one queue.
  A commit fills it under the server's lock, in the log's order; a progress request and the periodic progress notifications put their answers on the same queue under the same lock, so a progress answer cannot overtake an event.
- **`prev_kv` is always known**: compaction keeps the newest version at or under the compacted revision, which is the predecessor of any later event.
- **A slow watcher.**
  A stream more than 2^20 responses behind is ended with `ResourceExhausted`; etcd's client opens another and resumes each watch after the last revision it received, which the history can serve.
- **`Compact(rev)` goes through the committer**, drops the versions and events that a read at `rev` or later cannot see, and is not written to the log.
  `kube-apiserver`'s own compactor works unchanged: its transaction on `compact_rev_key` is an ordinary write.
- **A start replays the newest checkpoint, then the segments after it**, whose events become the history again.
  A start can read back only to its checkpoint's revision, which may be earlier or later than what was compacted before; nothing is served that is not known in full.
  A watch that asks for a revision at or before it gets etcd's "required revision has been compacted", and the API server's cache lists again, as after any compaction it missed.
- **One deviation from etcd**: a watch that starts exactly at the compacted revision is refused here and served by etcd.
  `kube-apiserver` starts a watch at a listed revision plus one, so it does not meet it.

## Why

- **`kube-apiserver` relies on the order.**
  It takes a progress notification's revision as "every event up to here has been sent" ([watcher.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go)), and an event that is not a creation must carry `prev_kv` or the watch ends with an error ([event.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/event.go)).
  kine can send a progress notification before the events of its revision, and the API server's cache then drops them for good ([kine#731](https://github.com/k3s-io/kine/issues/731)), whose cause is, in the issue's words, "several layers of buffered channels between the actual backend poll loop, and the GRPC watch server".
  One queue per stream, filled in one place, has no such layers.
- **Nothing polls**: a write is one conditional append, and a watch is fed from the commit itself.
- **A read or a watch behind the compacted revision must fail with etcd's own error**, which becomes HTTP 410 ([errors.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go)).

## Rejected

- **A watch fed by a poll loop through buffered channels**, which is how kine's progress notification came to overtake events.

## Consequences

- **Memory bounds the state and its history.**
  The quota (`-quota-bytes`) counts the keys and values that live; history between two compactions is not counted, so a client that rewrites a large object in a loop for five minutes holds every version until the next compaction.
  Not solved.
- A slow watcher is cut off rather than buffered without bound.
- A watch from before the newest checkpoint's revision cannot be served after a start, which costs the API server a list.

## Code

- `internal/server/watch.go` — the streams and their queues; `internal/mvcc/mvcc.go` — the versions, `Compact`, `CheckRev`.
- `internal/server/server_test.go` — `TestWhatTheAPIServerAsks`, a watch from before a compaction and a compaction ahead of the newest revision; `internal/server/differential_test.go` — the whole watch stream with `prev_kv`, equal to etcd's.
