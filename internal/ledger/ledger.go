// Package ledger keeps Kitva's state in a bucket: a log of segments, checkpoints, and the lock that says who
// may try to write.
//
// Safety rests on the log alone: a segment's key is its index, every segment is created with a conditional
// write, and a writer creates them strictly one after another. So each index holds one value for good, and a
// writer whose next index is taken has been replaced. The lock only keeps a second writer from trying while the
// first is alive, and bounds how long the first may answer reads after it has stopped renewing.
package ledger

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/bucket"
	"go.kitva.io/kitva/internal/kitvapb"
)

var ErrFenced = errors.New("ledger: another writer has taken the log")

// State is what a ledger loads a bucket's content into.
type State interface {
	// Restore replaces the state with a checkpoint's.
	Restore(header *kitvapb.CheckpointHeader, kvs []*mvccpb.KeyValue)
	// Replay applies one segment of the log.
	Replay(segment *kitvapb.Segment)
}

type Config struct {
	Bucket bucket.Bucket
	// Prefix ends with a slash.
	Prefix string
	// TTL is how long a lock stays valid after its last renewal; Renew is how often it is renewed.
	TTL, Renew time.Duration
	Log        *slog.Logger
}

type Ledger struct {
	Config
	id   string
	root *kitvapb.Root

	// loaded is the index of the last segment the state holds; restored says a checkpoint was looked for.
	loaded   atomic.Uint64
	restored bool
	term     atomic.Uint64
	// seen is the highest term among the checkpoint and the segments loaded.
	seen uint64

	mu          sync.Mutex
	lock        *kitvapb.Lock
	lockTag     string
	validUntil  time.Time
	sinceCkptN  int
	sinceCkptB  int
	checkpoints int

	lost     chan struct{}
	lostOnce sync.Once
	stop     context.CancelFunc
	done     chan struct{}
}

func key(prefix, kind string, index uint64) string {
	return fmt.Sprintf("%s%s/%020d", prefix, kind, index)
}

func index(key string) (uint64, error) {
	return strconv.ParseUint(key[strings.LastIndexByte(key, '/')+1:], 10, 64)
}

// Open checks that the bucket refuses what it must refuse and reads the prefix's root, if it is a branch.
func Open(ctx context.Context, cfg Config) (*Ledger, error) {
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	l := &Ledger{Config: cfg, id: hex.EncodeToString(raw), lost: make(chan struct{})}
	if err := l.probe(ctx); err != nil {
		return nil, err
	}
	data, err := l.get(ctx, cfg.Prefix+"root")
	switch {
	case err == nil:
		l.root = &kitvapb.Root{}
		if err := protojson.Unmarshal(data, l.root); err != nil {
			return nil, fmt.Errorf("ledger: root: %w", err)
		}
	case !errors.Is(err, bucket.ErrNotFound):
		return nil, err
	}
	return l, nil
}

// probe proves that the bucket enforces both conditions: one that ignores them would let two writers in.
func (l *Ledger) probe(ctx context.Context) error {
	k := l.Prefix + "probe/" + l.id
	defer func() { _ = l.Bucket.Delete(context.WithoutCancel(ctx), k) }()
	if _, err := l.Bucket.PutIfAbsent(ctx, k, []byte("1")); err != nil {
		return fmt.Errorf("ledger: probe: %w", err)
	}
	if _, err := l.Bucket.PutIfAbsent(ctx, k, []byte("2")); !errors.Is(err, bucket.ErrPrecondition) {
		return fmt.Errorf("ledger: the bucket let an existing object be created again (%w)", err)
	}
	if _, err := l.Bucket.PutIfMatch(ctx, k, []byte("3"), `"0"`); !errors.Is(err, bucket.ErrPrecondition) {
		return fmt.Errorf("ledger: the bucket let an object be replaced under a tag it does not have (%w)", err)
	}
	return nil
}

func (l *Ledger) ID() string     { return l.id }
func (l *Ledger) Term() uint64   { return l.term.Load() }
func (l *Ledger) Loaded() uint64 { return l.loaded.Load() }

// Lost is closed once another writer has taken the log or the lock.
func (l *Ledger) Lost() <-chan struct{} { return l.lost }

func (l *Ledger) fenced(why string) {
	l.lostOnce.Do(func() {
		l.Log.Error("superseded", "why", why)
		close(l.lost)
	})
}

// retry reads until a read succeeds or finds nothing, as Append writes: a read changes nothing, and one refused,
// as a table refuses reads past its throughput, may pass a moment later.
func retry[T any](ctx context.Context, l *Ledger, key string, read func() (T, error)) (T, error) {
	for wait := 20 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		v, err := read()
		if err == nil || errors.Is(err, bucket.ErrNotFound) {
			return v, err
		}
		l.Log.WarnContext(ctx, "the bucket cannot be read", "key", key, "err", err)
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case <-time.After(wait):
		}
	}
}

func (l *Ledger) get(ctx context.Context, key string) ([]byte, error) {
	return retry(ctx, l, key, func() ([]byte, error) {
		data, _, err := l.Bucket.Get(ctx, key)
		return data, err
	})
}

func (l *Ledger) list(ctx context.Context, prefix, after string) ([]string, error) {
	return retry(ctx, l, prefix, func() ([]string, error) { return l.Bucket.List(ctx, prefix, after) })
}

// Valid says whether the lock's last renewal still covers this moment.
func (l *Ledger) Valid() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return time.Now().Before(l.validUntil)
}

// Load brings the state up to the end of the log as the bucket holds it now: the newest checkpoint on the
// first call, then every segment after it.
func (l *Ledger) Load(ctx context.Context, state State) error {
	if !l.restored {
		if err := l.restore(ctx, state); err != nil {
			return err
		}
		l.restored = true
	}
	for {
		prefix := l.Prefix
		if l.root != nil && l.loaded.Load() < l.root.Through {
			prefix = l.root.Parent
		}
		keys, err := l.list(ctx, prefix+"log/", key(prefix, "log", l.loaded.Load()))
		if err != nil {
			return err
		}
		if prefix != l.Prefix {
			for i, k := range keys {
				if n, _ := index(k); n > l.root.Through {
					keys = keys[:i]
					break
				}
			}
			if len(keys) == 0 {
				return fmt.Errorf("ledger: the branch's source lacks segments after %d", l.loaded.Load())
			}
		}
		if len(keys) == 0 {
			return nil
		}
		for len(keys) > 0 {
			n := min(len(keys), 64)
			segments := make([]*kitvapb.Segment, n)
			sizes := make([]int, n)
			g, gctx := errgroup.WithContext(ctx)
			g.SetLimit(16)
			for i, k := range keys[:n] {
				g.Go(func() error {
					data, err := l.get(gctx, k)
					if err != nil {
						return fmt.Errorf("ledger: %s: %w", k, err)
					}
					segments[i], sizes[i] = &kitvapb.Segment{}, len(data)
					return proto.Unmarshal(data, segments[i])
				})
			}
			if err := g.Wait(); err != nil {
				return err
			}
			for i, segment := range segments {
				if n, err := index(keys[i]); err != nil || n != l.loaded.Load()+1 {
					return fmt.Errorf("ledger: the log has %s where segment %d should be", keys[i], l.loaded.Load()+1)
				}
				state.Replay(segment)
				l.seen = max(l.seen, segment.Term)
				l.loaded.Add(1)
				l.sinceCkptN++
				l.sinceCkptB += sizes[i]
			}
			keys = keys[n:]
		}
	}
}

func (l *Ledger) restore(ctx context.Context, state State) error {
	keys, err := l.list(ctx, l.Prefix+"checkpoint/", "")
	if err != nil {
		return err
	}
	l.checkpoints = len(keys)
	var k string
	switch {
	case len(keys) > 0:
		k = keys[len(keys)-1]
	case l.root != nil && l.root.Checkpoint > 0:
		k = key(l.root.Parent, "checkpoint", l.root.Checkpoint)
	default:
		return nil
	}
	data, err := l.get(ctx, k)
	if err != nil {
		return fmt.Errorf("ledger: %s: %w", k, err)
	}
	in := bufio.NewReader(bytes.NewReader(data))
	opts := protodelim.UnmarshalOptions{MaxSize: -1}
	header := &kitvapb.CheckpointHeader{}
	if err := opts.UnmarshalFrom(in, header); err != nil {
		return fmt.Errorf("ledger: %s: %w", k, err)
	}
	kvs := make([]*mvccpb.KeyValue, header.Keys)
	for i := range kvs {
		kvs[i] = &mvccpb.KeyValue{}
		if err := opts.UnmarshalFrom(in, kvs[i]); err != nil {
			return fmt.Errorf("ledger: %s: key %d: %w", k, i, err)
		}
	}
	state.Restore(header, kvs)
	debug.FreeOSMemory()
	l.loaded.Store(header.LogIndex)
	l.seen = header.Term
	l.Log.InfoContext(ctx, "checkpoint restored", "key", k, "revision", header.Revision, "keys", header.Keys)
	return nil
}

func (l *Ledger) writeLock(ctx context.Context, lock *kitvapb.Lock, tag string) (string, error) {
	data, err := protojson.Marshal(lock)
	if err != nil {
		return "", err
	}
	if tag == "" {
		return l.Bucket.PutIfAbsent(ctx, l.Prefix+"lock", data)
	}
	return l.Bucket.PutIfMatch(ctx, l.Prefix+"lock", data, tag)
}

// Acquire returns once this ledger holds the lock. It takes a lock that is absent or released at once, and one
// that is held only after it has watched it stay unrenewed for as long as the lock says it is valid. While it
// waits it calls waiting, which may bring the state closer to the log's end.
func (l *Ledger) Acquire(ctx context.Context, waiting func()) error {
	var seen, waitingFor string
	var since time.Time
	for {
		data, tag, err := l.Bucket.Get(ctx, l.Prefix+"lock")
		held := &kitvapb.Lock{}
		switch {
		case errors.Is(err, bucket.ErrNotFound):
			tag = ""
		case err != nil:
			l.Log.WarnContext(ctx, "the lock cannot be read", "err", err)
			tag = "?"
		default:
			if err := protojson.Unmarshal(data, held); err != nil {
				return fmt.Errorf("ledger: lock: %w", err)
			}
			if tag != seen {
				seen, since = tag, time.Now()
				if !held.Released && held.Holder != waitingFor {
					waitingFor = held.Holder
					l.Log.InfoContext(ctx, "the lock is held; standing by", "holder", held.Holder, "term", held.Term)
				}
			}
		}
		if tag == "" || tag != "?" && (held.Released || time.Since(since) >= time.Duration(held.TtlMs)*time.Millisecond) {
			sent := time.Now()
			mine := &kitvapb.Lock{Holder: l.id, Term: held.Term + 1, TtlMs: l.TTL.Milliseconds()}
			newTag, err := l.writeLock(ctx, mine, tag)
			if err == nil {
				l.mu.Lock()
				l.lock, l.lockTag, l.validUntil = mine, newTag, sent.Add(l.TTL-l.margin())
				l.mu.Unlock()
				l.term.Store(mine.Term)
				l.Log.InfoContext(ctx, "the lock is taken", "term", mine.Term, "after", held.Holder, "released", held.Released)
				return nil
			}
			if !errors.Is(err, bucket.ErrPrecondition) {
				l.Log.WarnContext(ctx, "the lock cannot be written", "err", err)
			}
			continue
		}
		waiting()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(l.TTL / 12):
		}
	}
}

func (l *Ledger) margin() time.Duration { return l.TTL / 6 }

// Begin makes this ledger the log's writer: it loads what is left of the log, creates the term's first
// segment, which bars every earlier writer from the log, and starts renewing the lock.
func (l *Ledger) Begin(ctx context.Context, state State) error {
	for {
		if err := l.Load(ctx, state); err != nil {
			return err
		}
		if l.seen > l.term.Load() {
			l.fenced("the log holds term " + strconv.FormatUint(l.seen, 10))
			return ErrFenced
		}
		err := l.Append(ctx, []*kitvapb.Record{{Kind: &kitvapb.Record_TermStart{TermStart: &kitvapb.TermStart{}}}})
		if err == nil {
			break
		}
		if !errors.Is(err, errTaken) {
			return err
		}
	}
	rctx, stop := context.WithCancel(context.WithoutCancel(ctx))
	l.stop, l.done = stop, make(chan struct{})
	go l.renew(rctx)
	return nil
}

var errTaken = errors.New("ledger: the index is taken")

// Append writes the next segment and returns once the bucket holds it. ErrFenced means another writer's
// segment is there instead, and this ledger must not be used again.
func (l *Ledger) Append(ctx context.Context, records []*kitvapb.Record) error {
	data, err := proto.Marshal(&kitvapb.Segment{Term: l.term.Load(), Writer: l.id, Records: records})
	if err != nil {
		return err
	}
	k := key(l.Prefix, "log", l.loaded.Load()+1)
	for wait := 20 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		_, err := l.Bucket.PutIfAbsent(ctx, k, data)
		if errors.Is(err, bucket.ErrPrecondition) {
			var got []byte
			if got, _, err = l.Bucket.Get(ctx, k); err == nil {
				if !bytes.Equal(got, data) {
					if l.done == nil {
						return errTaken
					}
					l.fenced("segment " + k + " is another writer's")
					return ErrFenced
				}
			}
		}
		if err == nil {
			l.loaded.Add(1)
			l.mu.Lock()
			l.sinceCkptN++
			l.sinceCkptB += len(data)
			l.mu.Unlock()
			return nil
		}
		l.Log.WarnContext(ctx, "a segment cannot be written", "key", k, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.lost:
			return ErrFenced
		case <-time.After(wait):
		}
	}
}

func (l *Ledger) renew(ctx context.Context) {
	defer close(l.done)
	wait := l.Renew
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.lost:
			return
		case <-time.After(wait):
		}
		l.mu.Lock()
		next := proto.Clone(l.lock).(*kitvapb.Lock)
		tag := l.lockTag
		l.mu.Unlock()
		next.Seq++
		sent := time.Now()
		rctx, cancel := context.WithTimeout(ctx, l.TTL/2)
		newTag, err := l.writeLock(rctx, next, tag)
		if errors.Is(err, bucket.ErrPrecondition) {
			var data []byte
			if data, newTag, err = l.Bucket.Get(rctx, l.Prefix+"lock"); err == nil {
				now := &kitvapb.Lock{}
				if protojson.Unmarshal(data, now) != nil || !proto.Equal(now, next) {
					cancel()
					l.fenced("the lock is " + now.Holder + "'s, term " + strconv.FormatUint(now.Term, 10))
					return
				}
			}
		}
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				l.Log.WarnContext(ctx, "the lock cannot be renewed", "err", err)
			}
			wait = l.Renew / 4
			continue
		}
		l.mu.Lock()
		l.lock, l.lockTag, l.validUntil = next, newTag, sent.Add(l.TTL-l.margin())
		l.mu.Unlock()
		wait = l.Renew
	}
}

// Abandon stops the renewal and leaves the lock to run out, as a crash would.
func (l *Ledger) Abandon() {
	if l.stop != nil {
		l.stop()
		<-l.done
	}
}

// Release stops the renewal and marks the lock released, so that the next writer need not wait.
func (l *Ledger) Release(ctx context.Context) {
	if l.stop == nil {
		return
	}
	l.stop()
	<-l.done
	select {
	case <-l.lost:
		return
	default:
	}
	l.mu.Lock()
	l.validUntil = time.Time{}
	last := proto.Clone(l.lock).(*kitvapb.Lock)
	tag := l.lockTag
	l.mu.Unlock()
	last.Released = true
	last.Seq++
	if _, err := l.writeLock(ctx, last, tag); err != nil {
		l.Log.WarnContext(ctx, "the lock was not released", "err", err)
		return
	}
	l.Log.InfoContext(ctx, "the lock is released")
}

// SinceCheckpoint returns how many segments and bytes of log a start would replay now.
func (l *Ledger) SinceCheckpoint() (segments, size int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sinceCkptN, l.sinceCkptB
}

// Checkpoint writes the state as of the segment at index, then deletes what no start needs any more: all but
// the two newest checkpoints, and the log up to the older of them, except what a branch has pinned.
func (l *Ledger) Checkpoint(ctx context.Context, at uint64, header *kitvapb.CheckpointHeader, kvs []*mvccpb.KeyValue, segments, size int) error {
	header.LogIndex, header.Term, header.Keys = at, l.term.Load(), int64(len(kvs))
	need := proto.Size(header) + binary.MaxVarintLen64
	for _, kv := range kvs {
		need += proto.Size(kv) + binary.MaxVarintLen64
	}
	var buf bytes.Buffer
	buf.Grow(need)
	if _, err := protodelim.MarshalTo(&buf, header); err != nil {
		return err
	}
	for _, kv := range kvs {
		if _, err := protodelim.MarshalTo(&buf, kv); err != nil {
			return err
		}
	}
	if _, err := l.Bucket.PutIfAbsent(ctx, key(l.Prefix, "checkpoint", at), buf.Bytes()); err != nil && !errors.Is(err, bucket.ErrPrecondition) {
		return err
	}
	l.mu.Lock()
	l.sinceCkptN -= segments
	l.sinceCkptB -= size
	l.mu.Unlock()
	l.Log.InfoContext(ctx, "checkpoint written", "index", at, "revision", header.Revision, "keys", len(kvs), "bytes", buf.Len())
	buf = bytes.Buffer{}
	debug.FreeOSMemory()
	if l.root != nil {
		if err := l.Bucket.Delete(ctx, pinKey(l.root.Parent, l.Prefix)); err != nil {
			return err
		}
	}
	return l.collect(ctx)
}

func (l *Ledger) collect(ctx context.Context) error {
	checkpoints, err := l.Bucket.List(ctx, l.Prefix+"checkpoint/", "")
	if err != nil {
		return err
	}
	if len(checkpoints) < 2 {
		return nil
	}
	floor, _ := index(checkpoints[len(checkpoints)-2])
	pinned := map[uint64]bool{}
	pins, err := l.Bucket.List(ctx, l.Prefix+"pins/", "")
	if err != nil {
		return err
	}
	for _, k := range pins {
		data, _, err := l.Bucket.Get(ctx, k)
		if err != nil {
			return err
		}
		pin := &kitvapb.Root{}
		if err := protojson.Unmarshal(data, pin); err != nil {
			return fmt.Errorf("ledger: %s: %w", k, err)
		}
		pinned[pin.Checkpoint] = true
		floor = min(floor, pin.Checkpoint)
	}
	var drop []string
	for _, k := range checkpoints[:len(checkpoints)-2] {
		if n, _ := index(k); !pinned[n] {
			drop = append(drop, k)
		}
	}
	segments, err := l.Bucket.List(ctx, l.Prefix+"log/", "")
	if err != nil {
		return err
	}
	for _, k := range segments {
		if n, _ := index(k); n > floor {
			break
		}
		drop = append(drop, k)
	}
	if len(drop) == 0 {
		return nil
	}
	l.Log.InfoContext(ctx, "collecting", "objects", len(drop), "log floor", floor)
	// Thousands of deletes in one request kept RustFS from answering the lock's renewal for seconds.
	for len(drop) > 0 {
		n := min(len(drop), 100)
		if err := l.Bucket.Delete(ctx, drop[:n]...); err != nil {
			return err
		}
		drop = drop[n:]
	}
	return nil
}

func pinKey(parent, child string) string {
	return parent + "pins/" + strings.ReplaceAll(strings.TrimSuffix(child, "/"), "/", "_")
}

// Fork makes child a branch of parent as the bucket holds it now: parent's newest checkpoint and the log after
// it, none of it copied. A pin in parent keeps those objects until the branch has a checkpoint of its own.
func Fork(ctx context.Context, b bucket.Bucket, parent, child string) (*kitvapb.Root, error) {
	root := &kitvapb.Root{Parent: parent}
	checkpoints, err := b.List(ctx, parent+"checkpoint/", "")
	if err != nil {
		return nil, err
	}
	if len(checkpoints) > 0 {
		root.Checkpoint, _ = index(checkpoints[len(checkpoints)-1])
	}
	segments, err := b.List(ctx, parent+"log/", key(parent, "log", root.Checkpoint))
	if err != nil {
		return nil, err
	}
	root.Through = root.Checkpoint
	if len(segments) > 0 {
		root.Through, _ = index(segments[len(segments)-1])
	}
	if root.Through == 0 {
		return nil, errors.New("ledger: the source has no log")
	}
	data, err := protojson.Marshal(root)
	if err != nil {
		return nil, err
	}
	if _, err := b.PutIfAbsent(ctx, pinKey(parent, child), data); err != nil {
		return nil, fmt.Errorf("ledger: pin: %w", err)
	}
	if _, _, err := b.Get(ctx, key(parent, "log", root.Through)); err != nil {
		return nil, fmt.Errorf("ledger: the source moved on while it was pinned: %w", err)
	}
	if _, err := b.PutIfAbsent(ctx, child+"root", data); err != nil {
		return nil, fmt.Errorf("ledger: root: %w", err)
	}
	return root, nil
}
