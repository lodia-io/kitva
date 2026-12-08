// Package ledger keeps Kitva's state in a bucket: a log of segments, checkpoints, and the lock that says who
// may try to write and carries the floor of what has been collected.
//
// Safety rests on the log and the lock's floor. A segment's key is its index, every segment is created with a
// conditional write, and a writer creates them strictly one after another, so a writer whose next index is taken
// has been replaced. A create that lands late can still put a segment back at an index a collection deleted, so
// a collection first raises the lock's floor to what it deletes, a term's first segment is never collected, a
// new writer confirms its first segment with a renewal before it serves, and a reader whose pass started below
// the floor starts over. So no answer, acknowledgement or start rests on any value at an index but the first one
// written there, except on two branches whose names flatten alike, which share one pin. The lock also keeps a
// second writer from trying while the first is alive, and bounds how long the first may answer reads after it has
// stopped renewing.
package ledger

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/encoding/protojson"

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
	// from is the lowest loaded a call of Load started reading from since the last read of the lock that
	// succeeded, MaxUint64 for none; again makes the next call restore the newest checkpoint.
	from  uint64
	again bool

	mu         sync.Mutex
	lock       *kitvapb.Lock
	lockTag    string
	validUntil time.Time
	sinceCkptN int
	sinceCkptB int
	// starts holds the indexes of the terms' first segments, which a collection keeps.
	starts map[uint64]bool
	// want is the floor a collection asks the renewals for; renewed is closed and replaced at each renewal.
	want    uint64
	renewed chan struct{}

	collecting sync.Mutex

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
	l := &Ledger{Config: cfg, id: hex.EncodeToString(raw), from: math.MaxUint64, starts: map[uint64]bool{}, renewed: make(chan struct{}), lost: make(chan struct{})}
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
