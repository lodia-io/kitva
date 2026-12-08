package ledger

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"

	"go.kitva.io/kitva/internal/bucket"
	"go.kitva.io/kitva/internal/kitvapb"
)

type recorded struct {
	mu       sync.Mutex
	restored int64
	replayed []int64
}

func (r *recorded) Restore(header *kitvapb.CheckpointHeader, _ []*mvccpb.KeyValue) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.restored, r.replayed = header.Revision, nil
}

func (r *recorded) Replay(segment *kitvapb.Segment) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, record := range segment.Records {
		if t := record.GetTxn(); t != nil {
			r.replayed = append(r.replayed, t.Revision)
		}
	}
}

func (r *recorded) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return fmt.Sprintf("restored %d, replayed %v", r.restored, r.replayed)
}

func txn(rev int64) []*kitvapb.Record {
	return []*kitvapb.Record{{Kind: &kitvapb.Record_Txn{Txn: &kitvapb.Txn{Revision: rev}}}}
}

var errLost = errors.New("the answer was lost")

type mode int

const (
	hold mode = iota
	strand
)

type plan struct {
	op, key   string
	mode      mode
	every     bool
	meanwhile func()

	release     chan struct{}
	releaseOnce sync.Once
	used        bool
}

func every(p *plan) { p.every = true }

func meanwhile(f func()) func(*plan) { return func(p *plan) { p.meanwhile = f } }

func (p *plan) matches(op, key string) bool {
	if p.op != "*" && p.op != op {
		return false
	}
	if prefix, ok := strings.CutSuffix(p.key, "*"); ok {
		return strings.HasPrefix(key, prefix)
	}
	return p.key == key
}

func (p *plan) open() { p.releaseOnce.Do(func() { close(p.release) }) }

type wire struct {
	bucket.Bucket
	mu    sync.Mutex
	plans []*plan
}

func (w *wire) on(op, key string, m mode, opts ...func(*plan)) *plan {
	p := &plan{op: op, key: key, mode: m, release: make(chan struct{})}
	for _, o := range opts {
		o(p)
	}
	w.mu.Lock()
	w.plans = append(w.plans, p)
	w.mu.Unlock()
	return p
}

func (w *wire) pick(op, key string) *plan {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, p := range w.plans {
		if p.used || !p.matches(op, key) {
			continue
		}
		p.used = !p.every
		return p
	}
	return nil
}

func (w *wire) openAll() {
	w.mu.Lock()
	plans := slices.Clone(w.plans)
	w.mu.Unlock()
	for _, p := range plans {
		p.open()
	}
}

func (w *wire) through(ctx context.Context, op, key string, call func() error, late func()) error {
	p := w.pick(op, key)
	if p == nil {
		return call()
	}
	if p.meanwhile != nil {
		p.meanwhile()
	}
	switch p.mode {
	case hold:
		select {
		case <-p.release:
			return call()
		case <-ctx.Done():
			go func() {
				<-p.release
				late()
			}()
			return ctx.Err()
		}
	default:
		return errLost
	}
}

func (w *wire) Get(ctx context.Context, key string) (data []byte, tag string, err error) {
	err = w.through(ctx, "get", key, func() error {
		var e error
		data, tag, e = w.Bucket.Get(ctx, key)
		return e
	}, func() {})
	return data, tag, err
}

func (w *wire) PutIfAbsent(ctx context.Context, key string, data []byte) (tag string, err error) {
	err = w.through(ctx, "create", key, func() error {
		var e error
		tag, e = w.Bucket.PutIfAbsent(ctx, key, data)
		return e
	}, func() { _, _ = w.Bucket.PutIfAbsent(context.Background(), key, data) })
	return tag, err
}

func (w *wire) PutIfMatch(ctx context.Context, key string, data []byte, old string) (tag string, err error) {
	err = w.through(ctx, "replace", key, func() error {
		var e error
		tag, e = w.Bucket.PutIfMatch(ctx, key, data, old)
		return e
	}, func() { _, _ = w.Bucket.PutIfMatch(context.Background(), key, data, old) })
	return tag, err
}

func (w *wire) List(ctx context.Context, prefix, after string) (keys []string, err error) {
	err = w.through(ctx, "list", prefix, func() error {
		var e error
		keys, e = w.Bucket.List(ctx, prefix, after)
		return e
	}, func() {})
	return keys, err
}

func (w *wire) Delete(ctx context.Context, keys ...string) error {
	return w.through(ctx, "delete", strings.Join(keys, ","), func() error {
		return w.Bucket.Delete(ctx, keys...)
	}, func() { _ = w.Bucket.Delete(context.Background(), keys...) })
}

type harness struct {
	t       *testing.T
	mem     *bucket.Memory
	ctx     context.Context
	cancel  context.CancelFunc
	ledgers []*Ledger
	wires   []*wire
}

func newHarness(t *testing.T) *harness {
	ctx, cancel := context.WithCancel(context.Background())
	return &harness{t: t, mem: bucket.NewMemory(), ctx: ctx, cancel: cancel}
}

func testLog() *slog.Logger {
	if os.Getenv("KITVA_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.DiscardHandler)
}

func (h *harness) open() (*Ledger, *wire) {
	h.t.Helper()
	w := &wire{Bucket: h.mem}
	l, err := Open(h.ctx, Config{Bucket: w, Prefix: "t/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: testLog()})
	if err != nil {
		h.t.Fatal(err)
	}
	h.ledgers = append(h.ledgers, l)
	h.wires = append(h.wires, w)
	return l, w
}

func (h *harness) must(err error) {
	h.t.Helper()
	if err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) close() {
	for _, w := range h.wires {
		w.openAll()
	}
	h.cancel()
	synctest.Wait()
	for _, l := range h.ledgers {
		l.Abandon()
	}
}

func (h *harness) checkpoint(l *Ledger, at uint64, rev int64) {
	h.t.Helper()
	h.must(l.Checkpoint(h.ctx, at, &kitvapb.CheckpointHeader{Revision: rev}, nil, 0, 0))
}
