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
	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/bucket"
	"go.kitva.io/kitva/internal/kitvapb"
)

type recorded struct {
	mu       sync.Mutex
	restores int
	restored int64
	replayed []int64
}

func (r *recorded) Restore(header *kitvapb.CheckpointHeader, _ []*mvccpb.KeyValue) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.restores++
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

func (r *recorded) has(rev int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return rev <= r.restored || slices.Contains(r.replayed, rev)
}

func (r *recorded) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return fmt.Sprintf("%d restores, restored %d, replayed %v", r.restores, r.restored, r.replayed)
}

func txn(rev int64) []*kitvapb.Record {
	return []*kitvapb.Record{{Kind: &kitvapb.Record_Txn{Txn: &kitvapb.Txn{Revision: rev}}}}
}

var (
	errLost = errors.New("the answer was lost")
	errCut  = errors.New("the bucket cannot be reached")
)

type mode int

const (
	hold mode = iota
	strand
	lose
	fail
)

type plan struct {
	op, key   string
	mode      mode
	every     bool
	meanwhile func()
	skip      int

	reached     chan struct{}
	reachedOnce sync.Once
	release     chan struct{}
	releaseOnce sync.Once
	used        bool
	mu          sync.Mutex
	landing     func()
}

func every(p *plan) { p.every = true }

func meanwhile(f func()) func(*plan) { return func(p *plan) { p.meanwhile = f } }

func skip(n int) func(*plan) { return func(p *plan) { p.skip = n } }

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

func (p *plan) land() error {
	p.mu.Lock()
	f := p.landing
	p.landing = nil
	p.mu.Unlock()
	if f == nil {
		return errors.New("nothing is stranded")
	}
	f()
	return nil
}

type wire struct {
	bucket.Bucket
	mu    sync.Mutex
	plans []*plan
}

func (w *wire) on(op, key string, m mode, opts ...func(*plan)) *plan {
	p := &plan{op: op, key: key, mode: m, reached: make(chan struct{}), release: make(chan struct{})}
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
		if p.skip > 0 {
			p.skip--
			return nil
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
	p.reachedOnce.Do(func() { close(p.reached) })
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
	case strand:
		p.mu.Lock()
		p.landing = late
		p.mu.Unlock()
		return errLost
	case lose:
		if err := call(); err != nil {
			return err
		}
		select {
		case <-p.release:
		case <-ctx.Done():
		}
		return errLost
	default:
		return errCut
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

type shared struct {
	*bucket.Memory
	mu     sync.Mutex
	broken []string
	landed func(op, key string)
}

func newShared() *shared {
	s := &shared{Memory: bucket.NewMemory()}
	s.Before, s.After = s.check, s.after
	return s
}

func (s *shared) onLanded(f func(op, key string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.landed = f
}

func (s *shared) after(op, key string) error {
	s.mu.Lock()
	f := s.landed
	s.mu.Unlock()
	if f != nil {
		f(op, key)
	}
	return nil
}

func (s *shared) breaks(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.broken = append(s.broken, fmt.Sprintf(format, args...))
}

func (s *shared) lockOf(prefix string) *kitvapb.Lock {
	lock := &kitvapb.Lock{}
	if data, _, err := s.Get(context.Background(), prefix+"lock"); err == nil {
		_ = protojson.Unmarshal(data, lock)
	}
	return lock
}

func (s *shared) check(op, keys string) error {
	if op != "delete" {
		return nil
	}
	for k := range strings.SplitSeq(keys, ",") {
		if i := strings.LastIndex(k, "pins/"); i >= 0 {
			s.checkPin(k[:i], k)
			continue
		}
		i := strings.LastIndex(k, "log/")
		if i < 0 {
			continue
		}
		prefix := k[:i]
		n, _ := index(k)
		if floor := s.lockOf(prefix).Floor; n > floor {
			s.breaks("%s deleted while %slock carries floor %d", k, prefix, floor)
		}
	}
	return nil
}

func (s *shared) checkPin(parent, pin string) {
	keys, _ := s.List(context.Background(), "", "")
	for _, k := range keys {
		child, ok := strings.CutSuffix(k, "root")
		if !ok || pinKey(parent, child) != pin {
			continue
		}
		data, _, _ := s.Get(context.Background(), k)
		root := &kitvapb.Root{}
		_ = protojson.Unmarshal(data, root)
		if floor := s.lockOf(child).Floor; floor < root.Through {
			s.breaks("%s deleted while %slock carries floor %d, below through %d", pin, child, floor, root.Through)
		}
	}
}

type harness struct {
	t       *testing.T
	mem     *shared
	ctx     context.Context
	cancel  context.CancelFunc
	ledgers []*Ledger
	wires   []*wire
}

func newHarness(t *testing.T) *harness {
	ctx, cancel := context.WithCancel(context.Background())
	return &harness{t: t, mem: newShared(), ctx: ctx, cancel: cancel}
}

func testLog() *slog.Logger {
	if os.Getenv("KITVA_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.DiscardHandler)
}

func (h *harness) open() (*Ledger, *wire) {
	h.t.Helper()
	return h.openAt("t/")
}

func (h *harness) openAt(prefix string) (*Ledger, *wire) {
	h.t.Helper()
	w := &wire{Bucket: h.mem}
	l, err := Open(h.ctx, Config{Bucket: w, Prefix: prefix, TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: testLog()})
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
	h.mem.mu.Lock()
	defer h.mem.mu.Unlock()
	if len(h.mem.broken) > 0 {
		h.t.Errorf("deletes below no floor: %v", h.mem.broken)
	}
}

func (h *harness) list(prefix string) []string {
	keys, _ := h.mem.List(context.Background(), prefix, "")
	return keys
}

func (h *harness) acquire(l *Ledger, state State) chan error {
	taken := make(chan error, 1)
	go func() { taken <- l.Acquire(h.ctx, func() { _ = l.Load(h.ctx, state) }) }()
	return taken
}

func (h *harness) sourceUpToA() *Ledger {
	h.t.Helper()
	a, _ := h.open()
	h.must(a.Acquire(h.ctx, func() {}))
	h.must(a.Begin(h.ctx, &recorded{}))
	h.must(a.Append(h.ctx, txn(2)))
	h.checkpoint(a, 2, 2)
	a.Release(h.ctx)
	return a
}

func (h *harness) beginBWithAHeldTermStart(a, b *Ledger, bw *wire) *plan {
	h.t.Helper()
	held := bw.on("create", key("t/", "log", 3), strand, meanwhile(func() { h.must(a.Append(h.ctx, txn(3))) }))
	h.must(b.Begin(h.ctx, &recorded{}))
	if b.Loaded() != 4 {
		h.t.Fatalf("B's term start is at %d, want 4", b.Loaded())
	}
	return held
}

func (h *harness) checkpoint(l *Ledger, at uint64, rev int64) {
	h.t.Helper()
	h.must(l.Checkpoint(h.ctx, at, &kitvapb.CheckpointHeader{Revision: rev}, nil, 0, 0))
	h.must(l.Collect(h.ctx))
}
