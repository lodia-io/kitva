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

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/sim"
	"go.kitva.io/kitva/journal"
)

type recorded struct {
	mu       sync.Mutex
	restores int
	restored int64
	leases   []*kitvapb.LeaseGrant
	kvs      []*mvccpb.KeyValue
	replayed []int64
}

func (r *recorded) Restore(header *kitvapb.CheckpointHeader, leases []*kitvapb.LeaseGrant, kvs []*mvccpb.KeyValue) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.restores++
	r.restored, r.leases, r.kvs, r.replayed = header.Revision, leases, kvs, nil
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

func (r *recorded) Contents() (*kitvapb.CheckpointHeader, []*kitvapb.LeaseGrant, []*mvccpb.KeyValue) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rev := r.restored
	if n := len(r.replayed); n > 0 {
		rev = r.replayed[n-1]
	}
	return &kitvapb.CheckpointHeader{Revision: rev}, slices.Clone(r.leases), slices.Clone(r.kvs)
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
	errLost  = errors.New("the answer was lost")
	errCut   = errors.New("the journal cannot be reached")
	errBlank = errors.New("the answer's tag is blanked")
	errWrong = errors.New("the answer has a byte changed")
)

type mode int

const (
	hold mode = iota
	strand
	lose
	fail
	blank
	late
	wrong
)

type plan struct {
	op, key   string
	mode      mode
	every     bool
	meanwhile func()
	skip      int
	answer    error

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

func second(p *plan) { p.skip = 1 }

func answering(err error) func(*plan) { return func(p *plan) { p.answer = err } }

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

type sent struct {
	op, key string
	data    string
	tag     string
	at      time.Time
	limit   time.Duration
}

type wire struct {
	journal.Journal
	t     *testing.T
	mu    sync.Mutex
	plans []*plan
	calls []sent
}

func (w *wire) sent(op, key string) []sent {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := &plan{op: op, key: key}
	return slices.DeleteFunc(slices.Clone(w.calls), func(s sent) bool { return !p.matches(s.op, s.key) })
}

func (w *wire) forget() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = nil
}

func (w *wire) heal() {
	w.openAll()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.plans = nil
}

func (w *wire) limits(op, key string) []time.Duration {
	var limits []time.Duration
	for _, s := range w.sent(op, key) {
		limits = append(limits, s.limit)
	}
	return limits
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

func (w *wire) through(ctx context.Context, op, key string, call func() error, landing func()) error {
	return w.writes(ctx, sent{op: op, key: key}, call, landing)
}

func (w *wire) writes(ctx context.Context, s sent, call func() error, landing func()) error {
	op, key := s.op, s.key
	ends, ok := ctx.Deadline()
	if !ok {
		w.t.Errorf("%s:%s was sent with no deadline", op, key)
	}
	s.at, s.limit = time.Now(), time.Until(ends)
	w.mu.Lock()
	w.calls = append(w.calls, s)
	w.mu.Unlock()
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
				landing()
			}()
			if p.answer != nil {
				return p.answer
			}
			return ctx.Err()
		}
	case strand:
		p.mu.Lock()
		p.landing = landing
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
	case blank:
		if err := call(); err != nil {
			return err
		}
		return errBlank
	case wrong:
		if err := call(); err != nil {
			return err
		}
		return errWrong
	case late:
		err := call()
		select {
		case <-p.release:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	default:
		if p.answer != nil {
			return p.answer
		}
		return errCut
	}
}

func (w *wire) Get(ctx context.Context, key string) (data []byte, tag string, err error) {
	err = w.through(ctx, "get", key, func() error {
		var e error
		data, tag, e = w.Journal.Get(ctx, key)
		return e
	}, func() {})
	if errors.Is(err, errBlank) {
		return data, "", nil
	}
	return data, tag, err
}

func (w *wire) Create(ctx context.Context, key string, data []byte) (tag string, err error) {
	err = w.through(ctx, "create", key, func() error {
		var e error
		tag, e = w.Journal.Create(ctx, key, data)
		return e
	}, func() { _, _ = w.Journal.Create(context.Background(), key, data) })
	if errors.Is(err, errBlank) {
		return "", nil
	}
	return tag, err
}

func (w *wire) Replace(ctx context.Context, key string, data []byte, old string) (tag string, err error) {
	err = w.writes(ctx, sent{op: "replace", key: key, data: string(data), tag: old}, func() error {
		var e error
		tag, e = w.Journal.Replace(ctx, key, data, old)
		return e
	}, func() { _, _ = w.Journal.Replace(context.Background(), key, data, old) })
	if errors.Is(err, errBlank) {
		return "", nil
	}
	return tag, err
}

func (w *wire) List(ctx context.Context, dir string) (keys []string, err error) {
	err = w.through(ctx, "list", dir, func() error {
		var e error
		keys, e = w.Journal.List(ctx, dir)
		return e
	}, func() {})
	return keys, err
}

func (w *wire) Delete(ctx context.Context, keys ...string) error {
	return w.through(ctx, "delete", strings.Join(keys, ","), func() error {
		return w.Journal.Delete(ctx, keys...)
	}, func() { _ = w.Journal.Delete(context.Background(), keys...) })
}

func (w *wire) Append(ctx context.Context, log string, index uint64, data []byte) error {
	return w.through(ctx, "append", key(log, "log", index), func() error {
		return w.Journal.Append(ctx, log, index, data)
	}, func() { _ = w.Journal.Append(context.Background(), log, index, data) })
}

func (w *wire) Read(ctx context.Context, log string, index uint64) (data []byte, err error) {
	err = w.through(ctx, "read", key(log, "log", index), func() error {
		var e error
		data, e = w.Journal.Read(ctx, log, index)
		return e
	}, func() {})
	if errors.Is(err, errWrong) {
		data = slices.Clone(data)
		data[len(data)/2] ^= 0x10
		return data, nil
	}
	return data, err
}

func (w *wire) Trim(ctx context.Context, log string, indexes ...uint64) error {
	keys := make([]string, len(indexes))
	for i, n := range indexes {
		keys[i] = key(log, "log", n)
	}
	return w.through(ctx, "trim", strings.Join(keys, ","), func() error {
		return w.Journal.Trim(ctx, log, indexes...)
	}, func() { _ = w.Journal.Trim(context.Background(), log, indexes...) })
}

type slow struct {
	journal.Journal
	reads, writes time.Duration
}

func (s *slow) wait(ctx context.Context, after time.Duration) error {
	select {
	case <-time.After(after):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *slow) Get(ctx context.Context, key string) ([]byte, string, error) {
	if err := s.wait(ctx, s.reads); err != nil {
		return nil, "", err
	}
	return s.Journal.Get(ctx, key)
}

func (s *slow) Create(ctx context.Context, key string, data []byte) (string, error) {
	if err := s.wait(ctx, s.writes); err != nil {
		return "", err
	}
	return s.Journal.Create(ctx, key, data)
}

func (s *slow) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	if err := s.wait(ctx, s.writes); err != nil {
		return "", err
	}
	return s.Journal.Replace(ctx, key, data, tag)
}

func (s *slow) Append(ctx context.Context, log string, index uint64, data []byte) error {
	if err := s.wait(ctx, s.writes); err != nil {
		return err
	}
	return s.Journal.Append(ctx, log, index, data)
}

type harness struct {
	t       *testing.T
	mem     *sim.Shared
	ctx     context.Context
	cancel  context.CancelFunc
	log     *slog.Logger
	ledgers []*Ledger
	wires   []*wire
}

func newHarness(t *testing.T) *harness {
	ctx, cancel := context.WithCancel(context.Background())
	return &harness{t: t, mem: sim.NewShared(), ctx: ctx, cancel: cancel, log: testLog()}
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
	return h.openWith(Config{Prefix: prefix, TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond})
}

func (h *harness) openWith(cfg Config) (*Ledger, *wire) {
	h.t.Helper()
	w := &wire{Journal: h.mem, t: h.t}
	cfg.Journal, cfg.Log = w, h.log
	l, err := Open(h.ctx, cfg)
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
	if broken := h.mem.Broken(); len(broken) > 0 {
		h.t.Errorf("broken: %v", broken)
	}
}

func (h *harness) list(dir string) []string {
	keys, _ := list(context.Background(), h.mem, dir)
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
	h.checkpoint(a, 2)
	a.Release(h.ctx)
	return a
}

func (h *harness) writerToCollect() (*Ledger, *wire) {
	h.t.Helper()
	w, ww := writer(h)
	for rev := int64(2); rev <= 5; rev++ {
		h.must(w.Append(h.ctx, txn(rev)))
		h.must(w.Checkpoint(h.ctx, w.Cut(), &kitvapb.CheckpointHeader{Revision: rev}, nil, nil))
	}
	return w, ww
}

func (h *harness) serveAt(prefix string) (*Ledger, *recorded) {
	h.t.Helper()
	l, _ := h.openAt(prefix)
	state := &recorded{}
	h.must(l.Load(h.ctx, state))
	h.must(<-h.acquire(l, state))
	h.must(l.Begin(h.ctx, state))
	return l, state
}

func (h *harness) forkOn(source, child journal.Journal, from, to string) (*Forked, *recorded, error) {
	state := &recorded{}
	ctx, cancel := context.WithTimeout(h.ctx, time.Hour)
	defer cancel()
	f, err := Fork(ctx, Config{Journal: source, Prefix: from, Log: h.log}, Config{Journal: child, Prefix: to, Log: h.log}, state)
	return f, state, err
}

func (h *harness) fork(from, to string) (*Forked, *recorded) {
	h.t.Helper()
	w := &wire{Journal: h.mem, t: h.t}
	f, state, err := h.forkOn(w, w, from, to)
	h.must(err)
	return f, state
}

func (h *harness) beginBWithAHeldTermStart(a, b *Ledger, bw *wire) *plan {
	h.t.Helper()
	held := bw.on("append", key("t/", "log", 3), strand, meanwhile(func() { h.must(a.Append(h.ctx, txn(3))) }))
	h.must(b.Begin(h.ctx, &recorded{}))
	if b.Loaded() != 4 {
		h.t.Fatalf("B's term start is at %d, want 4", b.Loaded())
	}
	return held
}

func (h *harness) checkpoint(l *Ledger, rev int64) {
	h.t.Helper()
	h.must(l.Checkpoint(h.ctx, l.Cut(), &kitvapb.CheckpointHeader{Revision: rev}, nil, nil))
	h.must(l.Collect(h.ctx))
}
