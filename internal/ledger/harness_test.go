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

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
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
	errLost  = errors.New("the answer was lost")
	errCut   = errors.New("the journal cannot be reached")
	errBlank = errors.New("the answer's tag is blanked")
)

type mode int

const (
	hold mode = iota
	strand
	lose
	fail
	blank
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

func skip(n int) func(*plan) { return func(p *plan) { p.skip = n } }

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

type wire struct {
	journal.Journal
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
			if p.answer != nil {
				return p.answer
			}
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
	case blank:
		if err := call(); err != nil {
			return err
		}
		return errBlank
	default:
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
	err = w.through(ctx, "replace", key, func() error {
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

type shared struct {
	*mem.Journal
	mu     sync.Mutex
	broken []string
	landed func(mem.Call)
}

func newShared() *shared {
	s := &shared{Journal: mem.New()}
	s.Before, s.After = s.check, s.after
	return s
}

func (s *shared) onLanded(f func(mem.Call)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.landed = f
}

func (s *shared) after(c mem.Call) error {
	s.mu.Lock()
	f := s.landed
	s.mu.Unlock()
	if f != nil {
		f(c)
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

func (s *shared) check(c mem.Call) error {
	switch c.Op {
	case "replace":
		if c.Tag == "" {
			s.breaks("%s replaced under an empty tag", c.Keys[0])
		}
	case "delete":
		for _, k := range c.Keys {
			if parent, _, ok := strings.CutLast(k, "pins/"); ok {
				s.checkPin(parent, k)
			}
		}
	case "trim":
		if strings.Contains(c.Log, "probe/") {
			return nil
		}
		floor := s.lockOf(c.Log).Floor
		for _, n := range c.Indexes {
			if n > floor {
				s.breaks("%s trimmed while %slock carries floor %d", key(c.Log, "log", n), c.Log, floor)
			}
		}
	}
	return nil
}

func (s *shared) checkPin(parent, pin string) {
	keys, _ := s.List(context.Background(), "")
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
	log     *slog.Logger
	ledgers []*Ledger
	wires   []*wire
}

func newHarness(t *testing.T) *harness {
	ctx, cancel := context.WithCancel(context.Background())
	return &harness{t: t, mem: newShared(), ctx: ctx, cancel: cancel, log: testLog()}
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
	w := &wire{Journal: h.mem}
	l, err := Open(h.ctx, Config{Journal: w, Prefix: prefix, TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: h.log})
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
		h.t.Errorf("broken: %v", h.mem.broken)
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
	h.checkpoint(a, 2, 2)
	a.Release(h.ctx)
	return a
}

func (h *harness) sourceWithAPin() (*Ledger, *wire) {
	h.t.Helper()
	w, ww := h.open()
	h.must(w.Acquire(h.ctx, func() {}))
	h.must(w.Begin(h.ctx, &recorded{}))
	h.must(w.Append(h.ctx, txn(2)))
	h.must(w.Checkpoint(h.ctx, 2, &kitvapb.CheckpointHeader{Revision: 2}, nil, 0, 0))
	_, err := Fork(h.ctx, h.mem, "t/", "x/")
	h.must(err)
	for rev := int64(3); rev <= 5; rev++ {
		h.must(w.Append(h.ctx, txn(rev)))
		h.must(w.Checkpoint(h.ctx, w.Loaded(), &kitvapb.CheckpointHeader{Revision: rev}, nil, 0, 0))
	}
	return w, ww
}

func (h *harness) branchWithACheckpoint() (*Ledger, *wire) {
	h.t.Helper()
	x, xw := h.openAt("x/")
	h.must(x.Load(h.ctx, &recorded{}))
	h.must(x.Acquire(h.ctx, func() {}))
	h.must(x.Begin(h.ctx, &recorded{}))
	h.must(x.Append(h.ctx, txn(10)))
	h.must(x.Checkpoint(h.ctx, x.Loaded(), &kitvapb.CheckpointHeader{Revision: 10}, nil, 0, 0))
	return x, xw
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

func (h *harness) checkpoint(l *Ledger, at uint64, rev int64) {
	h.t.Helper()
	h.must(l.Checkpoint(h.ctx, at, &kitvapb.CheckpointHeader{Revision: rev}, nil, 0, 0))
	h.must(l.Collect(h.ctx))
}
