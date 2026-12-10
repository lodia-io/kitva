package robustness

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/remote"
)

type Mode int

const (
	Pass Mode = iota
	// Hold keeps the call until Release, then lets it take effect even if its caller has given up.
	Hold
	Fail
	// Lose lets the call take effect and answers with an error.
	Lose
)

func (m Mode) String() string {
	return [...]string{"pass", "hold", "fail", "lose"}[m]
}

var (
	errFailed = errors.New("switch: the call failed before it took effect")
	errLost   = errors.New("switch: the call took effect and its answer was lost")
)

type Call struct {
	Proc    int
	Op      string
	Keys    []string
	Log     string
	Indexes []uint64
}

func (c Call) String() string {
	s := fmt.Sprintf("p%d %s", c.Proc, c.Op)
	if len(c.Keys) > 0 {
		s += " " + strings.Join(c.Keys, ",")
	}
	if c.Log != "" {
		s += fmt.Sprintf(" %s%v", c.Log, c.Indexes)
	}
	return s
}

type Event struct {
	Seq  uint64
	Call Call
	Done bool
	Mode Mode
	Err  string
}

// Store is the journal the test serves to every process: one memory journal behind one switch per process, with the
// record of the first entry at each index of each log and the order in which the calls arrived and were answered.
type Store struct {
	rec      *recorder
	switches []*Switch

	mu     sync.Mutex
	events []Event

	closed  chan struct{}
	serving sync.WaitGroup
}

func NewStore(processes int) *Store {
	s := &Store{rec: &recorder{Journal: mem.New(), first: map[string]map[uint64][]byte{}}, closed: make(chan struct{})}
	for i := range processes {
		s.switches = append(s.switches, &Switch{store: s, proc: i, inner: s.rec, gate: make(chan struct{})})
	}
	return s
}

// Journal is the store as no process sees it, with no switch: the test's own view of what the journal holds.
func (s *Store) Journal() journal.Journal { return s.rec.Journal }

func (s *Store) Switch(i int) *Switch { return s.switches[i] }

// Record returns the first entry at each index of log, in index order from 1, however it was trimmed and appended
// since. It fails if an index is missing.
func (s *Store) Record(log string) ([][]byte, error) { return s.rec.entries(log) }

func (s *Store) Entries(log string) int { return s.rec.count(log) }

func (s *Store) Events() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

func (s *Store) Each(f func(Event)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.events {
		f(e)
	}
}

func (s *Store) Count(skip int, match func(Event) bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.events[skip:] {
		if match(e) {
			n++
		}
	}
	return n
}

func (s *Store) First(skip int, match func(Event) bool) (Event, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.events[skip:] {
		if match(e) {
			return e, true
		}
	}
	return Event{}, false
}

func (s *Store) note(e Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e.Seq = uint64(len(s.events)) + 1
	s.events = append(s.events, e)
}

// Save writes every entry of the record of the log, the lock and the calls into dir, and then fails if the record
// has a hole.
func (s *Store) Save(dir string) error {
	if err := os.MkdirAll(filepath.Join(dir, "log"), 0o700); err != nil {
		return err
	}
	for n, e := range s.rec.all(Prefix) {
		if err := os.WriteFile(filepath.Join(dir, "log", fmt.Sprintf("%020d", n)), e, 0o600); err != nil {
			return err
		}
	}
	if lock, _, err := s.Journal().Get(context.Background(), Prefix+"lock"); err == nil {
		if err := os.WriteFile(filepath.Join(dir, "lock.json"), lock, 0o600); err != nil {
			return err
		}
	}
	var calls strings.Builder
	for _, e := range s.Events() {
		fmt.Fprintf(&calls, "%d %s mode=%s done=%t err=%q\n", e.Seq, e.Call, e.Mode, e.Done, e.Err)
	}
	if err := os.WriteFile(filepath.Join(dir, "calls.txt"), []byte(calls.String()), 0o600); err != nil {
		return err
	}
	_, err := s.Record(Prefix)
	return err
}

func (s *Store) Wait(ctx context.Context, what string, ready func() bool) error {
	for {
		if ready() {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %s: %w", what, context.Cause(ctx))
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (s *Store) Serve(i int, socket string) error {
	_ = os.Remove(socket)
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", socket)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.serving.Go(func() {
		select {
		case <-s.closed:
			cancel()
		case <-ctx.Done():
		}
	})
	s.serving.Go(func() {
		defer cancel()
		_ = remote.Serve(ctx, l, "robustness", "1", func() (journal.Journal, string) { return s.switches[i], "robustness" })
	})
	return nil
}

func (s *Store) Close() {
	select {
	case <-s.closed:
		return
	default:
		close(s.closed)
	}
	for _, sw := range s.switches {
		sw.Release()
	}
	s.serving.Wait()
}

type Switch struct {
	store *Store
	proc  int
	inner journal.Journal

	mu   sync.Mutex
	rule func(Call) Mode
	gate chan struct{}
}

func (w *Switch) Set(rule func(Call) Mode) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.rule = rule
}

func (w *Switch) Always(mode Mode) { w.Set(func(Call) Mode { return mode }) }

func (w *Switch) Release() {
	w.mu.Lock()
	defer w.mu.Unlock()
	close(w.gate)
	w.gate = make(chan struct{})
}

func (w *Switch) decide(c Call) (Mode, chan struct{}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.rule == nil {
		return Pass, nil
	}
	return w.rule(c), w.gate
}

func (w *Switch) do(ctx context.Context, c Call, run func(context.Context) error) error {
	c.Proc = w.proc
	mode, gate := w.decide(c)
	w.store.note(Event{Call: c, Mode: mode})
	var err error
	switch mode {
	case Hold:
		<-gate
		err = run(context.WithoutCancel(ctx))
	case Fail:
		err = errFailed
	case Lose:
		_ = run(ctx)
		err = errLost
	default:
		err = run(ctx)
	}
	w.store.note(Event{Call: c, Done: true, Mode: mode, Err: outcome(err)})
	return err
}

func outcome(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, journal.ErrRefused):
		return "refused"
	case errors.Is(err, journal.ErrNotFound):
		return "not found"
	}
	return err.Error()
}

func (w *Switch) Get(ctx context.Context, key string) (data []byte, tag string, err error) {
	err = w.do(ctx, Call{Op: "get", Keys: []string{key}}, func(ctx context.Context) (err error) {
		data, tag, err = w.inner.Get(ctx, key)
		return err
	})
	return data, tag, err
}

func (w *Switch) Create(ctx context.Context, key string, data []byte) (tag string, err error) {
	err = w.do(ctx, Call{Op: "create", Keys: []string{key}}, func(ctx context.Context) (err error) {
		tag, err = w.inner.Create(ctx, key, data)
		return err
	})
	return tag, err
}

func (w *Switch) Replace(ctx context.Context, key string, data []byte, old string) (tag string, err error) {
	err = w.do(ctx, Call{Op: "replace", Keys: []string{key}}, func(ctx context.Context) (err error) {
		tag, err = w.inner.Replace(ctx, key, data, old)
		return err
	})
	return tag, err
}

func (w *Switch) List(ctx context.Context, dir string) (keys []string, err error) {
	err = w.do(ctx, Call{Op: "list", Keys: []string{dir}}, func(ctx context.Context) (err error) {
		keys, err = w.inner.List(ctx, dir)
		return err
	})
	return keys, err
}

func (w *Switch) Delete(ctx context.Context, keys ...string) error {
	return w.do(ctx, Call{Op: "delete", Keys: keys}, func(ctx context.Context) error {
		return w.inner.Delete(ctx, keys...)
	})
}

func (w *Switch) Append(ctx context.Context, log string, index uint64, data []byte) error {
	return w.do(ctx, Call{Op: "append", Log: log, Indexes: []uint64{index}}, func(ctx context.Context) error {
		return w.inner.Append(ctx, log, index, data)
	})
}

func (w *Switch) Read(ctx context.Context, log string, index uint64) (data []byte, err error) {
	err = w.do(ctx, Call{Op: "read", Log: log, Indexes: []uint64{index}}, func(ctx context.Context) (err error) {
		data, err = w.inner.Read(ctx, log, index)
		return err
	})
	return data, err
}

func (w *Switch) Trim(ctx context.Context, log string, indexes ...uint64) error {
	return w.do(ctx, Call{Op: "trim", Log: log, Indexes: indexes}, func(ctx context.Context) error {
		return w.inner.Trim(ctx, log, indexes...)
	})
}

// recorder keeps the first entry that took effect at each index of each log, which a later append after a trim does
// not replace: it is the log as Kitva's readers count it, and the WAL of the validator.
type recorder struct {
	journal.Journal

	mu    sync.Mutex
	first map[string]map[uint64][]byte
}

func (r *recorder) Append(ctx context.Context, log string, index uint64, data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.Journal.Append(ctx, log, index, data); err != nil {
		return err
	}
	if r.first[log] == nil {
		r.first[log] = map[uint64][]byte{}
	}
	if _, ok := r.first[log][index]; !ok {
		r.first[log][index] = slices.Clone(data)
	}
	return nil
}

func (r *recorder) Trim(ctx context.Context, log string, indexes ...uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.Journal.Trim(ctx, log, indexes...)
}

func (r *recorder) all(log string) map[uint64][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.first[log])
}

func (r *recorder) count(log string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.first[log])
}

func (r *recorder) entries(log string) ([][]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]byte, len(r.first[log]))
	for i := range out {
		e, ok := r.first[log][uint64(i)+1]
		if !ok {
			return nil, fmt.Errorf("the record of %s has %d entries and none at index %d", log, len(r.first[log]), i+1)
		}
		out[i] = e
	}
	return out, nil
}
