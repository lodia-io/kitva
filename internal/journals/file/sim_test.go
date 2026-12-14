package file

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anishathalye/porcupine"

	"go.kitva.io/kitva/journal"
)

const (
	simProcesses, simCalls = 3, 2
	simIndexes             = 8
	simSteps               = 1000
)

type simFaults struct{ kills, power, syncs, errors, full bool }

// simEvents are counted in the histories, so that a simulator that no longer causes one of them is seen.
var simEvents = []string{
	"append", "read", "trim", "refused", "absent", "a value", "not known", "stop", "kill", "power loss", "cancel", "error",
	"failed sync", "failed write back", "dropped page", "full disk", "given to the log's owner",
}

// sim runs one history of processes on one log, all of it drawn from the seed. One goroutine at a time runs between two
// system calls.
type sim struct {
	seed   uint64
	t      *testing.T
	r      *rand.Rand
	d      *simDisk
	faults simFaults
	counts map[string]int
	procs  []*simProcess
	values map[string]string
	// last is the index of the last append, which the other calls choose as often as all others.
	last    uint64
	clock   int64
	history []porcupine.Operation
	failure string
	trace   func(format string, args ...any)
}

type simProcess struct {
	id, user int
	// dir is the root, and log the log's name below it.
	dir, log string
	j        *Journal
	calls    [simCalls]*simCall
	waiting  []*simWait
	dead     bool
	// held is for how many turns of the scheduler the process is stopped.
	held int
}

type simCall struct {
	Operation
	trims  []uint64
	body   []byte
	from   int64
	cancel context.CancelFunc
	ended  bool
	data   []byte
	err    error
}

type simWait struct {
	sysCall
	resume chan error
}

func (w *simWait) String() string {
	name := w.name
	if strings.Contains(name, staging) {
		name = "the staged file"
	}
	if w.n == 0 {
		return w.op + " " + name
	}
	return fmt.Sprintf("%s %s %d+%d", w.op, name, w.at, w.n)
}

func (s *sim) start(p *simProcess) {
	q := &simProcess{id: p.id, user: p.user, dir: p.dir, log: p.log}
	q.j = s.d.openAs(q.user, q.dir, func(call sysCall) error {
		if q.dead {
			runtime.Goexit()
		}
		w := &simWait{call, make(chan error)}
		q.waiting = append(q.waiting, w)
		err := <-w.resume
		if q.dead {
			runtime.Goexit()
		}
		return err
	})
	s.procs[p.id] = q
	s.trace("P%d starts as the user %d", p.id, p.user)
}

func (s *sim) kill(p *simProcess) {
	p.dead = true
	for _, w := range p.waiting {
		close(w.resume)
	}
	synctest.Wait()
	maps.DeleteFunc(s.d.locks, func(_ string, h *simHandle) bool { return h.v == p.j.disk })
	for _, c := range p.calls {
		if c != nil {
			s.record(p, c, Unknown, "")
		}
	}
	s.start(p)
}

func (s *sim) now() int64 { s.clock++; return s.clock }

func (s *sim) record(p *simProcess, c *simCall, result byte, value string) {
	to := s.now()
	if result == Unknown {
		s.counts["not known"]++
		if c.Kind == DoRead {
			return
		}
		to = Never
	}
	for _, index := range append([]uint64{c.Index}, c.trims...) {
		if index > 0 {
			o := c.Operation
			o.Index = index
			s.history = append(s.history, porcupine.Operation{ClientId: p.id, Input: o, Output: Outcome{result, value}, Call: c.from, Return: to})
		}
	}
}

func (s *sim) draw() *simCall {
	c := &simCall{Operation: Operation{Index: 1 + s.r.Uint64N(simIndexes)}}
	if s.last > 0 && s.r.IntN(2) == 0 {
		c.Index = s.last
	}
	switch k := s.r.IntN(10); {
	case k < 5:
		s.last = c.Index
		c.Kind, c.Value = DoAppend, fmt.Sprintf("%d:", s.now())
		c.body = []byte(c.Value)
		for size := []int{100, 1000, 1500, 5000}[s.r.IntN(4)]; len(c.body) < size; {
			c.body = append(c.body, slices.Repeat([]byte{"xy\x00"[s.r.IntN(3)]}, 1+s.r.IntN(2*sectorSize))...)
		}
		s.values[c.Value] = string(c.body)
	case k < 8:
		c.Kind = DoRead
	default:
		c.Kind = DoTrim
		left := s.r.Uint64N(3 * simIndexes)
		for index := uint64(1); index < c.Index; index++ {
			if index != left {
				c.trims = append(c.trims, index)
			}
		}
	}
	return c
}

func (s *sim) begin(p *simProcess, slot int, c *simCall) {
	ctx, cancel := context.WithCancel(s.t.Context())
	c.from, c.cancel = s.now(), cancel
	p.calls[slot] = c
	s.counts[map[byte]string{DoAppend: "append", DoRead: "read", DoTrim: "trim"}[c.Kind]]++
	s.trace("P%d.%d begins %c %d %s %v", p.id, slot, c.Kind, c.Index, c.Value, c.trims)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				panic(fmt.Sprintf("seed %d: %v", s.seed, r))
			}
		}()
		switch c.Kind {
		case DoAppend:
			c.err = p.j.Append(ctx, p.log, c.Index, c.body)
		case DoRead:
			c.data, c.err = p.j.Read(ctx, p.log, c.Index)
		case DoTrim:
			c.err = p.j.Trim(ctx, p.log, append(c.trims, c.Index)...)
		}
		c.ended = true
	}()
	s.settle()
}

// settle waits until no goroutine can run on, and takes the answers of the calls that ended.
func (s *sim) settle() {
	synctest.Wait()
	for _, p := range s.procs {
		for slot, c := range p.calls {
			if c == nil || !c.ended {
				continue
			}
			p.calls[slot] = nil
			c.cancel()
			s.trace("P%d.%d answers %d bytes, %v", p.id, slot, len(c.data), c.err)
			s.answer(p, c)
		}
	}
}

func (s *sim) answer(p *simProcess, c *simCall) {
	switch {
	case c.err == nil && c.Kind == DoRead:
		s.counts["a value"]++
		value, _, _ := strings.Cut(string(c.data), ":")
		if value += ":"; s.values[value] != string(c.data) {
			s.fail("P%d read %d bytes at %d that nobody appended: %.20q", p.id, len(c.data), c.Index, c.data)
		}
		s.record(p, c, Done, value)
	case c.err == nil:
		s.record(p, c, Done, "")
	case errors.Is(c.err, journal.ErrRefused):
		s.counts["refused"]++
		s.record(p, c, Refused, "")
	case errors.Is(c.err, journal.ErrNotFound):
		s.counts["absent"]++
		s.record(p, c, Absent, "")
	case p.j.check() != nil:
		s.record(p, c, Unknown, "")
		if !p.dead {
			s.kill(p)
		}
	case errors.Is(c.err, context.Canceled), errors.Is(c.err, syscall.ENOSPC), errors.Is(c.err, syscall.EIO),
		errors.Is(c.err, syscall.ENOENT) && strings.Contains(c.err.Error(), "was not begun"):
		s.record(p, c, Unknown, "")
	default:
		s.fail("P%d answered a call on %d: %v", p.id, c.Index, c.err)
	}
}

func (s *sim) fail(format string, args ...any) {
	if s.failure == "" {
		s.failure = fmt.Sprintf(format, args...)
	}
}

func (s *sim) step(p *simProcess) {
	slices.SortFunc(p.waiting, func(a, b *simWait) int { return cmp.Compare(a.op, b.op) })
	n := s.r.IntN(len(p.waiting))
	w := p.waiting[n]
	p.waiting = slices.Delete(p.waiting, n, n+1)
	var err error
	switch {
	case w.op == "unlock":
	case w.op == "datasync" && s.faults.syncs && s.r.IntN(10) == 0:
		s.counts["failed sync"]++
		err = syscall.EIO
	case s.faults.errors && s.r.IntN(150) == 0:
		s.counts["error"]++
		err = syscall.EIO
	case w.op == "chown":
		s.counts["given to the log's owner"]++
	}
	s.trace("P%d   %v: %v", p.id, w, err)
	w.resume <- err
	s.settle()
}

// disturb causes one of the faults of the history, or none, and the more often the more there is to lose: where a writer
// is before the sync of what it wrote.
func (s *sim) disturb(p *simProcess) {
	if s.unsynced(p) && p.held == 0 && s.r.IntN(5) == 0 {
		p.held = s.r.IntN(50)
	}
	if s.faults.power && slices.ContainsFunc(s.procs, s.unsynced) && s.r.IntN(150) == 0 {
		s.losePower()
		return
	}
	switch x := s.r.IntN(1000); {
	case x < 12:
		s.counts["stop"]++
		p.held = s.r.IntN(300)
		s.trace("P%d is stopped", p.id)
	case x < 16 && s.faults.kills:
		s.counts["kill"]++
		s.trace("P%d is killed", p.id)
		s.kill(p)
	case x < 18 && s.faults.power:
		s.losePower()
	case x < 54 && s.faults.syncs:
		if s.r.IntN(2) == 0 {
			s.failWriteBack()
			return
		}
		if s.d.evict() {
			s.counts["dropped page"]++
			s.trace("a page that was not written is dropped")
		}
	case x < 64 && s.faults.full:
		s.counts["full disk"]++
		s.d.room = s.d.used() + s.r.IntN(3)
		s.trace("the disk has %d pages of %d left", s.d.room-s.d.used(), s.d.room)
	case x < 84:
		s.d.room = 0
	case x < 94:
		if c := p.calls[s.r.IntN(simCalls)]; c != nil {
			s.counts["cancel"]++
			s.trace("a call of P%d is cancelled", p.id)
			c.cancel()
			s.settle()
		}
	}
}

func (s *sim) unsynced(p *simProcess) bool {
	return slices.ContainsFunc(p.waiting, func(w *simWait) bool { return w.op == "datasync" })
}

func (s *sim) losePower() {
	s.counts["power loss"]++
	s.trace("the power goes")
	for _, p := range s.procs {
		s.kill(p)
	}
	s.d.cutPower()
}

// failWriteBack fails what the kernel writes of itself, which the file's next sync is told, if there is one.
func (s *sim) failWriteBack() {
	for _, name := range s.d.parts() {
		if f := s.d.files[name]; len(f.writes) > 0 && !f.copying {
			s.counts["failed write back"]++
			s.trace("%s could not be written", name)
			f.writeBack(s.r, true)
			f.failed = true
			return
		}
	}
}

func (d *simDisk) evict() bool {
	for _, name := range d.parts() {
		f := d.files[name]
		for _, at := range slices.Sorted(maps.Keys(f.lost)) {
			delete(f.lost, at)
			page := slice(f.cache, at, pageSize)
			clear(page)
			copy(page, slice(f.disk, at, pageSize))
			return true
		}
	}
	return false
}

func (s *sim) run() {
	p := s.procs[0]
	// Where the processes take turns often, nearly every write begins a file, and a writer comes to its own again only
	// where they do not.
	turns := []int{3, 12, 40}[s.r.IntN(3)]
	for range simSteps {
		if s.failure != "" {
			return
		}
		if p.held > 0 || s.r.IntN(turns) == 0 {
			p = s.procs[s.r.IntN(simProcesses)]
		}
		if p.held > 0 {
			p.held--
			continue
		}
		s.disturb(p)
		p = s.procs[p.id]
		slot := s.r.IntN(simCalls)
		switch {
		case p.calls[slot] == nil && (len(p.waiting) == 0 || s.r.IntN(20) == 0):
			s.begin(p, slot, s.draw())
		case len(p.waiting) > 0:
			s.step(p)
		}
	}
	s.end()
}

func (s *sim) end() {
	s.faults, s.d.room = simFaults{}, 0
	for _, p := range s.procs {
		p.held = 0
	}
	s.finish()
	for s.d.evict() {
	}
	s.start(s.procs[s.r.IntN(simProcesses)])
	readAll := func() {
		for index := uint64(1); index <= simIndexes; index++ {
			for _, n := range s.r.Perm(simProcesses) {
				s.begin(s.procs[n], 0, &simCall{Operation: Operation{Kind: DoRead, Index: index}})
				s.finish()
			}
		}
	}
	readAll()
	all := &simCall{Operation: Operation{Kind: DoTrim, Index: 1}}
	for index := uint64(2); index <= simIndexes; index++ {
		all.trims = append(all.trims, index)
	}
	s.begin(s.procs[0], 0, all)
	s.finish()
	if parts := s.d.parts(); s.failure == "" && len(parts) > 1 {
		s.fail("a trim of all left %v", parts)
	}
	readAll()
}

func (s *sim) finish() {
	for range 100 * simSteps {
		busy := slices.DeleteFunc(slices.Clone(s.procs), func(p *simProcess) bool { return len(p.waiting) == 0 })
		if len(busy) == 0 {
			break
		}
		s.step(busy[s.r.IntN(len(busy))])
	}
	for _, p := range s.procs {
		if p.calls != [simCalls]*simCall{} {
			s.fail("a call of P%d does not end", p.id)
			s.kill(p)
		}
	}
}

func simulate(t *testing.T, template *simDisk, seed uint64, trace func(format string, args ...any)) (wrong string, counts map[string]int) {
	s := &sim{seed: seed, r: rand.New(rand.NewPCG(seed, 1)), counts: map[string]int{}, values: map[string]string{}, trace: trace}
	s.d = template.fresh(s.r)
	draw := func() bool { return s.r.IntN(2) == 0 }
	s.faults = simFaults{draw(), draw(), draw(), draw(), draw()}
	trace("seed %d: %+v", seed, s.faults)
	synctest.Test(t, func(t *testing.T) {
		s.t = t
		for id := range simProcesses {
			s.procs = append(s.procs, nil)
			// The same directory through another root.
			p := &simProcess{id: id, user: []int{logsOwner, logsOwner, rootUser}[s.r.IntN(3)], dir: []string{"", "t"}[id%2], log: []string{"t/", ""}[id%2]}
			s.start(p)
		}
		s.run()
		for _, p := range s.procs {
			s.kill(p)
		}
	})
	if s.failure != "" {
		return s.failure, s.counts
	}
	return NotLinearizable(s.history), s.counts
}

func simNumber(t *testing.T, name string, or uint64) uint64 {
	t.Helper()
	text := os.Getenv(name)
	if text == "" {
		return or
	}
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		t.Fatalf("%s=%q is not a number", name, text)
	}
	return n
}

func TestAHistoryRunsTheSameTwice(t *testing.T) {
	t.Parallel()
	template := newSimDisk(t, nil, 4<<10, 1<<10)
	for seed := range uint64(60) {
		var runs [2]strings.Builder
		for i := range runs {
			simulate(t, template, seed, func(format string, args ...any) { fmt.Fprintf(&runs[i], format+"\n", args...) })
		}
		if runs[0].String() != runs[1].String() {
			t.Errorf("seed %d runs another way the second time", seed)
		}
	}
}

// KITVA_LOG_SIM_START is the first seed, KITVA_LOG_SIM_HISTORIES how many follow, and KITVA_LOG_SIM_FOR a time in place
// of their number.
func TestLogSimulation(t *testing.T) {
	start := simNumber(t, "KITVA_LOG_SIM_START", uint64(rand.Uint32()))
	histories := simNumber(t, "KITVA_LOG_SIM_HISTORIES", 200)
	var until time.Time
	if text := os.Getenv("KITVA_LOG_SIM_FOR"); text != "" {
		d, err := time.ParseDuration(text)
		if err != nil {
			t.Fatalf("KITVA_LOG_SIM_FOR=%q is not a time", text)
		}
		until = time.Now().Add(d)
	}
	t.Logf("from KITVA_LOG_SIM_START=%d", start)
	began := time.Now()
	var next, ran, failed atomic.Uint64
	var mu sync.Mutex
	counts := map[string]int{}
	t.Run("histories", func(t *testing.T) {
		for range runtime.GOMAXPROCS(0) {
			t.Run("", func(t *testing.T) {
				t.Parallel()
				template := newSimDisk(t, nil, 4<<10, 1<<10)
				for {
					n := next.Add(1) - 1
					if until.IsZero() && n >= histories || !until.IsZero() && time.Now().After(until) || failed.Load() >= 10 {
						return
					}
					wrong, came := simulate(t, template, start+n, func(string, ...any) {})
					ran.Add(1)
					mu.Lock()
					for event, n := range came {
						counts[event] += n
					}
					mu.Unlock()
					if wrong == "" && histories > 1 {
						continue
					}
					if wrong != "" {
						failed.Add(1)
						t.Errorf("seed %d: %s", start+n, wrong)
					}
					_, _ = simulate(t, template, start+n, t.Logf)
				}
			})
		}
	})
	t.Logf("%d histories in %v, %d failed: %v", ran.Load(), time.Since(began).Round(time.Second), failed.Load(), counts)
	for _, event := range simEvents {
		if counts[event] == 0 && ran.Load() >= 200 {
			t.Errorf("no history had this in it: %s", event)
		}
	}
}
