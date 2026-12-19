// Package sim runs a scenario's processes in a testing/synctest bubble with every journal call they make held at a
// gate, lets the calls through one at a time in a fixed order, and explores every schedule within a bound of
// departures from that default one.
//
// A step is one choice of the scheduler, made once every other goroutine of the bubble waits and a call is pending:
// by default the first pending call in the order (process slot, process instance, operation, key, then arrival
// within the process) is let through and answered. A departure makes one other choice at a step: a later pending
// call through instead; the call fails before it takes effect; a write takes effect and its answer is lost; a write is
// answered with an error while it stays in flight, to land later, as when a client gives up on a request its store
// still has; the call is held in flight with its caller waiting, to land later; the call is dropped, so it never takes
// effect and its caller waits until its own context ends; the store stalls, so that for a time every call pending or
// arriving stays in flight, and then each lands in the order above; its process is killed or paused; a held call lands;
// a paused process resumes. An object of a checkpoint has three more: its create lands with a byte changed for good, once
// in a run, a read of it is answered with a byte changed once, or the store answers that read and every read of an object
// of a checkpoint sent after it with an error until the heal. A read of a log at an index that holds an entry has one more:
// it is answered with a byte changed once. A question from one process to another is a step too, whose one departure is
// that it fails. When nothing is pending, time moves to the next timer. Once the scenario heals, a stall and an outage
// end, every held call lands, every paused process resumes, and the steps after it make no departure.
package sim

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/journal"
)

var (
	// ErrFailed answers a call that failed before it took effect, as a 503 or S3's 409 does.
	ErrFailed = errors.New("sim: the call failed before it took effect")
	// ErrLost answers a call that took effect and whose answer was lost.
	ErrLost = errors.New("sim: the call took effect and its answer was lost")
	// ErrStranded answers a write that is still in flight and lands later.
	ErrStranded = errors.New("sim: the call is in flight and its caller was answered with an error")
	// ErrKilled answers a call of a killed process, which is never sent.
	ErrKilled = errors.New("sim: the process was killed")
)

// maxSteps ends a run whose processes call the journal over and over at one instant, which no limit of time does.
const maxSteps = 10_000

// Run is one run of a scenario under one schedule, in a bubble of its own.
type Run struct {
	schedule schedule
	limit    time.Duration
	stall    time.Duration
	// arrived is made in the bubble, so that the scheduler's wait on it is one that lets the bubble's time move.
	arrived chan struct{}

	mu       sync.Mutex
	observe  func()
	start    time.Time
	slots    map[string]int
	latest   map[string]*Process
	pending  []*call
	held     []*call
	caught   []*call
	stalled  time.Time
	stalls   int
	outage   bool
	rotted   []string
	paused   []*Process
	steps    int
	stepped  time.Time
	dropped  bool
	healing  bool
	healed   bool
	trace    []Step
	failures []string
}

func newRun(s schedule, limit, stall time.Duration) *Run {
	return &Run{schedule: slices.Clone(s), limit: limit, stall: stall, slots: map[string]int{}, latest: map[string]*Process{}}
}

// Default says whether the run follows the default schedule, with no departure.
func (r *Run) Default() bool { return len(r.schedule) == 0 }

// Dropped says whether the run has dropped a call, whose caller waits for the whole of its deadline.
func (r *Run) Dropped() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dropped
}

// Rotted names the objects whose create the run made land with a byte changed, in the order of their steps.
func (r *Run) Rotted() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.rotted)
}

// Errorf fails the run; the scenario goes on.
func (r *Run) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

// Logf notes in the trace what the scenario saw. Notes are printed with a failing run's trace and are not compared
// between runs, since goroutines woken at one instant may note in either order.
func (r *Run) Logf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.trace = append(r.trace, Step{N: -1, At: time.Since(r.start), Note: fmt.Sprintf(format, args...)})
}

// Observe has f called at every turn of the scheduler, once every other goroutine of the bubble waits, so f sees what
// each step left behind. f makes no call through a gate.
func (r *Run) Observe(f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.observe = f
}

// Heal ends an outage at once, and a stall, lands every held call and resumes every paused process at the scheduler's
// next turn; no step after it makes a departure.
func (r *Run) Heal() {
	r.mu.Lock()
	r.healing = true
	r.mu.Unlock()
	r.wake()
}

func (r *Run) wake() {
	select {
	case r.arrived <- struct{}{}:
	default:
	}
}

// Process is one instance of a slot's process, from its start to its end.
type Process struct {
	run      *Run
	slot     string
	instance int
	name     string
	kill     func()

	killed   bool
	paused   bool
	queue    []*call
	arrivals int
}

// Process starts the next instance of slot, a name of ASCII letters. kill is what a kill of it does; the scheduler
// calls it once it has dropped the process's pending calls, and sends none of its calls again.
func (r *Run) Process(slot string, kill func()) *Process {
	if slot == "" || strings.IndexFunc(slot, func(c rune) bool { return (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') }) >= 0 {
		panic(fmt.Sprintf("sim: a slot's name is ASCII letters, not %q", slot))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.slots[slot]++
	n := r.slots[slot]
	p := &Process{run: r, slot: slot, instance: n, name: slot + strconv.Itoa(n), kill: kill}
	r.latest[slot] = p
	return p
}

// Name is the slot's name and the instance's number, as the trace and a schedule name it.
func (p *Process) Name() string { return p.name }

type returned struct {
	data []byte
	tag  string
	keys []string
	err  error
}

type call struct {
	p     *Process
	op    string
	key   string
	write bool
	// object says the call is a get or a create of an object of a checkpoint, and rot is such a create with a byte of
	// its data changed.
	object bool
	rot    func(context.Context) returned
	seq    int
	name   string
	ctx    context.Context
	do     func(context.Context) returned
	// to is the slot whose process a question goes to, empty for a call of the journal.
	to    string
	reply chan returned
	gone  bool
}

func order(a, b *call) int {
	return cmp.Or(
		strings.Compare(a.p.slot, b.p.slot),
		cmp.Compare(a.p.instance, b.p.instance),
		strings.Compare(a.op, b.op),
		strings.Compare(a.key, b.key),
		cmp.Compare(a.seq, b.seq),
	)
}

// Ask has p put a question past the journal to the process that slot runs by the time the scheduler lets it through, and
// returns what answer, which the scheduler calls in that process's place, says. It is a step of the schedule, with one
// departure, that it fails. A stall of the store does not catch it, a killed process answers with an error, and a paused one
// not at all, so p waits until ctx ends.
func (p *Process) Ask(ctx context.Context, slot string, answer func() error) error {
	return p.wait(ctx, &call{op: "ask", key: slot, to: slot, do: func(context.Context) returned { return returned{err: answer()} }}).err
}

func (p *Process) send(ctx context.Context, op, key string, write bool, do func(context.Context) returned) returned {
	return p.wait(ctx, &call{op: op, key: key, write: write, do: do})
}

// wait holds c at the gate until the scheduler decides it, or until ctx ends: a call still pending then is never sent, and a
// call in flight, held or caught by a stall, lands when the scheduler lands it.
func (p *Process) wait(ctx context.Context, c *call) returned {
	r := p.run
	c.p, c.name, c.ctx, c.reply = p, p.name+":"+c.op+":"+c.key, context.WithoutCancel(ctx), make(chan returned, 1)
	r.mu.Lock()
	if p.killed {
		r.mu.Unlock()
		return returned{err: ErrKilled}
	}
	p.arrivals++
	c.seq = p.arrivals
	switch {
	case p.paused:
		p.queue = append(p.queue, c)
	case c.object && c.op == "get" && r.outage && !r.healing:
		r.mu.Unlock()
		return returned{err: ErrFailed}
	case c.to == "" && time.Now().Before(r.stalled):
		r.caught = append(r.caught, c)
	default:
		r.pending = append(r.pending, c)
	}
	r.mu.Unlock()
	r.wake()
	select {
	case a := <-c.reply:
		return a
	case <-ctx.Done():
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	select {
	case a := <-c.reply:
		return a
	default:
	}
	c.gone = true
	r.pending = slices.DeleteFunc(r.pending, func(x *call) bool { return x == c })
	p.queue = slices.DeleteFunc(p.queue, func(x *call) bool { return x == c })
	return returned{err: ctx.Err()}
}

// Step is an entry of a run's trace: a numbered step of the scheduler, with the first pending call, what the step
// did and the choices it had besides the default; an action of the heal or of a stall's end, which Note names (N 0); or
// a note of the scenario (N -1).
type Step struct {
	N       int
	At      time.Duration
	Call    string
	Did     choice
	Result  string
	Choices []choice
	Note    string
}

func (s Step) String() string {
	switch s.N {
	case -1:
		return fmt.Sprintf("     %9v  %s", s.At, s.Note)
	case 0:
		return fmt.Sprintf("%s %9v  %s %s %s", s.Note, s.At, s.Call, s.Did, s.Result)
	}
	return fmt.Sprintf("%4d %9v  %s %s %s", s.N, s.At, s.Call, s.Did, s.Result)
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, journal.ErrRefused):
		return "refused"
	case errors.Is(err, journal.ErrNotFound):
		return "not found"
	}
	return "error: " + err.Error()
}

func (r *Run) record(s Step) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s.At = time.Since(r.start)
	r.trace = append(r.trace, s)
}

// loop is the scheduler, run by the bubble's root goroutine until done is closed.
func (r *Run) loop(done <-chan struct{}) {
	for {
		synctest.Wait()
		select {
		case <-done:
			return
		default:
		}
		r.mu.Lock()
		observe := r.observe
		r.mu.Unlock()
		if observe != nil {
			observe()
		}
		if time.Since(r.start) > r.limit {
			r.Errorf("the run did not end within %v", r.limit)
			return
		}
		if r.steps >= maxSteps {
			r.Errorf("the run did not end within %d steps", maxSteps)
			return
		}
		if r.heal() || r.unstall() || r.step() {
			continue
		}
		// Nothing is pending, so time moves to the next timer of the bubble; done is open here, since nothing has run
		// since Wait.
		wait := time.Second
		if left := time.Until(r.stalled); left > 0 {
			wait = min(wait, left)
		}
		idle := time.NewTimer(wait)
		select {
		case <-r.arrived:
		case <-done:
		case <-idle.C:
		}
		idle.Stop()
	}
}

// heal lands the first call in flight in the fixed order, one a turn so that what its caller does next runs before the
// next lands, and once none is resumes every paused process, once the scenario has asked.
func (r *Run) heal() bool {
	r.mu.Lock()
	if !r.healing || r.healed {
		r.mu.Unlock()
		return false
	}
	r.held, r.caught, r.stalled = append(r.held, r.caught...), nil, time.Time{}
	if len(r.held) > 0 {
		c := pop(&r.held)
		r.mu.Unlock()
		r.record(Step{Note: "heal", Call: c.name, Did: choice{kind: land}, Result: r.land(c)})
		return true
	}
	r.healed = true
	paused := r.paused
	r.paused = nil
	for _, p := range paused {
		p.paused = false
		r.pending = append(r.pending, p.queue...)
		p.queue = nil
	}
	r.mu.Unlock()
	for _, p := range paused {
		r.record(Step{Note: "heal", Did: choice{kind: resume, target: p.name}})
	}
	return true
}

// unstall lands the first call a stall caught in the fixed order, one a turn as heal does, once the stall is over.
func (r *Run) unstall() bool {
	r.mu.Lock()
	if len(r.caught) == 0 || time.Now().Before(r.stalled) {
		r.mu.Unlock()
		return false
	}
	c := pop(&r.caught)
	r.mu.Unlock()
	r.record(Step{Note: "stall", Call: c.name, Did: choice{kind: land}, Result: r.land(c)})
	return true
}

func pop(calls *[]*call) *call {
	slices.SortFunc(*calls, order)
	c := (*calls)[0]
	*calls = (*calls)[1:]
	return c
}

func (r *Run) land(c *call) string {
	a := c.do(c.ctx)
	r.mu.Lock()
	gone := c.gone
	r.mu.Unlock()
	if gone {
		return outcome(a.err) + ", its caller gone"
	}
	c.reply <- a
	return outcome(a.err)
}

// choices lists what a step may do besides letting first through: each other pending call through instead, a
// fault on first or its process, a held call landing, a paused process resuming. A read that takes effect and is
// answered with an error is a read that failed, so only a write offers lose and strand. A rot is offered while nothing
// has rotted, since two checkpoints are kept for one damage. A read of a log offers a garble only where holds says that
// its index holds an entry, since elsewhere the answer has no byte to change. Only the first step after time moved offers
// a stall, to keep the search small: one that begins between two steps of an instant is not searched. A question to
// another process offers its failure alone and goes before no other call, for the same reason.
func (r *Run) choices(first *call, moved, holds bool) []choice {
	if first.to != "" {
		return []choice{{kind: fail}}
	}
	var out []choice
	seen := map[string]bool{first.name: true}
	for _, c := range r.pending[1:] {
		if c.to == "" && !seen[c.name] {
			seen[c.name] = true
			out = append(out, choice{kind: instead, target: c.name})
		}
	}
	out = append(out, choice{kind: fail})
	if first.write {
		out = append(out, choice{kind: lose}, choice{kind: strand})
	}
	if first.rot != nil && len(r.rotted) == 0 {
		out = append(out, choice{kind: rot})
	}
	switch {
	case first.object && first.op == "get":
		out = append(out, choice{kind: garble}, choice{kind: outage})
	case holds:
		out = append(out, choice{kind: garble})
	}
	out = append(out, choice{kind: hold}, choice{kind: drop})
	if moved && r.stall > 0 {
		out = append(out, choice{kind: stall})
	}
	out = append(out, choice{kind: kill}, choice{kind: pause})
	for _, name := range r.heldNames() {
		out = append(out, choice{kind: land, target: name})
	}
	for _, p := range r.paused {
		out = append(out, choice{kind: resume, target: p.name})
	}
	return out
}

// heldNames names the held calls in the fixed order, the second and later of one name with #2, #3, ….
func (r *Run) heldNames() []string {
	slices.SortFunc(r.held, order)
	names := make([]string, len(r.held))
	count := map[string]int{}
	for i, c := range r.held {
		count[c.name]++
		names[i] = c.name
		if n := count[c.name]; n > 1 {
			names[i] += "#" + strconv.Itoa(n)
		}
	}
	return names
}

// step makes one step if a call is pending: the default, or the departure the schedule names for it.
func (r *Run) step() bool {
	r.mu.Lock()
	if len(r.pending) == 0 {
		r.mu.Unlock()
		return false
	}
	slices.SortFunc(r.pending, order)
	slices.SortFunc(r.paused, func(a, b *Process) int { return order(&call{p: a}, &call{p: b}) })
	first := r.pending[0]
	r.steps++
	now := time.Now()
	s := Step{N: r.steps, Call: first.name, Did: choice{kind: answer}}
	if !r.healed {
		holds := false
		if first.op == "read" {
			r.mu.Unlock()
			a := first.do(first.ctx)
			holds = a.err == nil && len(a.data) > 0
			r.mu.Lock()
		}
		s.Choices = r.choices(first, !now.Equal(r.stepped), holds)
	}
	if first.to == "" {
		r.stepped = now
	}
	if d := r.schedule.at(s.N); d != nil {
		if d.choice.kind == nth {
			if i, err := strconv.Atoi(d.choice.target); err == nil && i >= 1 && i <= len(s.Choices) {
				d.choice = s.Choices[i-1]
			}
		}
		if slices.Contains(s.Choices, d.choice) {
			s.Did = d.choice
		} else {
			r.failures = append(r.failures, fmt.Sprintf("the schedule's departure %d:%s is not a choice at step %d, whose call is %s and whose choices are %v: this run departs from the one it replays", s.N, d.choice, s.N, first.name, s.Choices))
		}
	}
	switch s.Did.kind {
	case answer, instead, fail, lose, rot, garble, outage:
		c := first
		if s.Did.kind == instead {
			c = r.pending[slices.IndexFunc(r.pending, func(x *call) bool { return x.name == s.Did.target })]
		}
		r.pending = slices.DeleteFunc(r.pending, func(x *call) bool { return x == c })
		to := r.latest[c.to]
		silent, dead := to != nil && to.paused, to != nil && to.killed
		if s.Did.kind == rot {
			r.rotted = append(r.rotted, c.key)
		}
		r.outage = r.outage || s.Did.kind == outage
		r.mu.Unlock()
		switch {
		case s.Did.kind == fail, s.Did.kind == outage:
			c.reply <- returned{err: ErrFailed}
		case silent:
			s.Result = "no answer"
		case dead:
			s.Result = outcome(ErrKilled)
			c.reply <- returned{err: ErrKilled}
		case s.Did.kind == lose:
			s.Result = outcome(c.do(c.ctx).err)
			c.reply <- returned{err: ErrLost}
		case s.Did.kind == rot:
			a := c.rot(c.ctx)
			s.Result = outcome(a.err)
			c.reply <- a
		case s.Did.kind == garble:
			a := c.do(c.ctx)
			a.data = damaged(a.data)
			s.Result = outcome(a.err)
			c.reply <- a
		default:
			a := c.do(c.ctx)
			s.Result = outcome(a.err)
			c.reply <- a
		}
	case hold:
		r.pending = r.pending[1:]
		r.held = append(r.held, first)
		r.mu.Unlock()
	case drop:
		r.pending = r.pending[1:]
		r.dropped = true
		r.mu.Unlock()
	case stall:
		// The nth stall lasts 2^n ns more than the scenario's time, so that it ends at an instant no timer falls on,
		// one set since an earlier stall among them.
		r.stalled = now.Add(r.stall + 1<<r.stalls)
		r.stalls++
		r.pending = slices.DeleteFunc(r.pending, func(x *call) bool {
			if x.to == "" {
				r.caught = append(r.caught, x)
			}
			return x.to == ""
		})
		r.mu.Unlock()
	case strand:
		r.pending = r.pending[1:]
		first.gone = true
		r.held = append(r.held, first)
		r.mu.Unlock()
		first.reply <- returned{err: ErrStranded}
	case kill:
		p := first.p
		p.killed = true
		var dropped []*call
		r.pending = slices.DeleteFunc(r.pending, func(x *call) bool {
			if x.p == p {
				dropped = append(dropped, x)
				return true
			}
			return false
		})
		r.mu.Unlock()
		for _, c := range dropped {
			c.reply <- returned{err: ErrKilled}
		}
		p.kill()
	case pause:
		p := first.p
		p.paused = true
		r.paused = append(r.paused, p)
		r.pending = slices.DeleteFunc(r.pending, func(x *call) bool {
			if x.p == p {
				p.queue = append(p.queue, x)
				return true
			}
			return false
		})
		r.mu.Unlock()
	case land:
		names := r.heldNames()
		c := r.held[slices.Index(names, s.Did.target)]
		r.held = slices.DeleteFunc(r.held, func(x *call) bool { return x == c })
		r.mu.Unlock()
		s.Result = r.land(c)
	case resume:
		i := slices.IndexFunc(r.paused, func(p *Process) bool { return p.name == s.Did.target })
		p := r.paused[i]
		r.paused = slices.Delete(r.paused, i, i+1)
		p.paused = false
		r.pending = append(r.pending, p.queue...)
		p.queue = nil
		r.mu.Unlock()
	case nth:
		panic("sim: a step took a choice by its number")
	}
	r.record(s)
	return true
}
