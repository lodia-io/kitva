package sim

import (
	"cmp"
	"context"
	"fmt"
	"hash/maphash"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Options bound an exploration.
type Options struct {
	// Depth is how many departures from the default a schedule makes at most; KITVA_SIM_DEPTH overrides it.
	Depth int
	// Limit is how long a run may take in the bubble's time, a minute if zero; one that has not ended by then fails.
	Limit time.Duration
	// Stall is how long the store answers nobody once it stalls, in whole microseconds; zero offers no stall.
	Stall time.Duration
	// All goes on past a failing schedule, where the search stops at the first otherwise; KITVA_SIM_ALL=1 sets it.
	All bool
	// Twice runs every schedule twice and fails one whose two traces differ; KITVA_SIM_TWICE=1 sets it.
	Twice bool
	// Steps is the fewest steps the default schedule may take, and Schedules the fewest schedules the search may run,
	// by its depth, the last for every depth past it: a gate that lets calls through, or a search that misses choices,
	// passes broken code.
	Steps     int
	Schedules []int
	// part of parts, which KITVA_SIM_PART sets as 2/4, is the share of the search that runs, all of it if zero: the
	// default schedule, and of the schedules of one departure, in the order the search makes them, the part'th and each
	// parts'th after it, with every schedule that extends those.
	part, parts int
	// unnamed counts the schedules that ran without keeping their names, which only the harness's own tests read.
	unnamed bool
}

// Explore runs scenario under the default schedule, then under every schedule within opts.Depth departures from
// it, found from the choices each run recorded: every schedule of one departure is each step of the default run
// times each other choice there, and every schedule of one more is each later step of that schedule's own run times
// each other choice there. Schedules of fewer departures run first, GOMAXPROCS at a time, each in a bubble of its
// own. A run extends the run of its schedule without its last departure, and fails when its steps before that
// departure differ from that run's. KITVA_SIM_SCHEDULE, a schedule such as 12:lose,40:pause, runs that one schedule
// alone and prints its trace. Every goroutine of a run carries its schedule as the label "schedule", which the
// runtime prints in a traceback, so that a panic names the schedule it came from.
func Explore(t *testing.T, opts Options, scenario func(*Run)) {
	t.Helper()
	if text := os.Getenv("KITVA_SIM_SCHEDULE"); text != "" {
		replay(t, opts, scenario, text)
		return
	}
	if text := os.Getenv("KITVA_SIM_DEPTH"); text != "" {
		depth, err := strconv.Atoi(text)
		if err != nil || depth < 0 {
			t.Fatalf("KITVA_SIM_DEPTH=%q is not a number of departures", text)
		}
		opts.Depth = depth
	}
	named := ""
	if text := os.Getenv("KITVA_SIM_PART"); text != "" {
		part, parts, _ := strings.Cut(text, "/")
		p, err := strconv.Atoi(part)
		n, errN := strconv.Atoi(parts)
		if err != nil || errN != nil || p < 1 || p > n {
			t.Fatalf("KITVA_SIM_PART=%q is not a part of a search, <part>/<parts>", text)
		}
		opts.part, opts.parts = p, n
		named = "part " + text + ": "
	}
	opts.All = opts.All || os.Getenv("KITVA_SIM_ALL") == "1"
	opts.Twice = opts.Twice || os.Getenv("KITVA_SIM_TWICE") == "1"
	opts.unnamed = true
	// Little is live at any moment of a search, so at the default the collector runs every few schedules.
	defer debug.SetGCPercent(debug.SetGCPercent(400))
	began := time.Now()
	e := search(t, opts, scenario)
	steps, choices := 0, 0
	for _, s := range e.root.trace {
		if s.N > 0 {
			steps++
			choices += len(s.Choices)
		}
	}
	t.Logf("the default schedule: %d steps, %d of them before the heal with %d choices besides the default", steps, len(e.root.marks), choices)
	for _, f := range e.failed {
		t.Error(f)
	}
	if steps < opts.Steps {
		t.Errorf("the default schedule makes %d steps, fewer than %d", steps, opts.Steps)
	}
	if n := len(opts.Schedules); n > 0 && len(e.failed) == 0 {
		// Every part runs the default, so its share is of the others, rounded up: parts that together miss the whole's
		// floor do not each reach their own.
		parts := max(1, opts.parts)
		if floor := 1 + (opts.Schedules[min(opts.Depth, n-1)]-1+parts-1)/parts; e.count < floor {
			t.Errorf("%s%d schedules within %d departures of the default, fewer than %d", named, e.count, opts.Depth, floor)
		}
	}
	t.Logf("%s%d schedules within %d departures of the default ran in %v", named, e.count, opts.Depth, time.Since(began).Round(time.Millisecond))
	if opts.Twice {
		t.Logf("each ran twice: %d pairs of traces the same, %d different", e.same, e.count-e.same)
	}
}

// search runs the default schedule and every schedule within opts.Depth departures of it, until one fails unless
// opts.All.
func search(t *testing.T, opts Options, scenario func(*Run)) *explorer {
	e := &explorer{opts: opts, open: make([][]*family, opts.Depth)}
	e.wake = sync.NewCond(&e.mu)
	e.root = e.one(t, nil, nil, scenario)
	e.running = 1
	e.finish(e.root)
	if opts.Depth == 0 || len(e.failed) > 0 {
		return e
	}
	t.Run("schedules", func(t *testing.T) {
		for i := range runtime.GOMAXPROCS(0) {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				e.work(t, scenario)
			})
		}
	})
	return e
}

// family is a run some of whose children, the schedules of one more departure, have not been taken yet. A child is
// made when it is taken, from the number of choices at each step, so what waits is a family and never its children.
type family struct {
	parent *result
	step   int
	choice int
}

// next makes the next child: each step after the parent's last departure, before the heal, times each choice there
// other than the default.
func (f *family) next() (schedule, bool) {
	for ; f.step <= len(f.parent.marks); f.step, f.choice = f.step+1, 0 {
		if f.choice < f.parent.marks[f.step-1].choices {
			f.choice++
			return f.parent.s.with(f.step, choice{kind: nth, target: strconv.Itoa(f.choice)}), true
		}
	}
	return nil, false
}

type explorer struct {
	opts    Options
	root    *result
	mu      sync.Mutex
	wake    *sync.Cond
	open    [][]*family
	firsts  int
	running int
	count   int
	ran     []string
	same    int
	stopped bool
	failed  []string
}

// one runs s, twice if the options ask, and fails it when the two traces differ or either run fails.
func (e *explorer) one(t *testing.T, s schedule, parent *result, scenario func(*Run)) *result {
	res := run(t, e.opts, s, parent, scenario)
	if !e.opts.Twice {
		return res
	}
	again := run(t, e.opts, s, parent, scenario)
	for _, f := range again.failures {
		if !slices.Contains(res.failures, f) {
			res.failures = append(res.failures, "its second run: "+f)
		}
	}
	if d := res.differs(again); d != "" {
		res.failures = append(res.failures, "the schedule ran twice made two traces: "+d)
		return res
	}
	e.mu.Lock()
	e.same++
	e.mu.Unlock()
	return res
}

func (e *explorer) take() (schedule, *result, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for {
		if e.stopped {
			return nil, nil, false
		}
		for depth := range e.open {
			for len(e.open[depth]) > 0 {
				f := e.open[depth][0]
				if s, ok := f.next(); ok {
					if depth == 0 {
						e.firsts++
						if (e.firsts-e.opts.part)%max(1, e.opts.parts) != 0 {
							continue
						}
					}
					e.running++
					return s, f.parent, true
				}
				e.open[depth][0] = nil
				e.open[depth] = e.open[depth][1:]
			}
		}
		if e.running == 0 {
			return nil, nil, false
		}
		e.wake.Wait()
	}
}

func (e *explorer) finish(res *result) {
	e.mu.Lock()
	defer e.mu.Unlock()
	defer e.wake.Broadcast()
	e.running--
	e.count++
	if !e.opts.unnamed {
		e.ran = append(e.ran, res.s.String())
	}
	if len(res.failures) > 0 {
		e.failed = append(e.failed, res.report(e.count))
		e.stopped = !e.opts.All
		return
	}
	if depth := len(res.s); depth < e.opts.Depth {
		e.open[depth] = append(e.open[depth], &family{parent: &result{s: res.s, marks: res.marks}, step: res.s.last() + 1})
	}
}

func (e *explorer) work(t *testing.T, scenario func(*Run)) {
	for {
		s, parent, ok := e.take()
		if !ok {
			return
		}
		res := &result{s: s, failures: []string{"the run ended its worker: it failed its test"}}
		func() {
			defer func() { e.finish(res) }()
			res = e.one(t, s, parent, scenario)
		}()
	}
}

// result is what a run left. A family keeps its parent without the trace.
type result struct {
	s        schedule
	trace    []Step
	marks    []mark
	failures []string
}

// mark stands for a step before the heal, where a schedule may depart: how many choices it had besides the default,
// and a hash of how the run came to it, which is every step before it whole and its own time, call and choices.
type mark struct {
	came    uint64
	choices int
}

var seed = maphash.MakeSeed()

func marks(trace []Step) []mark {
	var out []mark
	var h maphash.Hash
	h.SetSeed(seed)
	for _, s := range trace {
		if s.N < 0 {
			continue
		}
		fmt.Fprintf(&h, "%d %q %q\n", s.At, s.Call, s.Choices)
		if s.Choices != nil {
			out = append(out, mark{came: h.Sum64(), choices: len(s.Choices)})
		}
		fmt.Fprintf(&h, "%q %q\n", s.Did, s.Result)
	}
	return out
}

// steps returns the trace without the scenario's notes: the scheduler's steps and what the heal and the end of a stall
// did.
func (res *result) steps() []Step {
	var out []Step
	for _, s := range res.trace {
		if s.N >= 0 {
			out = append(out, s)
		}
	}
	return out
}

func (res *result) differs(other *result) string {
	mine, theirs := res.steps(), other.steps()
	for i := range max(len(mine), len(theirs)) {
		if i >= len(mine) || i >= len(theirs) {
			return fmt.Sprintf("one has %d entries, the other %d", len(mine), len(theirs))
		}
		a, b := mine[i], theirs[i]
		if a.N != b.N || a.Call != b.Call || a.At != b.At || a.Did != b.Did || a.Result != b.Result || !slices.Equal(a.Choices, b.Choices) {
			return fmt.Sprintf("at entry %d one has\n\t%s %v\nand the other\n\t%s %v", i+1, a, a.Choices, b, b.Choices)
		}
	}
	return ""
}

// departsFrom names the step, up to the run's last departure, that the run came to another way than parent did.
func (res *result) departsFrom(parent *result) string {
	for i := range res.s.last() {
		if i >= len(res.marks) || i >= len(parent.marks) {
			return fmt.Sprintf("this run made %d steps before its heal, the run it extends %d, and its departure is at step %d", len(res.marks), len(parent.marks), res.s.last())
		}
		if res.marks[i].came != parent.marks[i].came {
			return fmt.Sprintf("the two came to step %d in different ways; KITVA_SIM_TWICE=1 prints both sides of a schedule that runs two ways", i+1)
		}
	}
	return ""
}

func (res *result) report(n int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "schedule %s failed, run %d of the search:\n", cmp.Or(res.s.String(), "the default"), n)
	for _, f := range res.failures {
		fmt.Fprintf(&b, "\t%s\n", strings.ReplaceAll(f, "\n", "\n\t"))
	}
	b.WriteString("its trace:\n")
	for _, s := range res.trace {
		fmt.Fprintf(&b, "\t%s\n", s)
	}
	if len(res.s) > 0 {
		fmt.Fprintf(&b, "replay it with KITVA_SIM_SCHEDULE='%s'", res.s)
	}
	return b.String()
}

// run runs scenario under s in a bubble of its own. A run with a parent is checked against it up to its last
// departure.
func run(t *testing.T, opts Options, s schedule, parent *result, scenario func(*Run)) *result {
	r := newRun(s, cmp.Or(opts.Limit, time.Minute), opts.Stall)
	name := cmp.Or(s.String(), "the default")
	defer func() {
		if v := recover(); v != nil {
			panic(fmt.Sprintf("sim: schedule %s: %v", name, v))
		}
	}()
	pprof.Do(context.Background(), pprof.Labels("schedule", name), func(context.Context) {
		defer func() {
			if v := recover(); v != nil {
				err, ok := v.(error)
				if !ok || !strings.HasPrefix(err.Error(), "deadlock: ") {
					panic(v)
				}
				r.Errorf("the bubble did not end: %v", err)
			}
		}()
		synctest.Test(t, func(*testing.T) {
			r.start = time.Now()
			r.arrived = make(chan struct{}, 1)
			done := make(chan struct{})
			go func() {
				defer close(done)
				returned := false
				defer func() {
					if !returned {
						r.Errorf("the scenario's goroutine ended before the scenario returned")
					}
				}()
				scenario(r)
				returned = true
			}()
			r.loop(done)
		})
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	res := &result{s: r.schedule, trace: r.trace, marks: marks(r.trace), failures: r.failures}
	if parent != nil {
		if d := res.departsFrom(parent); d != "" {
			res.failures = append(res.failures, "the run departs from the run it extends, "+parent.s.String()+", before its last departure: "+d)
		}
	}
	return res
}

// replay runs the default schedule and each schedule from it to s, one departure at a time, each checked against
// the one before, and prints the last run's trace.
func replay(t *testing.T, opts Options, scenario func(*Run), text string) {
	s, err := parse(text)
	if err != nil {
		t.Fatal(err)
	}
	res := run(t, opts, nil, nil, scenario)
	for i := range s {
		res = run(t, opts, s[:i+1], res, scenario)
	}
	if len(res.failures) > 0 {
		t.Error(res.report(len(s) + 1))
		return
	}
	var b strings.Builder
	for _, step := range res.trace {
		fmt.Fprintf(&b, "\t%s\n", step)
	}
	t.Logf("schedule %s passed; its trace:\n%s", res.s, b.String())
}
