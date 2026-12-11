package sim

import (
	"context"
	"errors"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/journal"
)

type outcomes struct {
	j      *mem.Journal
	mu     sync.Mutex
	errs   map[string]error
	killed []string
}

func (o *outcomes) set(key string, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.errs[key] = err
}

func (o *outcomes) kill(name string) func() {
	return func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.killed = append(o.killed, name)
	}
}

func (o *outcomes) keys() []string {
	keys, _ := o.j.List(context.Background(), "")
	slices.Sort(keys)
	return keys
}

func create(j journal.Journal, key string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := j.Create(ctx, key, []byte(key))
	return err
}

func get(j journal.Journal, key string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, _, err := j.Get(ctx, key)
	return err
}

func pair(r *Run) *outcomes {
	o := &outcomes{j: mem.New(), errs: map[string]error{}}
	a := r.Process("A", o.kill("A1")).Gate(o.j, "")
	b := r.Process("B", o.kill("B1")).Gate(o.j, "")
	var wg sync.WaitGroup
	wg.Go(func() {
		o.set("a", create(a, "a"))
		o.set("b", create(a, "b"))
	})
	wg.Go(func() {
		o.set("c", create(b, "c"))
		time.Sleep(200 * time.Millisecond)
		o.set("d", create(b, "d"))
	})
	wg.Wait()
	r.Heal()
	time.Sleep(time.Second)
	return o
}

func lines(res *result) []string {
	var out []string
	for _, s := range res.trace {
		if s.N >= 0 {
			out = append(out, strings.Join(strings.Fields(s.String()), " "))
		}
	}
	return out
}

func mustParse(t *testing.T, text string) schedule {
	t.Helper()
	if text == "" {
		return nil
	}
	s, err := parse(text)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestEachDepartureActsAtItsStepWithItsOutcome(t *testing.T) {
	for _, c := range []struct {
		schedule string
		trace    []string
		errs     map[string]error
		keys     []string
		killed   []string
	}{
		{
			schedule: "",
			trace:    []string{"1 0s A1:create:a answer ok", "2 0s A1:create:b answer ok", "3 0s B1:create:c answer ok", "4 200ms B1:create:d answer ok"},
			keys:     []string{"a", "b", "c", "d"},
		},
		{
			schedule: "1:fail",
			trace:    []string{"1 0s A1:create:a fail", "2 0s A1:create:b answer ok", "3 0s B1:create:c answer ok", "4 200ms B1:create:d answer ok"},
			errs:     map[string]error{"a": ErrFailed},
			keys:     []string{"b", "c", "d"},
		},
		{
			schedule: "1:lose",
			trace:    []string{"1 0s A1:create:a lose ok", "2 0s A1:create:b answer ok", "3 0s B1:create:c answer ok", "4 200ms B1:create:d answer ok"},
			errs:     map[string]error{"a": ErrLost},
			keys:     []string{"a", "b", "c", "d"},
		},
		{
			schedule: "1:call=B1:create:c",
			trace:    []string{"1 0s A1:create:a call=B1:create:c ok", "2 0s A1:create:a answer ok", "3 0s A1:create:b answer ok", "4 200ms B1:create:d answer ok"},
			keys:     []string{"a", "b", "c", "d"},
		},
		{
			schedule: "1:hold",
			trace:    []string{"1 0s A1:create:a hold", "2 0s B1:create:c answer ok", "3 100ms A1:create:b answer ok", "4 200ms B1:create:d answer ok", "heal 200ms A1:create:a land ok, its caller gone"},
			errs:     map[string]error{"a": context.DeadlineExceeded},
			keys:     []string{"a", "b", "c", "d"},
		},
		{
			schedule: "1:hold,2:land=A1:create:a",
			trace:    []string{"1 0s A1:create:a hold", "2 0s B1:create:c land=A1:create:a ok", "3 0s A1:create:b answer ok", "4 0s B1:create:c answer ok", "5 200ms B1:create:d answer ok"},
			keys:     []string{"a", "b", "c", "d"},
		},
		{
			schedule: "1:hold,3:land=A1:create:a",
			trace:    []string{"1 0s A1:create:a hold", "2 0s B1:create:c answer ok", "3 100ms A1:create:b land=A1:create:a ok, its caller gone", "4 100ms A1:create:b answer ok", "5 200ms B1:create:d answer ok"},
			errs:     map[string]error{"a": context.DeadlineExceeded},
			keys:     []string{"a", "b", "c", "d"},
		},
		{
			schedule: "1:kill",
			trace:    []string{"1 0s A1:create:a kill", "2 0s B1:create:c answer ok", "3 200ms B1:create:d answer ok"},
			errs:     map[string]error{"a": ErrKilled, "b": ErrKilled},
			keys:     []string{"c", "d"},
			killed:   []string{"A1"},
		},
		{
			schedule: "1:pause",
			trace:    []string{"1 0s A1:create:a pause", "2 0s B1:create:c answer ok", "3 200ms B1:create:d answer ok", "heal 200ms resume=A1"},
			errs:     map[string]error{"a": context.DeadlineExceeded, "b": context.DeadlineExceeded},
			keys:     []string{"c", "d"},
		},
		{
			schedule: "1:pause,2:resume=A1",
			trace:    []string{"1 0s A1:create:a pause", "2 0s B1:create:c resume=A1", "3 0s A1:create:a answer ok", "4 0s A1:create:b answer ok", "5 0s B1:create:c answer ok", "6 200ms B1:create:d answer ok"},
			keys:     []string{"a", "b", "c", "d"},
		},
	} {
		t.Run(c.schedule, func(t *testing.T) {
			var o *outcomes
			res := run(t, Options{}, mustParse(t, c.schedule), nil, func(r *Run) { o = pair(r) })
			if len(res.failures) > 0 {
				t.Fatal(res.failures)
			}
			if got := lines(res); !slices.Equal(got, c.trace) {
				t.Errorf("trace\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(c.trace, "\n"))
			}
			for _, k := range []string{"a", "b", "c", "d"} {
				if got, want := o.errs[k], c.errs[k]; !errors.Is(got, want) || (want == nil) != (got == nil) {
					t.Errorf("the create of %s answered %v, want %v", k, got, want)
				}
			}
			if got := o.keys(); !slices.Equal(got, c.keys) {
				t.Errorf("the journal holds %v, want %v", got, c.keys)
			}
			if !slices.Equal(o.killed, c.killed) {
				t.Errorf("killed %v, want %v", o.killed, c.killed)
			}
		})
	}
}

func TestACallerWhoseContextEndsWhileItsCallIsHeldGetsItsErrorAndTheCallStillLands(t *testing.T) {
	var o *outcomes
	res := run(t, Options{}, mustParse(t, "1:hold"), nil, func(r *Run) {
		o = &outcomes{j: mem.New(), errs: map[string]error{}}
		a := r.Process("A", nil).Gate(o.j, "")
		ended := make(chan time.Time, 1)
		go func() {
			o.set("a", create(a, "a"))
			ended <- time.Now()
		}()
		start := time.Now()
		at := <-ended
		if d := at.Sub(start); d != 100*time.Millisecond {
			r.Errorf("the caller got its answer after %v, want its context's 100ms", d)
		}
		if _, _, err := o.j.Get(context.Background(), "a"); !errors.Is(err, journal.ErrNotFound) {
			r.Errorf("the held create took effect before it landed: %v", err)
		}
		r.Heal()
		time.Sleep(time.Second)
	})
	if len(res.failures) > 0 {
		t.Fatal(res.failures)
	}
	if !errors.Is(o.errs["a"], context.DeadlineExceeded) {
		t.Errorf("the caller got %v, want its context's error", o.errs["a"])
	}
	if !slices.Equal(o.keys(), []string{"a"}) {
		t.Errorf("the journal holds %v after the heal, want the held create landed", o.keys())
	}
}

func TestEveryCallOfAPausedProcessWaitsUntilItResumes(t *testing.T) {
	var o *outcomes
	res := run(t, Options{}, mustParse(t, "1:pause"), nil, func(r *Run) {
		o = &outcomes{j: mem.New(), errs: map[string]error{}}
		a := r.Process("A", nil).Gate(o.j, "")
		b := r.Process("B", nil).Gate(o.j, "")
		var wg sync.WaitGroup
		for _, k := range []string{"a", "b", "c"} {
			wg.Go(func() {
				_, err := a.Create(context.Background(), k, nil)
				o.set(k, err)
			})
		}
		for range runtime.NumGoroutine() {
			runtime.Gosched()
		}
		time.Sleep(time.Second)
		o.set("x", create(b, "x"))
		if keys := o.keys(); !slices.Equal(keys, []string{"x"}) {
			r.Errorf("while A is paused the journal holds %v", keys)
		}
		r.Heal()
		wg.Wait()
	})
	if len(res.failures) > 0 {
		t.Fatal(res.failures)
	}
	if keys := o.keys(); !slices.Equal(keys, []string{"a", "b", "c", "x"}) {
		t.Errorf("after the heal the journal holds %v", keys)
	}
	for k, err := range o.errs {
		if err != nil {
			t.Errorf("the create of %s answered %v", k, err)
		}
	}
}

func TestTheFixedOrderHoldsWhateverOrderTheCallsArriveIn(t *testing.T) {
	want := []string{"1 0s A1:append:l/log/00000000000000000001 answer ok", "2 0s A1:get:z answer not found", "3 0s A2:get:a answer not found", "4 0s B1:get:a answer not found"}
	for _, arrival := range [][]int{{0, 1, 2, 3}, {3, 2, 1, 0}, {1, 3, 0, 2}, {2, 0, 3, 1}} {
		res := run(t, Options{}, nil, nil, func(r *Run) {
			j := mem.New()
			a1 := r.Process("A", nil).Gate(j, "")
			a2 := r.Process("A", nil).Gate(j, "")
			b1 := r.Process("B", nil).Gate(j, "")
			calls := []func(){
				func() { _ = get(b1, "a") },
				func() { _ = get(a2, "a") },
				func() { _ = get(a1, "z") },
				func() { _ = a1.Append(context.Background(), "l/", 1, nil) },
			}
			var wg sync.WaitGroup
			for n, i := range arrival {
				wg.Go(calls[i])
				for {
					r.mu.Lock()
					arrived := len(r.pending)
					r.mu.Unlock()
					if arrived > n {
						break
					}
					runtime.Gosched()
				}
			}
			wg.Wait()
		})
		if got := lines(res); !slices.Equal(got, want) {
			t.Errorf("calls arriving in the order %v made\n%s\nwant\n%s", arrival, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
}

func TestEveryScheduleOfOneDepartureRunTwiceMakesTheSameTrace(t *testing.T) {
	e := search(t, Options{Depth: 1, Twice: true, All: true}, func(r *Run) { pair(r) })
	if len(e.failed) > 0 {
		t.Fatal(e.failed)
	}
	if len(e.ran) != 1+6+6+5+5 || e.same != len(e.ran) {
		t.Errorf("%d schedules ran twice and %d of them made the same trace twice, want 23 and 23", len(e.ran), e.same)
	}
}

func TestTheSearchRunsEveryScheduleWithinTheBoundOnce(t *testing.T) {
	t.Run("one process", func(t *testing.T) {
		e := search(t, Options{Depth: 2, All: true}, func(r *Run) {
			a := r.Process("A", func() {}).Gate(mem.New(), "")
			for range 3 {
				_ = get(a, "k")
			}
			r.Heal()
			time.Sleep(time.Second)
		})
		if len(e.failed) > 0 {
			t.Fatal(e.failed)
		}
		faults := []string{"fail", "hold", "kill", "pause"}
		want := []string{""}
		for _, step := range []string{"1", "2", "3"} {
			for _, f := range faults {
				want = append(want, step+":"+f)
			}
		}
		for _, first := range []string{"1:fail", "1:hold", "2:fail", "2:hold"} {
			for _, step := range []string{"2", "3"} {
				if step <= first[:1] {
					continue
				}
				for _, f := range faults {
					want = append(want, first+","+step+":"+f)
				}
				if strings.HasSuffix(first, "hold") {
					want = append(want, first+","+step+":land=A1:get:k")
				}
			}
		}
		if len(want) != 1+12+27 {
			t.Fatalf("the hand count is %d", len(want))
		}
		slices.Sort(want)
		if got := slices.Sorted(slices.Values(e.ran)); !slices.Equal(got, want) {
			t.Errorf("ran %d schedules\n%s\nwant %d\n%s", len(got), strings.Join(got, "\n"), len(want), strings.Join(want, "\n"))
		}
	})
	t.Run("two processes", func(t *testing.T) {
		e := search(t, Options{Depth: 2, All: true}, func(r *Run) {
			j := mem.New()
			a := r.Process("A", func() {}).Gate(j, "")
			b := r.Process("B", func() {}).Gate(j, "")
			var wg sync.WaitGroup
			wg.Go(func() { _ = get(a, "k") })
			wg.Go(func() { _ = get(b, "k") })
			wg.Wait()
			r.Heal()
			time.Sleep(time.Second)
		})
		if len(e.failed) > 0 {
			t.Fatal(e.failed)
		}
		want := []string{
			"",
			"1:call=B1:get:k", "1:fail", "1:hold", "1:kill", "1:pause",
			"2:fail", "2:hold", "2:kill", "2:pause",
			"1:call=B1:get:k,2:fail", "1:call=B1:get:k,2:hold", "1:call=B1:get:k,2:kill", "1:call=B1:get:k,2:pause",
			"1:fail,2:fail", "1:fail,2:hold", "1:fail,2:kill", "1:fail,2:pause",
			"1:hold,2:fail", "1:hold,2:hold", "1:hold,2:kill", "1:hold,2:pause", "1:hold,2:land=A1:get:k",
			"1:kill,2:fail", "1:kill,2:hold", "1:kill,2:kill", "1:kill,2:pause",
			"1:pause,2:fail", "1:pause,2:hold", "1:pause,2:kill", "1:pause,2:pause", "1:pause,2:resume=A1",
		}
		slices.Sort(want)
		if got := slices.Sorted(slices.Values(e.ran)); !slices.Equal(got, want) {
			t.Errorf("ran %d schedules\n%s\nwant %d\n%s", len(got), strings.Join(got, "\n"), len(want), strings.Join(want, "\n"))
		}
	})
}

func TestTheSearchStopsAtTheFirstFailingSchedule(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	e := search(t, Options{Depth: 2}, func(r *Run) {
		o := pair(r)
		if errors.Is(o.errs["a"], ErrLost) {
			r.Errorf("a was lost")
		}
	})
	if len(e.failed) != 1 || !strings.Contains(e.failed[0], "schedule 1:lose failed") || !strings.Contains(e.failed[0], "KITVA_SIM_SCHEDULE='1:lose'") {
		t.Errorf("the search reported %q", e.failed)
	}
	if want := []string{"", "1:call=B1:create:c", "1:fail", "1:lose"}; !slices.Equal(e.ran, want) {
		t.Errorf("the search ran %q, want %q", e.ran, want)
	}
}

func TestAGoroutineLeftBlockedFailsTheRun(t *testing.T) {
	res := run(t, Options{}, nil, nil, func(*Run) {
		never := make(chan struct{})
		go func() { <-never }()
	})
	if !slices.ContainsFunc(res.failures, func(f string) bool { return strings.HasPrefix(f, "the bubble did not end: deadlock") }) {
		t.Errorf("the run failed with %q", res.failures)
	}
}

func TestARunPastItsLimitFails(t *testing.T) {
	res := run(t, Options{Limit: time.Second}, nil, nil, func(r *Run) {
		a := r.Process("A", nil).Gate(mem.New(), "")
		for {
			if err := get(a, "k"); errors.Is(err, ErrKilled) {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	if !slices.Contains(res.failures, "the run did not end within 1s") {
		t.Errorf("the run failed with %q", res.failures)
	}
}

func TestARunThatDepartsFromTheRunItExtendsSaysSo(t *testing.T) {
	var runs atomic.Int32
	scenario := func(r *Run) {
		a := r.Process("A", nil).Gate(mem.New(), "")
		_ = get(a, "k")
		if runs.Add(1) == 1 {
			_ = get(a, "first")
		} else {
			_ = get(a, "later")
		}
	}
	parent := run(t, Options{}, nil, nil, scenario)
	child := run(t, Options{}, mustParse(t, "2:fail"), parent, scenario)
	if !slices.ContainsFunc(child.failures, func(f string) bool { return strings.Contains(f, "departs from the run it extends") }) {
		t.Errorf("the run failed with %q", child.failures)
	}
	other := run(t, Options{}, mustParse(t, "1:land=A1:get:k"), nil, scenario)
	if !slices.ContainsFunc(other.failures, func(f string) bool { return strings.Contains(f, "is not a choice at step 1") }) {
		t.Errorf("the run failed with %q", other.failures)
	}
}

func TestAScheduleReadsAsItIsWritten(t *testing.T) {
	for _, text := range []string{"12:lose", "3:call=B1:get:t/lock,40:pause", "1:hold,2:land=A1:append:t/log/00000000000000000001#2,9:resume=A2"} {
		s, err := parse(text)
		if err != nil || s.String() != text {
			t.Errorf("%q reads as %q, %v", text, s, err)
		}
	}
	for _, text := range []string{"", "12", "0:fail", "x:fail", "3:answer", "3:call", "3:fail=A1", "3:nothing", "4:fail,3:hold", "4:fail,4:hold"} {
		if s, err := parse(text); err == nil {
			t.Errorf("%q reads as %q", text, s)
		}
	}
}

func TestTheSharedJournalFindsWhatNoLedgerMaySend(t *testing.T) {
	ctx := context.Background()
	s := NewShared(func(parent, child string) string { return parent + "pins/" + strings.TrimSuffix(child, "/") })
	if _, err := s.Create(ctx, "t/lock", []byte(`{"floor":"2"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, "b/lock", []byte(`{"floor":"1"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, "b/root", []byte(`{"through":"3"}`)); err != nil {
		t.Fatal(err)
	}
	for n := range uint64(4) {
		if err := s.Append(ctx, "t/", n+1, nil); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.Trim(ctx, "t/", 1, 2, 3)
	_, _ = s.Replace(ctx, "t/lock", []byte(`{}`), "")
	_ = s.Delete(ctx, "t/pins/b")
	_ = s.Trim(ctx, "t/probe/x/", 7)
	want := []string{
		"t/log/00000000000000000003 trimmed while t/lock carries floor 2",
		"t/lock replaced under an empty tag",
		"t/pins/b deleted while b/lock carries floor 1, below through 3",
	}
	if got := s.Broken(); !slices.Equal(got, want) {
		t.Errorf("found\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	s.Excuse("t/log/")
	if got := s.Broken(); !slices.Equal(got, want[1:]) {
		t.Errorf("after the excuse it holds %v", got)
	}
	landed := map[string]int{}
	s.OnLanded(func(c mem.Call) { landed[c.Op]++ })
	_, _ = s.Create(ctx, "x", nil)
	_, _, _ = s.Get(ctx, "x")
	if !maps.Equal(landed, map[string]int{"create": 1, "get": 1}) {
		t.Errorf("landed %v", landed)
	}
	if lock := s.LockOf("b/"); lock.Floor != 1 {
		t.Errorf("the lock of b/ carries floor %d", lock.Floor)
	}
}
