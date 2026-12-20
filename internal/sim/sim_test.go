package sim

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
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
			schedule: "1:strand",
			trace:    []string{"1 0s A1:create:a strand", "2 0s A1:create:b answer ok", "3 0s B1:create:c answer ok", "4 200ms B1:create:d answer ok", "heal 200ms A1:create:a land ok, its caller gone"},
			errs:     map[string]error{"a": ErrStranded},
			keys:     []string{"a", "b", "c", "d"},
		},
		{
			schedule: "1:strand,3:land=A1:create:a",
			trace:    []string{"1 0s A1:create:a strand", "2 0s A1:create:b answer ok", "3 0s B1:create:c land=A1:create:a ok, its caller gone", "4 0s B1:create:c answer ok", "5 200ms B1:create:d answer ok"},
			errs:     map[string]error{"a": ErrStranded},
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
			schedule: "1:drop",
			trace:    []string{"1 0s A1:create:a drop", "2 0s B1:create:c answer ok", "3 100ms A1:create:b answer ok", "4 200ms B1:create:d answer ok"},
			errs:     map[string]error{"a": context.DeadlineExceeded},
			keys:     []string{"b", "c", "d"},
		},
		{
			schedule: "1:stall",
			trace:    []string{"1 0s A1:create:a stall", "stall 150.000001ms A1:create:a land ok, its caller gone", "stall 150.000001ms A1:create:b land ok", "stall 150.000001ms B1:create:c land ok, its caller gone", "2 300ms B1:create:d answer ok"},
			errs:     map[string]error{"a": context.DeadlineExceeded, "c": context.DeadlineExceeded},
			keys:     []string{"a", "b", "c", "d"},
		},
		{
			schedule: "1:stall,2:stall",
			trace:    []string{"1 0s A1:create:a stall", "stall 150.000001ms A1:create:a land ok, its caller gone", "stall 150.000001ms A1:create:b land ok", "stall 150.000001ms B1:create:c land ok, its caller gone", "2 300ms B1:create:d stall", "heal 400ms B1:create:d land ok, its caller gone"},
			errs:     map[string]error{"a": context.DeadlineExceeded, "c": context.DeadlineExceeded, "d": context.DeadlineExceeded},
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
			res := run(t, Options{Stall: 150 * time.Millisecond}, mustParse(t, c.schedule), nil, func(r *Run) { o = pair(r) })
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

const header = "t/checkpoint/00000000000000000002"

func readObject(j journal.Journal) string {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	data, _, err := j.Get(ctx, header)
	if err != nil {
		return err.Error()
	}
	return string(data)
}

func TestAnObjectOfACheckpointRotsIsReadWrongOnceOrIsNotReadUntilTheHeal(t *testing.T) {
	for _, c := range []struct {
		schedule string
		trace    []string
		read     []string
		stored   string
		rotted   []string
	}{
		{
			schedule: "",
			trace:    []string{"1 0s A1:create:" + header + " answer ok", "2 0s A1:get:" + header + " answer ok", "3 100ms B1:get:" + header + " answer ok", "4 100ms B1:get:" + header + " answer ok"},
			read:     []string{"abcd", "abcd", "abcd"},
			stored:   "abcd",
		},
		{
			schedule: "1:rot",
			trace:    []string{"1 0s A1:create:" + header + " rot ok", "2 0s A1:get:" + header + " answer ok", "3 100ms B1:get:" + header + " answer ok", "4 100ms B1:get:" + header + " answer ok"},
			read:     []string{"absd", "absd", "absd"},
			stored:   "absd",
			rotted:   []string{header},
		},
		{
			schedule: "2:garble",
			trace:    []string{"1 0s A1:create:" + header + " answer ok", "2 0s A1:get:" + header + " garble ok", "3 100ms B1:get:" + header + " answer ok", "4 100ms B1:get:" + header + " answer ok"},
			read:     []string{"absd", "abcd", "abcd"},
			stored:   "abcd",
		},
		{
			schedule: "2:outage",
			trace:    []string{"1 0s A1:create:" + header + " answer ok", "2 0s A1:get:" + header + " outage", "3 100ms B1:get:" + header + " answer ok"},
			read:     []string{ErrFailed.Error(), ErrFailed.Error(), "abcd"},
			stored:   "abcd",
		},
	} {
		t.Run(c.schedule, func(t *testing.T) {
			j := mem.New()
			var read []string
			var rotted []string
			res := run(t, Options{}, mustParse(t, c.schedule), nil, func(r *Run) {
				a := r.Process("A", nil).Gate(j, "")
				b := r.Process("B", nil).Gate(j, "")
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				_, _ = a.Create(ctx, header, []byte("abcd"))
				cancel()
				read = append(read, readObject(a))
				time.Sleep(100 * time.Millisecond)
				read = append(read, readObject(b))
				r.Heal()
				read = append(read, readObject(b))
				rotted = r.Rotted()
				time.Sleep(time.Second)
			})
			if len(res.failures) > 0 {
				t.Fatal(res.failures)
			}
			if got := lines(res); !slices.Equal(got, c.trace) {
				t.Errorf("trace\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(c.trace, "\n"))
			}
			if !slices.Equal(read, c.read) {
				t.Errorf("the reads answered %q, want %q", read, c.read)
			}
			if stored := readObject(j); stored != c.stored {
				t.Errorf("the journal holds %q, want %q", stored, c.stored)
			}
			if !slices.Equal(rotted, c.rotted) {
				t.Errorf("the run rotted %v, want %v", rotted, c.rotted)
			}
		})
	}
}

func TestAReadOfAnEntryOfALogIsAnsweredWrongOnce(t *testing.T) {
	for _, c := range []struct {
		schedule string
		trace    []string
		read     []string
	}{
		{
			schedule: "",
			trace:    []string{"1 0s A1:append:t/log/00000000000000000001 answer ok", "2 0s A1:read:t/log/00000000000000000001 answer ok", "3 100ms B1:read:t/log/00000000000000000001 answer ok"},
			read:     []string{"abcd", "abcd"},
		},
		{
			schedule: "2:garble",
			trace:    []string{"1 0s A1:append:t/log/00000000000000000001 answer ok", "2 0s A1:read:t/log/00000000000000000001 garble ok", "3 100ms B1:read:t/log/00000000000000000001 answer ok"},
			read:     []string{"absd", "abcd"},
		},
	} {
		t.Run(c.schedule, func(t *testing.T) {
			j := mem.New()
			read := func(j journal.Journal) string {
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer cancel()
				data, err := j.Read(ctx, "t/", 1)
				if err != nil {
					return err.Error()
				}
				return string(data)
			}
			var got []string
			res := run(t, Options{}, mustParse(t, c.schedule), nil, func(r *Run) {
				a := r.Process("A", nil).Gate(j, "")
				b := r.Process("B", nil).Gate(j, "")
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				_ = a.Append(ctx, "t/", 1, []byte("abcd"))
				cancel()
				got = append(got, read(a))
				time.Sleep(100 * time.Millisecond)
				got = append(got, read(b))
				r.Heal()
				time.Sleep(time.Second)
			})
			if len(res.failures) > 0 {
				t.Fatal(res.failures)
			}
			if lines := lines(res); !slices.Equal(lines, c.trace) {
				t.Errorf("trace\n%s\nwant\n%s", strings.Join(lines, "\n"), strings.Join(c.trace, "\n"))
			}
			if !slices.Equal(got, c.read) {
				t.Errorf("the reads answered %q, want %q", got, c.read)
			}
			if stored := read(j); stored != "abcd" {
				t.Errorf("the journal holds %q, want abcd", stored)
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

func TestARunKnowsWhetherItDroppedACall(t *testing.T) {
	for _, c := range []struct {
		schedule string
		want     bool
	}{{"", false}, {"1:hold", false}, {"1:drop", true}} {
		run(t, Options{}, mustParse(t, c.schedule), nil, func(r *Run) {
			a := r.Process("A", nil).Gate(mem.New(), "")
			_ = create(a, "a")
			if got := r.Dropped(); got != c.want {
				t.Errorf("under %q a call was dropped: %v, want %v", c.schedule, got, c.want)
			}
		})
	}
}

func TestWhatAStallCaughtLandsOneATurnAndASecondStallEndsAtAnInstantOfItsOwn(t *testing.T) {
	var seen []int
	res := run(t, Options{Stall: 50 * time.Millisecond}, mustParse(t, "1:stall,2:stall"), nil, func(r *Run) {
		j := mem.New()
		a := r.Process("A", nil).Gate(j, "")
		r.Observe(func() {
			keys, _ := j.List(context.Background(), "")
			seen = append(seen, len(keys))
		})
		for range 2 {
			var wg sync.WaitGroup
			for range 3 {
				wg.Go(func() { _ = create(a, rand.Text()) })
			}
			wg.Wait()
		}
		time.Sleep(time.Second)
	})
	if got := slices.Compact(seen); len(res.failures) > 0 || !slices.Equal(got, []int{0, 1, 2, 3, 4, 5, 6}) {
		t.Errorf("the observer saw %v objects, and the run failed with %v", got, res.failures)
	}
	if at := res.trace[len(res.trace)-1].At; at != 100*time.Millisecond+3 {
		t.Errorf("the second stall ended at %v", at)
	}
}

func TestAHealEndsAStallForTheCallsThatComeAfterIt(t *testing.T) {
	res := run(t, Options{Stall: time.Second}, mustParse(t, "1:stall"), nil, func(r *Run) {
		a := r.Process("A", nil).Gate(mem.New(), "")
		_ = create(a, "a")
		r.Heal()
		time.Sleep(time.Millisecond)
		if err := create(a, "b"); err != nil {
			r.Errorf("a call after the heal was answered %v", err)
		}
	})
	if len(res.failures) > 0 {
		t.Error(res.failures)
	}
}

func TestAStallCatchesNoCallOfAPausedProcess(t *testing.T) {
	j := mem.New()
	res := run(t, Options{Stall: 150 * time.Millisecond}, mustParse(t, "1:pause,3:stall"), nil, func(r *Run) {
		a, b := r.Process("A", nil).Gate(j, ""), r.Process("B", nil).Gate(j, "")
		var wg sync.WaitGroup
		wg.Go(func() {
			for _, k := range []string{"a0", "a1", "a2", "a3"} {
				_ = create(a, k)
			}
		})
		wg.Go(func() {
			_ = create(b, "b0")
			time.Sleep(250 * time.Millisecond)
			_ = create(b, "b1")
		})
		wg.Wait()
		time.Sleep(time.Second)
	})
	if keys, _ := j.List(context.Background(), ""); len(res.failures) > 0 || slices.ContainsFunc(keys, func(k string) bool { return strings.HasPrefix(k, "a") }) {
		t.Errorf("a paused process's calls landed: %v, %v\n%s", keys, res.failures, strings.Join(lines(res), "\n"))
	}
}

func TestWhatAStallCaughtLandsBeforeAnyCallThatComesAfterIt(t *testing.T) {
	res := run(t, Options{Stall: 50 * time.Millisecond}, mustParse(t, "1:stall"), nil, func(r *Run) {
		j := mem.New()
		a, b := r.Process("A", nil).Gate(j, ""), r.Process("B", nil).Gate(j, "")
		var wg sync.WaitGroup
		wg.Go(func() { _, _ = create(a, "a"), create(a, "a1") })
		wg.Go(func() { _ = create(b, "b") })
		wg.Wait()
	})
	want := []string{"1 0s A1:create:a stall", "stall 50.000001ms A1:create:a land ok", "stall 50.000001ms B1:create:b land ok", "2 50.000001ms A1:create:a1 answer ok"}
	if got := lines(res); len(res.failures) > 0 || !slices.Equal(got, want) {
		t.Errorf("made %q, %v", got, res.failures)
	}
}

func TestAStrandedWriteLandsOnlyWhenItIsLanded(t *testing.T) {
	var o *outcomes
	res := run(t, Options{}, mustParse(t, "1:strand"), nil, func(r *Run) {
		o = &outcomes{j: mem.New(), errs: map[string]error{}}
		a := r.Process("A", nil).Gate(o.j, "")
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		start := time.Now()
		_, err := a.Create(ctx, "a", []byte("late"))
		if d := time.Since(start); d != 0 {
			r.Errorf("the caller got its error after %v", d)
		}
		o.set("a", err)
		time.Sleep(time.Second)
		if keys := o.keys(); len(keys) > 0 {
			r.Errorf("before the heal the journal holds %v", keys)
		}
		if _, err := a.Create(ctx, "b", nil); err != nil {
			r.Errorf("the next create answered %v", err)
		}
		r.Heal()
		time.Sleep(time.Second)
	})
	if len(res.failures) > 0 {
		t.Fatal(res.failures)
	}
	if !errors.Is(o.errs["a"], ErrStranded) {
		t.Errorf("the caller got %v, want %v", o.errs["a"], ErrStranded)
	}
	if data, _, err := o.j.Get(context.Background(), "a"); err != nil || string(data) != "late" {
		t.Errorf("after the heal a holds %q, %v", data, err)
	}
}

func TestAKillDropsThePendingCallsOfItsProcessAndNoCallInFlight(t *testing.T) {
	var o *outcomes
	res := run(t, Options{}, mustParse(t, "1:hold,2:kill"), nil, func(r *Run) {
		o = &outcomes{j: mem.New(), errs: map[string]error{}}
		a := r.Process("A", o.kill("A1")).Gate(o.j, "")
		b := r.Process("B", o.kill("B1")).Gate(o.j, "")
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		var wg sync.WaitGroup
		for _, k := range []string{"a", "b", "c", "d"} {
			wg.Go(func() {
				_, err := a.Create(ctx, k, nil)
				o.set(k, err)
			})
		}
		wg.Go(func() { o.set("x", create(b, "x")) })
		time.Sleep(time.Second)
		if keys := o.keys(); !slices.Equal(keys, []string{"x"}) {
			r.Errorf("before the heal the journal holds %v", keys)
		}
		r.Heal()
		wg.Wait()
	})
	if len(res.failures) > 0 {
		t.Fatal(res.failures)
	}
	if keys := o.keys(); !slices.Equal(keys, []string{"a", "x"}) {
		t.Errorf("after the heal the journal holds %v, want the call in flight at the kill and the other process's", keys)
	}
	if !slices.Equal(o.killed, []string{"A1"}) {
		t.Errorf("killed %v", o.killed)
	}
	for _, k := range []string{"b", "c", "d"} {
		if !errors.Is(o.errs[k], ErrKilled) {
			t.Errorf("the create of %s answered %v, want %v", k, o.errs[k], ErrKilled)
		}
	}
}

func TestEveryCallOfAPausedProcessWaitsUntilItResumes(t *testing.T) {
	var o *outcomes
	res := run(t, Options{}, mustParse(t, "1:pause"), nil, func(r *Run) {
		o = &outcomes{j: mem.New(), errs: map[string]error{}}
		paused := r.Process("A", nil)
		a, b := paused.Gate(o.j, ""), r.Process("B", nil).Gate(o.j, "")
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		var wg sync.WaitGroup
		for _, k := range []string{"a", "b", "c"} {
			wg.Go(func() {
				_, err := a.Create(ctx, k, nil)
				o.set(k, err)
			})
		}
		for range runtime.NumGoroutine() {
			runtime.Gosched()
		}
		time.Sleep(time.Second)
		var answered atomic.Bool
		wg.Go(func() { o.set("ask", paused.Ask(ctx, "B", func() error { answered.Store(true); return nil })) })
		time.Sleep(time.Second)
		if answered.Load() {
			r.Errorf("a question of the paused A was answered")
		}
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
			t.Errorf("after the heal %s came to %v", k, err)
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
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			calls := []func(){
				func() { _ = get(b1, "a") },
				func() { _ = get(a2, "a") },
				func() { _ = get(a1, "z") },
				func() { _ = a1.Append(ctx, "l/", 1, nil) },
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
	e := search(t, Options{Depth: 1, Stall: 150 * time.Millisecond, Twice: true, All: true}, func(r *Run) { pair(r) })
	if len(e.failed) > 0 {
		t.Fatal(e.failed)
	}
	if len(e.ran) != 1+9+8+7+8 || e.same != len(e.ran) {
		t.Errorf("%d schedules ran twice and %d of them made the same trace twice, want 33 and 33", len(e.ran), e.same)
	}
}

func TestTheSearchRunsEveryScheduleWithinTheBoundOnce(t *testing.T) {
	t.Run("one process", func(t *testing.T) {
		e := search(t, Options{Depth: 2, Stall: 50 * time.Millisecond, All: true}, func(r *Run) {
			a := r.Process("A", func() {}).Gate(mem.New(), "")
			for range 3 {
				_ = get(a, "k")
			}
			r.Heal()
			_ = get(a, "after the heal")
			time.Sleep(time.Second)
		})
		if len(e.failed) > 0 {
			t.Fatal(e.failed)
		}
		faults := []string{"fail", "hold", "drop", "kill", "pause"}
		want := []string{"", "1:stall"}
		for _, step := range []string{"1", "2", "3"} {
			for _, f := range faults {
				want = append(want, step+":"+f)
			}
		}
		for _, first := range []string{"1:fail", "1:hold", "1:drop", "1:stall", "2:fail", "2:hold", "2:drop"} {
			for _, step := range []string{"2", "3"} {
				if step <= first[:1] {
					continue
				}
				if step[0] == first[0]+1 && !strings.HasSuffix(first, "fail") {
					want = append(want, first+","+step+":stall")
				}
				for _, f := range faults {
					want = append(want, first+","+step+":"+f)
				}
				if strings.HasSuffix(first, "hold") {
					want = append(want, first+","+step+":land=A1:get:k")
				}
			}
		}
		if len(want) != 1+16+10+13+11+11+5+7+6 {
			t.Fatalf("the hand count is %d", len(want))
		}
		slices.Sort(want)
		if got := slices.Sorted(slices.Values(e.ran)); !slices.Equal(got, want) {
			t.Errorf("ran %d schedules\n%s\nwant %d\n%s", len(got), strings.Join(got, "\n"), len(want), strings.Join(want, "\n"))
		}
	})
	t.Run("the objects of a checkpoint", func(t *testing.T) {
		part := header + ".00"
		e := search(t, Options{Depth: 2, All: true}, func(r *Run) {
			a := r.Process("A", func() {}).Gate(mem.New(), "")
			_ = create(a, header)
			_ = create(a, part)
			_ = get(a, header)
			r.Heal()
			time.Sleep(time.Second)
		})
		if len(e.failed) > 0 {
			t.Fatal(e.failed)
		}
		creates := []string{"fail", "lose", "strand", "rot", "hold", "drop", "kill", "pause"}
		gets := []string{"fail", "garble", "outage", "hold", "drop", "kill", "pause"}
		want := []string{""}
		add := func(prefix, step string, choices ...string) {
			for _, c := range choices {
				want = append(want, prefix+step+":"+c)
			}
		}
		add("", "1", creates...)
		add("", "2", creates...)
		add("", "3", gets...)
		for _, first := range creates {
			if first == "kill" || first == "pause" {
				continue
			}
			var land []string
			if first == "hold" || first == "strand" {
				land = []string{"land=A1:create:" + header}
			}
			add("1:"+first+",", "2", slices.Concat(slices.DeleteFunc(slices.Clone(creates), func(c string) bool { return first == "rot" && c == "rot" }), land)...)
			add("1:"+first+",", "3", slices.Concat(gets, land)...)
			land = nil
			if first == "hold" || first == "strand" {
				land = []string{"land=A1:create:" + part}
			}
			add("2:"+first+",", "3", slices.Concat(gets, land)...)
		}
		if len(want) != 1+8+8+7+(4*15-1+2*17)+(4*7+2*8) {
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
			"1:call=B1:get:k", "1:fail", "1:hold", "1:drop", "1:kill", "1:pause",
			"2:fail", "2:hold", "2:drop", "2:kill", "2:pause",
			"1:call=B1:get:k,2:fail", "1:call=B1:get:k,2:hold", "1:call=B1:get:k,2:drop", "1:call=B1:get:k,2:kill", "1:call=B1:get:k,2:pause",
			"1:fail,2:fail", "1:fail,2:hold", "1:fail,2:drop", "1:fail,2:kill", "1:fail,2:pause",
			"1:hold,2:fail", "1:hold,2:hold", "1:hold,2:drop", "1:hold,2:kill", "1:hold,2:pause", "1:hold,2:land=A1:get:k",
			"1:drop,2:fail", "1:drop,2:hold", "1:drop,2:drop", "1:drop,2:kill", "1:drop,2:pause",
			"1:kill,2:fail", "1:kill,2:hold", "1:kill,2:drop", "1:kill,2:kill", "1:kill,2:pause",
			"1:pause,2:fail", "1:pause,2:hold", "1:pause,2:drop", "1:pause,2:kill", "1:pause,2:pause", "1:pause,2:resume=A1",
		}
		slices.Sort(want)
		if got := slices.Sorted(slices.Values(e.ran)); !slices.Equal(got, want) {
			t.Errorf("ran %d schedules\n%s\nwant %d\n%s", len(got), strings.Join(got, "\n"), len(want), strings.Join(want, "\n"))
		}
	})
}

func TestTheSearchOffersEveryFaultOfAWriteAndEveryOtherPendingCall(t *testing.T) {
	e := search(t, Options{Depth: 2, All: true}, func(r *Run) {
		j := mem.New()
		a := r.Process("A", func() {}).Gate(j, "")
		b := r.Process("B", func() {}).Gate(j, "")
		c := r.Process("C", func() {}).Gate(j, "")
		var wg sync.WaitGroup
		wg.Go(func() { _ = create(a, "k") })
		wg.Go(func() { _ = get(b, "k") })
		wg.Go(func() { _ = get(c, "k") })
		wg.Wait()
		r.Heal()
		time.Sleep(time.Second)
	})
	if len(e.failed) > 0 {
		t.Fatal(e.failed)
	}
	reads := []string{"drop", "fail", "hold", "kill", "pause"}
	writes := []string{"drop", "fail", "hold", "kill", "lose", "pause", "strand"}
	var want []string
	add := func(prefix, step string, choices ...string) {
		for _, c := range choices {
			want = append(want, prefix+step+":"+c)
		}
	}
	want = append(want, "")
	add("", "1", append([]string{"call=B1:get:k", "call=C1:get:k"}, writes...)...)
	add("", "2", append([]string{"call=C1:get:k"}, reads...)...)
	add("", "3", reads...)
	add("1:call=B1:get:k,", "2", append([]string{"call=C1:get:k"}, writes...)...)
	add("1:call=B1:get:k,", "3", reads...)
	add("1:call=C1:get:k,", "2", append([]string{"call=B1:get:k"}, writes...)...)
	add("1:call=C1:get:k,", "3", reads...)
	for _, f := range writes {
		var more []string
		switch f {
		case "hold", "strand":
			more = []string{"land=A1:create:k"}
		case "pause":
			more = []string{"resume=A1"}
		}
		add("1:"+f+",", "2", slices.Concat([]string{"call=C1:get:k"}, reads, more)...)
		add("1:"+f+",", "3", slices.Concat(reads, more)...)
	}
	add("2:call=C1:get:k,", "3", reads...)
	for _, f := range reads {
		var more []string
		switch f {
		case "hold":
			more = []string{"land=B1:get:k"}
		case "pause":
			more = []string{"resume=B1"}
		}
		add("2:"+f+",", "3", slices.Concat(reads, more)...)
	}
	if len(want) != 1+9+6+5+2*(8+5)+7*(6+5)+3*2+5+5*5+2 {
		t.Fatalf("the hand count is %d", len(want))
	}
	slices.Sort(want)
	if got := slices.Sorted(slices.Values(e.ran)); !slices.Equal(got, want) {
		t.Errorf("ran %d schedules\n%s\nwant %d\n%s", len(got), strings.Join(got, "\n"), len(want), strings.Join(want, "\n"))
	}
}

func TestThePartsOfASearchRunEachOfItsSchedulesOnce(t *testing.T) {
	for _, c := range []struct {
		name     string
		depth    int
		scenario func(*Run)
	}{
		{"one process", 3, func(r *Run) {
			a := r.Process("A", func() {}).Gate(mem.New(), "")
			for range 3 {
				_ = get(a, "k")
			}
		}},
		{"two processes", 2, func(r *Run) { pair(r) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			whole := search(t, Options{Depth: c.depth, All: true}, c.scenario)
			firsts := 0
			for _, s := range whole.ran {
				if s != "" && !strings.Contains(s, ",") {
					firsts++
				}
			}
			if len(whole.failed) > 0 || firsts < 12 || len(whole.ran) < 3*firsts {
				t.Fatalf("the whole search runs %d schedules, %d of them of one departure, and fails %v", len(whole.ran), firsts, whole.failed)
			}
			slices.Sort(whole.ran)
			for _, parts := range []int{1, 2, 3, firsts + 1} {
				ran := []string{""}
				for part := 1; part <= parts; part++ {
					e := search(t, Options{Depth: c.depth, All: true, part: part, parts: parts}, c.scenario)
					if len(e.failed) > 0 || e.ran[0] != "" || part > firsts != (len(e.ran) == 1) {
						t.Errorf("part %d of %d ran %q and failed %v", part, parts, e.ran, e.failed)
					}
					ran = append(ran, e.ran[1:]...)
				}
				slices.Sort(ran)
				if !slices.Equal(ran, whole.ran) {
					t.Errorf("%d parts ran %d schedules\n%s\nthe whole search %d\n%s", parts, len(ran), strings.Join(ran, "\n"), len(whole.ran), strings.Join(whole.ran, "\n"))
				}
			}
		})
	}
}

func TestAFailureIsReportedWithItsScheduleAtEveryDepth(t *testing.T) {
	for _, schedule := range []string{"", "3:lose", "1:fail,3:lose"} {
		e := search(t, Options{Depth: 2, All: true}, func(r *Run) {
			pair(r)
			r.mu.Lock()
			ran := r.schedule.String()
			r.mu.Unlock()
			if ran == schedule {
				r.Errorf("an acknowledged write is lost")
			}
		})
		if len(e.failed) != 1 || !strings.Contains(e.failed[0], "an acknowledged write is lost") || !strings.HasPrefix(e.failed[0], "schedule "+cmp.Or(schedule, "the default")+" failed") {
			t.Errorf("a failure under %q was reported as %q", schedule, e.failed)
		}
	}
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

func TestAScenarioWhoseGoroutineEndsBeforeItReturnsFailsItsRun(t *testing.T) {
	res := run(t, Options{}, nil, nil, func(r *Run) {
		pair(r)
		runtime.Goexit()
	})
	if !slices.Equal(res.failures, []string{"the scenario's goroutine ended before the scenario returned"}) {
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

func TestARunThatCallsOverAndOverAtOneInstantFails(t *testing.T) {
	res := run(t, Options{}, nil, nil, func(r *Run) {
		a := r.Process("A", nil).Gate(mem.New(), "")
		for !errors.Is(get(a, "k"), ErrKilled) {
		}
	})
	if !slices.Contains(res.failures, "the run did not end within 10000 steps") {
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
	for _, text := range []string{"12:lose", "3:call=B1:get:t/lock,40:pause", "1:drop,2:stall", "1:hold,2:land=A1:append:t/log/00000000000000000001#2,9:resume=A2"} {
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
	s := NewShared()
	if _, err := s.Create(ctx, "t/lock", []byte(`{"floor":"2"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, "b/lock", []byte(`{"floor":"1"}`)); err != nil {
		t.Fatal(err)
	}
	for n := range uint64(4) {
		if err := s.Append(ctx, "t/", n+1, nil); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.Trim(ctx, "t/", 1, 2, 3)
	_, _ = s.Replace(ctx, "t/lock", []byte(`{}`), "")
	_ = s.Trim(ctx, "t/probe/x/", 7)
	want := []string{
		"t/log/00000000000000000003 trimmed while t/lock carries floor 2",
		"t/lock replaced under an empty tag",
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

func TestTheSharedJournalFindsWhatNoWriteOfTheLockMayDo(t *testing.T) {
	const (
		held       = `{"holder":"a","term":"2","ttlMs":"600","seq":"3","floor":"4","collected":"1"}`
		challenged = `{"holder":"a","term":"2","ttlMs":"600","seq":"3","floor":"4","collected":"1","challenger":"b"}`
		released   = `{"holder":"a","term":"2","ttlMs":"600","seq":"3","floor":"4","collected":"1","released":true}`
		taken      = `{"holder":"b","term":"3","ttlMs":"600","floor":"4","collected":"1"}`
		unfinished = `{"holder":"f","term":"2","unfinished":true}`
	)
	for _, c := range []struct {
		name, was, is string
		stood         time.Duration
		want          string
	}{
		{"its first holder", `{}`, taken, 0, ""},
		{"a write by its holder", held, `{"holder":"a","term":"2","ttlMs":"600","seq":"4","floor":"5","collected":"2"}`, 0, ""},
		{"a challenge", held, challenged, 0, ""},
		{"its answer", challenged, `{"holder":"a","term":"2","ttlMs":"600","seq":"4","floor":"4","collected":"1"}`, time.Hour, ""},
		{"a take after a release", released, taken, 0, ""},
		{"a take under a challenge of the whole validity", challenged, taken, 600 * time.Millisecond, ""},
		{"a take under a younger challenge", challenged, taken, 599 * time.Millisecond, "t/lock was taken 599ms after its challenge, within its validity of 600ms"},
		{"a take under none", held, taken, time.Hour, "t/lock was taken from a holder nobody had challenged"},
		{"a lower term", released, `{"holder":"b","term":"1","ttlMs":"600","floor":"4"}`, 0, "t/lock went back from term 2 to 1"},
		{"a lower floor", released, `{"holder":"b","term":"3","ttlMs":"600","floor":"3"}`, 0, "t/lock went back from floor 4 to 3"},
		{"a challenge on a challenge", challenged, `{"holder":"a","term":"2","ttlMs":"600","seq":"3","floor":"4","collected":"1","challenger":"c"}`, time.Hour, "t/lock was challenged while it carried a challenge"},
		{"a challenge that moves the floor", held, `{"holder":"a","term":"2","ttlMs":"600","seq":"3","floor":"5","collected":"1","challenger":"b"}`, 0, "t/lock was changed by its challenge"},
		{"a fork's end at the floor of a whole checkpoint", unfinished, `{"holder":"f","term":"2","released":true,"floor":"4","collected":"4"}`, 0, ""},
		{"a fork's end without a floor", unfinished, `{"holder":"f","term":"2","released":true}`, 0, "t/lock was finished at floor 0, where no checkpoint reads whole"},
		{"a fork's end at a floor with no checkpoint", unfinished, `{"holder":"f","term":"2","released":true,"floor":"5","collected":"5"}`, 0, "t/lock was finished at floor 5, where no checkpoint reads whole"},
		{"a fork's end that is not released", unfinished, `{"holder":"f","term":"2","floor":"4"}`, 0, "t/lock was changed from"},
		{"a take of a lock whose fork has not finished", unfinished, taken, time.Hour, "t/lock was taken by b from a fork that had not finished"},
		{"a challenge of a lock whose fork has not finished", unfinished, `{"holder":"f","term":"2","unfinished":true,"challenger":"b"}`, 0, "t/lock was changed from"},
		{"a challenge that counts seq up", held, `{"holder":"a","term":"2","ttlMs":"600","seq":"4","floor":"4","collected":"1","challenger":"b"}`, 0, "t/lock was changed by its challenge"},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				s := NewShared()
				header := append(make([]byte, 4), frame(t, &kitvapb.CheckpointHeader{Format: 1})...)
				binary.BigEndian.PutUint32(header, crc32.Checksum(header[4:], crc32.MakeTable(crc32.Castagnoli)))
				if _, err := s.Create(ctx, "t/checkpoint/00000000000000000004", header); err != nil {
					t.Fatal(err)
				}
				tag, err := s.Create(ctx, "t/lock", []byte(c.was))
				if err != nil {
					t.Fatal(err)
				}
				s.Excuse("t/lock")
				time.Sleep(c.stood)
				if _, err := s.Replace(ctx, "t/lock", []byte(c.is), "another"); !errors.Is(err, journal.ErrRefused) || len(s.Broken()) > 0 {
					t.Errorf("a write that was refused, %v, broke %v", err, s.Broken())
				}
				if _, err := s.Replace(ctx, "t/lock", []byte(c.is), tag); err != nil {
					t.Fatal(err)
				}
				got := strings.Join(s.Broken(), "\n")
				if c.want == "" && got != "" || !strings.HasPrefix(got, c.want) || strings.Contains(got, "\n") {
					t.Errorf("found %q, want %q", got, c.want)
				}
			})
		})
	}
}
