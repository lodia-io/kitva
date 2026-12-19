package sim

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/journal"
)

type echo struct {
	mu     sync.Mutex
	got    []string
	answer error
}

func (e *echo) note(format string, args ...any) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.got = append(e.got, fmt.Sprintf(format, args...))
	return e.answer
}

func (e *echo) calls() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.got)
}

func (e *echo) Get(_ context.Context, key string) ([]byte, string, error) {
	return []byte("data of " + key), "tag of " + key, e.note("get %s", key)
}

func (e *echo) Create(_ context.Context, key string, data []byte) (string, error) {
	return "tag of " + key, e.note("create %s %s", key, data)
}

func (e *echo) Replace(_ context.Context, key string, data []byte, tag string) (string, error) {
	return "tag of " + key, e.note("replace %s %s %s", key, data, tag)
}

func (e *echo) List(_ context.Context, dir string) ([]string, error) {
	return []string{dir + "x"}, e.note("list %s", dir)
}

func (e *echo) Delete(_ context.Context, keys ...string) error { return e.note("delete %v", keys) }

func (e *echo) Append(_ context.Context, log string, index uint64, data []byte) error {
	return e.note("append %s %d %s", log, index, data)
}

func (e *echo) Read(_ context.Context, log string, index uint64) ([]byte, error) {
	return fmt.Appendf(nil, "data of %s %d", log, index), e.note("read %s %d", log, index)
}

func (e *echo) Trim(_ context.Context, log string, indexes ...uint64) error {
	return e.note("trim %s %v", log, indexes)
}

type operation struct {
	name  string
	write bool
	step  string
	call  func(context.Context, journal.Journal) string
	sends string
}

func operations(prefix string) []operation {
	return []operation{
		{"get", false, "get:" + prefix + "k", func(ctx context.Context, j journal.Journal) string {
			data, tag, err := j.Get(ctx, prefix+"k")
			return fmt.Sprint(string(data), tag, err)
		}, "get " + prefix + "k"},
		{"create", true, "create:" + prefix + "k", func(ctx context.Context, j journal.Journal) string {
			tag, err := j.Create(ctx, prefix+"k", []byte("new"))
			return fmt.Sprint(tag, err)
		}, "create " + prefix + "k new"},
		{"replace", true, "replace:" + prefix + "k", func(ctx context.Context, j journal.Journal) string {
			tag, err := j.Replace(ctx, prefix+"k", []byte("new"), "old")
			return fmt.Sprint(tag, err)
		}, "replace " + prefix + "k new old"},
		{"list", false, "list:" + prefix + "d/", func(ctx context.Context, j journal.Journal) string {
			keys, err := j.List(ctx, prefix+"d/")
			return fmt.Sprint(keys, err)
		}, "list " + prefix + "d/"},
		{"delete", true, "delete:" + prefix + "a+" + prefix + "b", func(ctx context.Context, j journal.Journal) string {
			return fmt.Sprint(j.Delete(ctx, prefix+"a", prefix+"b"))
		}, "delete [" + prefix + "a " + prefix + "b]"},
		{"append", true, "append:" + prefix + "log/00000000000000000007", func(ctx context.Context, j journal.Journal) string {
			return fmt.Sprint(j.Append(ctx, prefix, 7, []byte("new")))
		}, "append " + prefix + " 7 new"},
		{"read", false, "read:" + prefix + "log/00000000000000000007", func(ctx context.Context, j journal.Journal) string {
			data, err := j.Read(ctx, prefix, 7)
			return fmt.Sprint(string(data), err)
		}, "read " + prefix + " 7"},
		{"trim", true, "trim:" + prefix + "log/00000000000000000007+1", func(ctx context.Context, j journal.Journal) string {
			return fmt.Sprint(j.Trim(ctx, prefix, 7, 8))
		}, "trim " + prefix + " [7 8]"},
	}
}

func TestEveryOperationIsOneStepWithTheAnswerOfTheJournalAndItsFaults(t *testing.T) {
	for _, answer := range []error{nil, journal.ErrNotFound, journal.ErrRefused, errors.New("cut")} {
		for _, o := range operations("t/") {
			j := &echo{answer: answer}
			want := o.call(context.Background(), &echo{answer: answer})
			var got string
			res := run(t, Options{Stall: time.Second}, nil, nil, func(r *Run) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				got = o.call(ctx, r.Process("A", nil).Gate(j, "t/probe/"))
			})
			if len(res.failures) > 0 {
				t.Fatal(res.failures)
			}
			if got != want {
				t.Errorf("%s answering %v answers %q through the gate, want %q", o.name, answer, got, want)
			}
			sends := []string{o.sends}
			if o.name == "read" {
				sends = []string{o.sends, o.sends}
			}
			if calls := j.calls(); !slices.Equal(calls, sends) {
				t.Errorf("%s reaches the journal as %q, want %q", o.name, calls, sends)
			}
			steps := res.steps()
			if len(steps) != 1 || steps[0].Call != "A1:"+o.step {
				t.Fatalf("%s made the steps %v, want one of A1:%s", o.name, steps, o.step)
			}
			faults := []choice{{kind: fail}, {kind: hold}, {kind: drop}, {kind: stall}, {kind: kill}, {kind: pause}}
			if o.write {
				faults = []choice{{kind: fail}, {kind: lose}, {kind: strand}, {kind: hold}, {kind: drop}, {kind: stall}, {kind: kill}, {kind: pause}}
			}
			if o.name == "read" && answer == nil {
				faults = slices.Insert(faults, 1, choice{kind: garble})
			}
			if !slices.Equal(steps[0].Choices, faults) {
				t.Errorf("%s may %v, want %v", o.name, steps[0].Choices, faults)
			}
		}
	}
}

func TestAReadMayBeAnsweredWithAByteChangedOnlyWhereItsIndexHoldsAnEntryAtItsStep(t *testing.T) {
	res := run(t, Options{}, nil, nil, func(r *Run) {
		j := mem.New()
		a, b := r.Process("A", nil).Gate(j, ""), r.Process("B", nil).Gate(j, "")
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _ = a.Read(ctx, "t/", 1)
		var wg sync.WaitGroup
		wg.Go(func() { _ = a.Append(ctx, "t/", 1, []byte("abcd")) })
		wg.Go(func() { _, _ = b.Read(ctx, "t/", 1) })
		wg.Wait()
		_ = a.Trim(ctx, "t/", 1)
		_, _ = a.Read(ctx, "t/", 1)
		_ = a.Append(ctx, "t/", 1, nil)
		_, _ = a.Read(ctx, "t/", 1)
	})
	if len(res.failures) > 0 {
		t.Fatal(res.failures)
	}
	var garbled []string
	for _, s := range res.steps() {
		if slices.Contains(s.Choices, choice{kind: garble}) {
			garbled = append(garbled, s.Call)
		}
	}
	if len(res.steps()) != 7 || !slices.Equal(garbled, []string{"B1:read:t/log/00000000000000000001"}) {
		t.Errorf("a byte may be changed in the answers of %q, want of B's read alone, of the steps\n%s", garbled, strings.Join(lines(res), "\n"))
	}
}

func TestOnlyCallsWhollyUnderThePrefixPassTheGate(t *testing.T) {
	steps := func(through, prefix string, sent int) []string {
		var made []string
		res := run(t, Options{}, nil, nil, func(r *Run) {
			j := &echo{}
			g := r.Process("A", nil).Gate(j, through)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			for _, o := range operations(prefix) {
				_ = o.call(ctx, g)
			}
			if calls := j.calls(); len(calls) != sent {
				r.Errorf("the journal got %q, want %d calls", calls, sent)
			}
		})
		if len(res.failures) > 0 {
			t.Fatal(res.failures)
		}
		for _, s := range res.steps() {
			made = append(made, s.Call)
		}
		return made
	}
	if got := steps("t/probe/", "t/probe/x/", 8); len(got) > 0 {
		t.Errorf("calls under the prefix made the steps %q", got)
	}
	for _, c := range [][2]string{{"t/probe/", "t/"}, {"t/probe/", "t/prob"}, {"", "t/probe/"}} {
		if got := steps(c[0], c[1], 9); len(got) != 8 {
			t.Errorf("with %q passing, calls under %q made the steps %q, want 8", c[0], c[1], got)
		}
	}
	res := run(t, Options{}, nil, nil, func(r *Run) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = r.Process("A", nil).Gate(&echo{}, "t/probe/").Delete(ctx, "t/probe/x", "t/k")
	})
	if got := lines(res); !slices.Equal(got, []string{"1 0s A1:delete:t/probe/x+t/k answer ok"}) {
		t.Errorf("a delete of a key under the prefix and one outside made %q", got)
	}
}

func TestACallWithNoDeadlineFailsTheRun(t *testing.T) {
	for _, through := range []string{"", "t/"} {
		for _, o := range operations("t/") {
			res := run(t, Options{}, nil, nil, func(r *Run) {
				_ = o.call(context.Background(), r.Process("A", nil).Gate(&echo{}, through))
			})
			if len(res.failures) != 1 || !strings.HasPrefix(res.failures[0], "A1 sent "+o.name+":t/") || !strings.HasSuffix(res.failures[0], " with no deadline") {
				t.Errorf("a %s with no deadline and %q passing failed its run with %q", o.name, through, res.failures)
			}
		}
	}
}

func TestAHeldWriteLandsWithWhatItsCallerSent(t *testing.T) {
	for _, c := range []struct {
		name string
		call func(context.Context, journal.Journal) func()
		want string
	}{
		{"create", func(ctx context.Context, j journal.Journal) func() {
			data := []byte("sent")
			_, _ = j.Create(ctx, "k", data)
			return func() { copy(data, "oops") }
		}, "create k sent"},
		{"replace", func(ctx context.Context, j journal.Journal) func() {
			data := []byte("sent")
			_, _ = j.Replace(ctx, "k", data, "old")
			return func() { copy(data, "oops") }
		}, "replace k sent old"},
		{"append", func(ctx context.Context, j journal.Journal) func() {
			data := []byte("sent")
			_ = j.Append(ctx, "l/", 1, data)
			return func() { copy(data, "oops") }
		}, "append l/ 1 sent"},
		{"delete", func(ctx context.Context, j journal.Journal) func() {
			keys := []string{"a", "b"}
			_ = j.Delete(ctx, keys...)
			return func() { keys[0], keys[1] = "x", "y" }
		}, "delete [a b]"},
		{"trim", func(ctx context.Context, j journal.Journal) func() {
			indexes := []uint64{1, 2}
			_ = j.Trim(ctx, "l/", indexes...)
			return func() { indexes[0], indexes[1] = 8, 9 }
		}, "trim l/ [1 2]"},
	} {
		for _, fault := range []string{"1:hold", "1:strand"} {
			j := &echo{}
			res := run(t, Options{}, mustParse(t, fault), nil, func(r *Run) {
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer cancel()
				c.call(ctx, r.Process("A", nil).Gate(j, ""))()
				if calls := j.calls(); len(calls) > 0 {
					r.Errorf("the journal got %q before the heal", calls)
				}
				r.Heal()
				time.Sleep(time.Second)
			})
			if len(res.failures) > 0 {
				t.Fatal(res.failures)
			}
			if calls := j.calls(); !slices.Equal(calls, []string{c.want}) {
				t.Errorf("a %s under %s landed as %q, want %q", c.name, fault, strings.Join(calls, ", "), c.want)
			}
		}
	}
}
