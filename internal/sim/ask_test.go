package sim

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
)

var errNo = errors.New("no")

type asking struct {
	answered int
	took     time.Duration
	err      error
}

func asks(r *Run, answer error) (a asking) {
	from, to := r.Process("B", nil), r.Process("A", func() {})
	j := mem.New()
	var wg sync.WaitGroup
	wg.Go(func() { _, _ = create(to.Gate(j, ""), "k"), create(to.Gate(j, ""), "l") })
	wg.Go(func() {
		time.Sleep(10 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		began := time.Now()
		a.err = from.Ask(ctx, "A", func() error {
			a.answered++
			return answer
		})
		a.took = time.Since(began)
	})
	wg.Wait()
	return a
}

func TestAQuestionToAnotherProcessIsAStepThatAKillAndAPauseOfThatProcessReach(t *testing.T) {
	for _, c := range []struct {
		schedule string
		answer   error
		step     string
		want     asking
	}{
		{"", nil, "3 10ms B1:ask:A answer ok", asking{1, 0, nil}},
		{"", errNo, "3 10ms B1:ask:A answer error: no", asking{1, 0, errNo}},
		{"3:fail", nil, "3 10ms B1:ask:A fail", asking{0, 0, ErrFailed}},
		{"1:kill", nil, "2 10ms B1:ask:A answer error: sim: the process was killed", asking{0, 0, ErrKilled}},
		{"1:pause", nil, "2 10ms B1:ask:A answer no answer", asking{0, 50 * time.Millisecond, context.DeadlineExceeded}},
		{"1:pause,2:fail", nil, "2 10ms B1:ask:A fail", asking{0, 0, ErrFailed}},
		{"1:stall", nil, "2 10ms B1:ask:A answer ok", asking{1, 0, nil}},
	} {
		var got asking
		res := run(t, Options{Stall: time.Second}, mustParse(t, c.schedule), nil, func(r *Run) { got = asks(r, c.answer) })
		if len(res.failures) > 0 || !slices.Contains(lines(res), c.step) {
			t.Errorf("under %q it made %q, %v, want %q", c.schedule, lines(res), res.failures, c.step)
		}
		if got.answered != c.want.answered || got.took != c.want.took || !errors.Is(got.err, c.want.err) || (got.err == nil) != (c.want.err == nil) {
			t.Errorf("under %q the question came to %v, want %v", c.schedule, got, c.want)
		}
	}
}

func TestAQuestionOffersItsFailureAloneAndTakesNoChoiceFromTheCallsBesideIt(t *testing.T) {
	var asked error
	res := run(t, Options{Stall: time.Second}, mustParse(t, "2:stall"), nil, func(r *Run) {
		a, b := r.Process("A", nil), r.Process("B", nil)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		var wg sync.WaitGroup
		wg.Go(func() { _ = a.Ask(ctx, "B", func() error { return nil }) })
		wg.Go(func() { _ = get(a.Gate(mem.New(), ""), "k") })
		wg.Go(func() { asked = b.Ask(ctx, "A", func() error { return nil }) })
		wg.Wait()
	})
	choices := func(n int) (names []string) {
		for _, s := range res.trace {
			if s.N == n {
				for _, c := range s.Choices {
					names = append(names, c.String())
				}
			}
		}
		return names
	}
	if got := choices(1); !slices.Equal(got, []string{"fail"}) {
		t.Errorf("a question offers %v", got)
	}
	if got := choices(2); !slices.Equal(got, []string{"fail", "hold", "drop", "stall", "kill", "pause"}) {
		t.Errorf("a read between two questions offers %v", got)
	}
	if got := lines(res)[2]; asked != nil || got != "3 0s B1:ask:A answer ok" {
		t.Errorf("a question pending as the store stalled came to %v: %s", asked, got)
	}
}

func TestAQuestionGoesToTheProcessThatItsSlotRunsByThen(t *testing.T) {
	answered := 0
	res := run(t, Options{}, mustParse(t, "1:kill"), nil, func(r *Run) {
		b := r.Process("B", nil)
		_ = create(r.Process("A", func() {}).Gate(mem.New(), ""), "k")
		r.Process("A", nil)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := b.Ask(ctx, "A", func() error { answered++; return nil }); err != nil {
			r.Errorf("the second process of a slot whose first was killed answers %v", err)
		}
	})
	if len(res.failures) > 0 || answered != 1 {
		t.Errorf("it answered %d questions: %v", answered, res.failures)
	}
}
