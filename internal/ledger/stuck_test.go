package ledger

import (
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/kitvapb"
)

func writerAtTheDefaults(h *harness) (*Ledger, *wire) {
	w := &wire{Journal: h.mem, t: h.t}
	a, err := Open(h.ctx, Config{Journal: w, Prefix: "t/", TTL: 6 * time.Second, Renew: 2 * time.Second, Log: h.log})
	h.must(err)
	h.ledgers, h.wires = append(h.ledgers, a), append(h.wires, w)
	h.must(a.Acquire(h.ctx, func() {}))
	h.must(a.Begin(h.ctx, &recorded{}))
	return a, w
}

func TestAWriterIsStuckAValidityAfterItsAppendsFirstDeadlineAndUntilItLands(t *testing.T) {
	for _, c := range []struct {
		name    string
		records []*kitvapb.Record
		after   time.Duration
	}{
		{"a small append", txn(2), 8 * time.Second},
		{"an append of 3 MiB", putOf(3 << 20), 11 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, aw := writerAtTheDefaults(h)
				held := aw.on("append", "t/*", hold, every)
				done := make(chan error, 1)
				go func() { done <- a.Append(h.ctx, c.records) }()
				time.Sleep(c.after - time.Nanosecond)
				if a.Stuck() {
					t.Errorf("the writer is stuck before %v", c.after)
				}
				time.Sleep(time.Nanosecond)
				if !a.Stuck() {
					t.Errorf("the writer is not stuck after %v", c.after)
				}
				time.Sleep(time.Minute)
				if !a.Stuck() || !a.Valid() {
					t.Errorf("a minute later the writer is stuck: %v, and its lock valid: %v", a.Stuck(), a.Valid())
				}
				held.open()
				h.must(<-done)
				if a.Stuck() {
					t.Error("the writer is stuck once its append landed")
				}
				h.must(a.Append(h.ctx, txn(3)))
				time.Sleep(time.Minute)
				if a.Stuck() {
					t.Error("a writer at rest is stuck")
				}
			})
		})
	}
}

func TestAStallOfFiveSecondsNeverMakesASmallAppendsWriterStuck(t *testing.T) {
	for _, c := range []struct {
		name     string
		answered bool
	}{{"what it caught is answered at its end", true}, {"what it caught is never answered", false}} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, aw := writerAtTheDefaults(h)
				held := aw.on("append", "t/*", hold, every)
				done := make(chan error, 1)
				go func() { done <- a.Append(h.ctx, txn(2)) }()
				sent := time.Now()
				for landed := false; !landed; {
					if time.Since(sent) == 5*time.Second {
						aw.mu.Lock()
						aw.plans = nil
						aw.mu.Unlock()
						if c.answered {
							held.open()
						}
					}
					if a.Stuck() {
						t.Errorf("the writer is stuck %v after its append was sent", time.Since(sent))
					}
					select {
					case err := <-done:
						h.must(err)
						landed = true
					case <-time.After(10 * time.Millisecond):
					}
				}
				held.open()
			})
		})
	}
}

func TestAWriterFencedWhileItsAppendOnlyFailsStopsTryingIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		aw.on("append", "t/*", fail, every)
		cutOff := aw.on("replace", "t/lock", fail, every)
		ended := make(chan error, 1)
		go func() { ended <- a.Append(h.ctx, txn(2)) }()
		<-cutOff.reached
		b, _ := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		h.must(b.Begin(h.ctx, &recorded{}))
		aw.mu.Lock()
		aw.plans = slices.DeleteFunc(aw.plans, func(p *plan) bool { return p == cutOff })
		aw.mu.Unlock()
		select {
		case <-a.Lost():
		case <-time.After(time.Minute):
			t.Fatal("the writer is not fenced")
		}
		select {
		case err := <-ended:
			if !errors.Is(err, ErrFenced) {
				t.Errorf("the append ended with %v", err)
			}
		case <-time.After(10 * time.Minute):
			t.Error("the append is tried 10 minutes after the writer was fenced")
		}
	})
}
