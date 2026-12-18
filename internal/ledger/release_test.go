package ledger

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
)

func TestAReleaseIsSentAgainUntilTheLockIsKnownToBeReleased(t *testing.T) {
	for _, c := range []struct {
		name   string
		plan   func(h *harness, a *Ledger, aw *wire)
		writes int
	}{
		{"answered", func(*harness, *Ledger, *wire) {}, 1},
		{"its answer is lost", func(_ *harness, _ *Ledger, aw *wire) { aw.on("replace", "t/lock", lose).open() }, 1},
		{"it fails three times", func(_ *harness, _ *Ledger, aw *wire) {
			for range 3 {
				aw.on("replace", "t/lock", fail)
			}
		}, 4},
		{"its read fails too", func(_ *harness, _ *Ledger, aw *wire) {
			aw.on("replace", "t/lock", fail)
			aw.on("get", "t/lock", fail)
		}, 2},
		{"its read is never answered", func(_ *harness, _ *Ledger, aw *wire) {
			aw.on("replace", "t/lock", fail)
			aw.on("get", "t/lock", hold)
		}, 2},
		{"refused over a challenge", func(h *harness, _ *Ledger, _ *wire) { h.challenge() }, 2},
		{"refused over the write of the lock that the stop cut short", func(h *harness, a *Ledger, aw *wire) {
			lost := aw.on("replace", "t/lock", late)
			go func() { _ = a.raise(h.ctx, a.done, 3) }()
			<-lost.reached
			synctest.Wait()
		}, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				logged := &logLines{}
				h.log = slog.New(slog.NewTextHandler(logged, nil))
				a, aw := writer(h)
				h.must(a.raise(h.ctx, a.done, 2))
				time.Sleep(a.Renew / 2)
				a.mu.Lock()
				a.collected = 2
				a.mu.Unlock()
				c.plan(h, a, aw)
				sent := len(aw.sent("replace", "t/lock"))
				a.Release(h.ctx)
				lock := h.mem.LockOf("t/")
				if !lock.Released || lock.Challenger != "" || lock.Floor < 2 || lock.Collected != 2 || a.Valid() {
					t.Errorf("the lock is %v, and valid for the node that released it: %v", lock, a.Valid())
				}
				if got := len(aw.sent("replace", "t/lock")) - sent; got != c.writes {
					t.Errorf("the release was sent %d times, want %d", got, c.writes)
				}
				if got, told := logged.aboveInfo(), strings.Count(logged.buf.String(), `msg="the lock is released"`); len(got) != 0 || told != 1 {
					t.Errorf("logged %q above INFO, and %d times that the lock is released", got, told)
				}
				b, _ := h.open()
				asked := time.Now()
				h.must(b.Acquire(h.ctx, func() {}))
				if took := time.Since(asked); took != 0 {
					t.Errorf("the next node took the lock after %v", took)
				}
			})
		})
	}
}

func TestAReleaseThatIsNeverAnsweredEndsAfterFiveSeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		logged := &logLines{}
		h.log = slog.New(slog.NewTextHandler(logged, nil))
		a, aw := writer(h)
		aw.on("*", "t/lock", hold, every)
		aw.forget()
		started := time.Now()
		a.Release(context.Background())
		if took := time.Since(started); took != 5*time.Second {
			t.Errorf("it took %v, want 5s", took)
		}
		if writes, reads := aw.limits("replace", "t/lock"), aw.limits("get", "t/lock"); !slices.Equal(writes, seconds(3)) || !slices.Equal(reads, seconds(2)) {
			t.Errorf("it was sent with %v and read with %v, want 3s and 2s", writes, reads)
		}
		if got, want := logged.aboveInfo(), []string{`level=WARN msg="the lock was not released" err="context deadline exceeded"`}; !slices.Equal(got, want) {
			t.Errorf("logged %q above INFO, want %q", got, want)
		}
	})
}

func TestAReleaseLeavesALockThatIsNotThisNodes(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(h *harness)
	}{
		{"another holder's", func(h *harness) {
			h.rewriteLock(func(l *kitvapb.Lock) { l.Challenger = "b" })
			time.Sleep(610 * time.Millisecond)
			h.rewriteLock(func(l *kitvapb.Lock) { l.Holder, l.Term, l.Challenger = "b", l.Term+1, "" })
		}},
		{"deleted", func(h *harness) { h.must(h.mem.Delete(h.ctx, "t/lock")) }},
		{"no lock", func(h *harness) {
			_, tag, err := h.mem.Get(h.ctx, "t/lock")
			h.must(err)
			_, err = h.mem.Replace(h.ctx, "t/lock", []byte("{"), tag)
			h.must(err)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, aw := writer(h)
				aw.on("get", "t/lock", fail, every)
				c.change(h)
				aw.heal()
				before, _, _ := h.mem.Get(h.ctx, "t/lock")
				aw.forget()
				a.Release(h.ctx)
				after, _, _ := h.mem.Get(h.ctx, "t/lock")
				if !bytes.Equal(after, before) || len(aw.sent("*", "t/lock")) != 2 {
					t.Errorf("the lock went from %s to %s in %d calls, want a write and a read", before, after, len(aw.sent("*", "t/lock")))
				}
				h.mem.Excuse("t/lock")
			})
		})
	}
}

func TestAStopThatMeetsATakeReleasesWhatItMadeOrWouldMake(t *testing.T) {
	for _, c := range []struct {
		name  string
		meets func(h *harness, s *Ledger, sw *wire, acquire func()) (lands func())
		sends int
		want  *kitvapb.Lock
	}{
		{"a take cut short that lands after the release", func(_ *harness, _ *Ledger, sw *wire, acquire func()) func() {
			take := sw.on("create", "t/lock", hold)
			acquire()
			<-take.reached
			return take.open
		}, 1, &kitvapb.Lock{Term: 1, Seq: 1}},
		{"a take of a released lock that lands after the release", func(h *harness, _ *Ledger, sw *wire, acquire func()) func() {
			take := sw.on("replace", "t/lock", strand)
			acquire()
			<-take.reached
			return func() { h.must(take.land()) }
		}, 1, &kitvapb.Lock{Term: 2, Seq: 1, Floor: 3, Collected: 2}},
		{"a take that lands after a release that failed at first", func(h *harness, _ *Ledger, sw *wire, acquire func()) func() {
			take := sw.on("create", "t/lock", strand)
			sw.on("create", "t/lock", fail)
			acquire()
			<-take.reached
			return func() { h.must(take.land()) }
		}, 2, &kitvapb.Lock{Term: 1, Seq: 1}},
		{"a take after which the lock could not be read", func(h *harness, s *Ledger, sw *wire, acquire func()) func() {
			take := sw.on("replace", "t/lock", strand)
			sw.on("get", "t/lock", fail, second)
			acquire()
			<-take.reached
			time.Sleep(s.TTL / 12)
			synctest.Wait()
			return func() { h.must(take.land()) }
		}, 1, &kitvapb.Lock{Term: 2, Seq: 1, Floor: 3, Collected: 2}},
		{"a take after which the node fell behind the floor", func(h *harness, s *Ledger, sw *wire, acquire func()) func() {
			take := sw.on("replace", "t/lock", strand)
			sw.on("get", "t/lock", late, second, meanwhile(func() { s.from = 2 })).open()
			acquire()
			<-take.reached
			time.Sleep(s.TTL / 12)
			synctest.Wait()
			return func() { h.must(take.land()) }
		}, 1, &kitvapb.Lock{Term: 2, Seq: 1, Floor: 3, Collected: 2}},
		{"a take that landed and whose answer did not come", func(_ *harness, _ *Ledger, sw *wire, acquire func()) func() {
			take := sw.on("create", "t/lock", lose)
			acquire()
			<-take.reached
			return func() {}
		}, 2, &kitvapb.Lock{Term: 1, Seq: 1}},
		{"the answer to a challenge on a take", func(h *harness, _ *Ledger, sw *wire, acquire func()) func() {
			take := sw.on("create", "t/lock", lose)
			answer := sw.on("replace", "t/lock", strand)
			acquire()
			<-take.reached
			synctest.Wait()
			h.challenge()
			take.open()
			<-answer.reached
			return func() { h.must(answer.land()) }
		}, 1, &kitvapb.Lock{Term: 1, Seq: 2, Awaited: true}},
		{"a take found that carries a floor past where the node read from", func(_ *harness, s *Ledger, sw *wire, acquire func()) func() {
			sw.on("replace", "t/lock", lose).open()
			sw.on("get", "t/lock", late, second, meanwhile(func() { s.from = 2 })).open()
			acquire()
			time.Sleep(s.TTL/12 + time.Millisecond)
			synctest.Wait()
			return func() {}
		}, 1, &kitvapb.Lock{Term: 2, Seq: 1, Floor: 3, Collected: 2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				if c.want.Term == 2 {
					a, _ := writer(h)
					h.must(a.raise(h.ctx, a.done, 3))
					a.mu.Lock()
					a.collected = 2
					a.mu.Unlock()
					a.Release(h.ctx)
				}
				s, sw := h.open()
				ctx, cancel := context.WithCancel(h.ctx)
				taken := make(chan error, 1)
				lands := c.meets(h, s, sw, func() { go func() { taken <- s.Acquire(ctx, func() {}) }() })
				cancel()
				if err := <-taken; !errors.Is(err, context.Canceled) {
					t.Fatalf("Acquire returned %v", err)
				}
				sw.forget()
				s.Release(h.ctx)
				if got := len(sw.sent("replace", "t/lock")) + len(sw.sent("create", "t/lock")); got != c.sends {
					t.Errorf("the release wrote the lock %d times, want %d", got, c.sends)
				}
				lands()
				synctest.Wait()
				c.want.Holder, c.want.TtlMs, c.want.Released = s.Sign().Holder, 600, true
				if lock := h.mem.LockOf("t/"); !proto.Equal(lock, c.want) {
					t.Errorf("the lock is %v, want %v", lock, c.want)
				}
			})
		})
	}
}

func TestAStopAfterATakeThatAReadSettledAsLostWritesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		s, sw := h.open()
		take := sw.on("create", "t/lock", strand)
		ctx, cancel := context.WithCancel(h.ctx)
		taken := make(chan error, 1)
		go func() { taken <- s.Acquire(ctx, func() {}) }()
		<-take.reached
		b, _ := writer(h)
		time.Sleep(s.TTL)
		cancel()
		if err := <-taken; !errors.Is(err, context.Canceled) {
			t.Errorf("Acquire returned %v", err)
		}
		sw.forget()
		s.Release(h.ctx)
		if got := sw.sent("*", "*"); len(got) != 0 || h.mem.LockOf("t/").Holder != b.Sign().Holder {
			t.Errorf("it sent %v, and the lock is %v", got, h.mem.LockOf("t/"))
		}
	})
}

func TestAStopThatMeetsAChallengeLeavesTheLockToItsHolder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		s, sw := h.open()
		challenge := sw.on("replace", "t/lock", hold)
		ctx, cancel := context.WithCancel(h.ctx)
		taken := make(chan error, 1)
		go func() { taken <- s.Acquire(ctx, func() {}) }()
		<-challenge.reached
		cancel()
		if err := <-taken; !errors.Is(err, context.Canceled) {
			t.Errorf("Acquire returned %v", err)
		}
		sw.forget()
		s.Release(h.ctx)
		if got := sw.sent("*", "*"); len(got) != 0 || h.mem.LockOf("t/").Released || h.mem.LockOf("t/").Holder != a.Sign().Holder {
			t.Errorf("it sent %v, and the lock is %v", got, h.mem.LockOf("t/"))
		}
	})
}
