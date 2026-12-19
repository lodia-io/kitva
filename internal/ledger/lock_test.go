package ledger

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/kitvapb"
)

func TestAWriteOfTheLockLostWhileTheFloorRisesKeepsTheFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		for rev := int64(2); rev <= 5; rev++ {
			h.must(w.Append(h.ctx, txn(rev)))
			if rev == 3 {
				h.checkpoint(w, 3)
			}
		}
		lost := ww.on("replace", "t/lock", lose)
		h.challenge()
		<-lost.reached

		collected := make(chan error, 1)
		at := w.Cut()
		go func() {
			if err := w.Checkpoint(h.ctx, at, &kitvapb.CheckpointHeader{Revision: 5}, nil, nil); err != nil {
				collected <- err
				return
			}
			collected <- w.Collect(h.ctx)
		}()
		synctest.Wait()
		lost.open()
		err := <-collected
		w.mu.Lock()
		mine := w.lock.Floor
		w.mu.Unlock()
		inBucket := h.mem.LockOf("t/").Floor
		t.Logf("the collection: %v; the floor the writer counts on %d, the bucket's %d; log %v", err, mine, inBucket, h.mem.Indexes("t/"))
		select {
		case <-w.Lost():
			t.Errorf("the writer fenced itself")
		default:
		}
		if err != nil {
			t.Errorf("the collection failed: %v", err)
		}
		if mine > inBucket {
			t.Errorf("the writer counts on floor %d, the bucket's lock carries %d", mine, inBucket)
		}
	})
}

func TestEveryWriteOfTheLockCarriesTheFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := h.sourceUpToA()
		b, bw := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		s, sw := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		pass := sw.on("read", key("t/", "log", 3), hold)
		taken := h.acquire(s, state)
		<-pass.reached

		held := h.beginBWithAHeldTermStart(a, b, bw)
		h.checkpoint(b, 3)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, 4)
		b.Release(h.ctx)
		c, _ := h.open()
		h.must(c.Acquire(h.ctx, func() {}))
		h.must(c.Begin(h.ctx, &recorded{}))
		c.Abandon()
		h.must(held.land())
		t.Logf("after B stopped in order and C was killed: the lock %v; log %v", h.mem.LockOf("t/"), h.mem.Indexes("t/"))

		pass.open()
		h.must(<-taken)
		h.must(s.Begin(h.ctx, state))
		t.Logf("S begins at %d: %s", s.Loaded(), state)
		if !state.has(3) {
			t.Errorf("S serves without revision 3: a write of the lock lost the floor")
		}
	})
}

func TestBeginReturnsOnceItsWriteOfTheLockLandedWhoseValidityCountsFromItsFirstSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		first := ww.on("replace", "t/lock", hold)
		ww.on("get", "t/lock", fail, every)
		begun := make(chan error, 1)
		go func() { begun <- w.Begin(h.ctx, &recorded{}) }()
		<-first.reached
		sent := time.Now()
		time.Sleep(w.TTL/4 - time.Millisecond)
		synctest.Wait()
		select {
		case err := <-begun:
			t.Fatalf("Begin returned before its write of the lock was answered: %v", err)
		default:
		}
		h.must(<-begun)
		if took := time.Since(sent); took != w.TTL/4 {
			t.Errorf("Begin returned %v after its first write of the lock, want %v, when the second was answered", took, w.TTL/4)
		}
		if got := validUntil(w).Sub(sent); got != w.TTL-w.TTL/6 {
			t.Errorf("the lock is valid until %v after Begin's first write of it was sent, want %v", got, w.TTL-w.TTL/6)
		}
	})
}

func TestBeginEndsWithItsContextWhileNoWriteOfTheLockIsAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		failed := ww.on("replace", "t/lock", fail, every)
		ctx, cancel := context.WithCancel(h.ctx)
		begun := make(chan error, 1)
		go func() { begun <- w.Begin(ctx, &recorded{}) }()
		<-failed.reached
		cancel()
		select {
		case err := <-begun:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Begin returned %v", err)
			}
		case <-time.After(time.Minute):
			h.cancel()
			t.Fatal("Begin goes on a minute after its context ended")
		}
	})
}

func TestAnEmptyTagFromATakeIsNotKnown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.sourceUpToA()
		s, sw := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		blanked := sw.on("replace", "t/lock", blank)
		h.must(<-h.acquire(s, state))
		h.must(s.Begin(h.ctx, state))
		time.Sleep(3 * s.Renew)
		t.Logf("S took the lock after a take answered with an empty tag: %v; the lock %v", s.Valid(), h.mem.LockOf("t/"))
		select {
		case <-blanked.reached:
		default:
			t.Fatalf("no take was answered with an empty tag")
		}
		select {
		case <-s.Lost():
			t.Errorf("S fenced itself")
		default:
		}
	})
}

func TestAnEmptyTagFromAWriteOfTheLockOrTheReadThatSettlesItIsNotKnown(t *testing.T) {
	for _, c := range []struct {
		name string
		plan func(ww *wire) *plan
	}{
		{"the write", func(ww *wire) *plan { return ww.on("replace", "t/lock", blank) }},
		{"the read", func(ww *wire) *plan {
			ww.on("replace", "t/lock", lose).open()
			return ww.on("get", "t/lock", blank)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				w, ww := writer(h)
				blanked := c.plan(ww)
				raised := make(chan error, 1)
				go func() {
					if err := w.raise(h.ctx, w.done, 3); err != nil {
						raised <- err
						return
					}
					raised <- w.raise(h.ctx, w.done, 4)
				}()
				<-blanked.reached
				select {
				case err := <-raised:
					h.must(err)
				case <-time.After(time.Second):
					t.Errorf("the lock is %v a second after an answer with an empty tag, want floor 4", h.mem.LockOf("t/"))
				}
				if isLost(w) || !w.Valid() {
					t.Errorf("the writer is fenced: %v, its lock valid: %v", isLost(w), w.Valid())
				}
			})
		})
	}
}

func TestAnEmptyTagFromAStandbysReadOfTheLockTakesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, _ := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		s, sw := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		created := sw.on("create", "t/lock", fail)
		blanked := sw.on("get", "t/lock", blank)
		taken := h.acquire(s, state)
		<-blanked.reached
		time.Sleep(s.TTL / 4)
		w.Release(h.ctx)
		h.must(<-taken)
		select {
		case <-created.reached:
			t.Errorf("S created the lock W held after its read of the lock answered with an empty tag")
		default:
		}
	})
}

func TestAWaitIsAsLongAsTheLockSays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		s, _ := h.openWith(Config{Prefix: "t/", TTL: 60 * time.Millisecond, Renew: 10 * time.Millisecond})
		aw.on("replace", "t/lock", fail, every)
		h.must(<-h.acquire(s, &recorded{}))
		if a.Valid() {
			t.Errorf("the standby holds the lock while the writer counts its own as valid")
		}
	})
}
