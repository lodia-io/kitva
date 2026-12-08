package ledger

import (
	"testing"
	"testing/synctest"
)

func TestASuccessorPausedInBeginDoesNotServe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w1, w1w := h.open()
		h.must(w1.Acquire(h.ctx, func() {}))
		h.must(w1.Begin(h.ctx, &recorded{}))
		h.must(w1.Append(h.ctx, txn(2)))
		w1w.on("replace", "t/lock", hold, every)

		w2, w2w := h.open()
		paused := w2w.on("create", key("t/", "log", 3), hold)
		begun := make(chan error, 1)
		go func() {
			if err := w2.Acquire(h.ctx, func() {}); err != nil {
				begun <- err
				return
			}
			begun <- w2.Begin(h.ctx, &recorded{})
		}()
		<-paused.reached
		h.must(w1.Append(h.ctx, txn(3)))
		h.must(w1.Append(h.ctx, txn(4)))

		w3, _ := h.open()
		h.must(w3.Acquire(h.ctx, func() {}))
		h.must(w3.Begin(h.ctx, &recorded{}))
		h.checkpoint(w3, w3.Loaded(), 4)
		h.must(w3.Append(h.ctx, txn(5)))
		h.checkpoint(w3, w3.Loaded(), 5)
		t.Logf("W3 took the lock from W2 and collected: log %v", h.list("t/log/"))

		paused.open()
		err := <-begun
		t.Logf("W2's Begin once its term start landed at 3: %v", err)
		if err == nil {
			t.Errorf("W2 serves after its term start landed on an index W3 collected; its next write: %v", w2.Append(h.ctx, txn(3)))
		}
	})
}

func TestASuccessorWhoseConfirmationIsNotKnownDoesNotServe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w1, w1w := h.open()
		h.must(w1.Acquire(h.ctx, func() {}))
		h.must(w1.Begin(h.ctx, &recorded{}))
		h.must(w1.Append(h.ctx, txn(2)))
		w1w.on("replace", "t/lock", hold, every)

		w2, w2w := h.open()
		paused := w2w.on("create", key("t/", "log", 3), hold)
		begun := make(chan error, 1)
		go func() {
			if err := w2.Acquire(h.ctx, func() {}); err != nil {
				begun <- err
				return
			}
			begun <- w2.Begin(h.ctx, &recorded{})
		}()
		<-paused.reached
		h.must(w1.Append(h.ctx, txn(3)))
		h.must(w1.Append(h.ctx, txn(4)))

		w3, _ := h.open()
		h.must(w3.Acquire(h.ctx, func() {}))
		h.must(w3.Begin(h.ctx, &recorded{}))
		h.checkpoint(w3, w3.Loaded(), 4)
		h.must(w3.Append(h.ctx, txn(5)))
		h.checkpoint(w3, w3.Loaded(), 5)
		t.Logf("W3 took the lock from W2 and collected: log %v", h.list("t/log/"))

		w2w.on("replace", "t/lock", fail)
		paused.open()
		err := <-begun
		t.Logf("W2's Begin once its term start landed at 3 and its first renewal was not answered: %v", err)
		if err == nil {
			t.Errorf("W2 serves after a renewal whose answer is not known; its next write: %v", w2.Append(h.ctx, txn(3)))
		}
	})
}

func TestAStandbyRestoresPastARefillInItsLastPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := h.sourceUpToA()
		b, bw := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		s, sw := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		pass := sw.on("list", "t/log/", hold)
		taken := h.acquire(s, state)
		<-pass.reached

		held := h.beginBWithAHeldTermStart(a, b, bw)
		h.checkpoint(b, 4, 3)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, 5, 4)
		h.must(held.land())
		b.Release(h.ctx)
		pass.open()
		h.must(<-taken)
		h.must(s.Begin(h.ctx, state))
		t.Logf("S begins at %d: %s", s.Loaded(), state)
		if !state.has(3) {
			t.Errorf("S serves without revision 3, which A acknowledged and B served")
		}
	})
}

func TestAStandbyRestoresPastARefillInItsFirstLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := h.sourceUpToA()
		b, bw := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		held := h.beginBWithAHeldTermStart(a, b, bw)

		s, sw := h.open()
		state := &recorded{}
		pass := sw.on("list", "t/log/", hold)
		first := make(chan error, 1)
		go func() { first <- s.Load(h.ctx, state) }()
		<-pass.reached
		h.checkpoint(b, 4, 3)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, 5, 4)
		h.must(held.land())
		pass.open()
		h.must(<-first)
		t.Logf("S after its first Load: %s, at %d", state, s.Loaded())
		b.Release(h.ctx)
		h.must(<-h.acquire(s, state))
		h.must(s.Begin(h.ctx, state))
		t.Logf("S begins at %d: %s", s.Loaded(), state)
		if !state.has(3) {
			t.Errorf("S serves without revision 3: what its first Load read was never checked")
		}
	})
}

func TestAStandbyRestoresPastARefillBeforeAFailedRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := h.sourceUpToA()
		b, bw := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		s, sw := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		pass := sw.on("list", "t/log/", hold)
		taken := h.acquire(s, state)
		<-pass.reached

		held := h.beginBWithAHeldTermStart(a, b, bw)
		h.checkpoint(b, 4, 3)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, 5, 4)
		h.must(held.land())
		b.Release(h.ctx)
		sw.on("get", "t/lock", fail)
		pass.open()
		h.must(<-taken)
		h.must(s.Begin(h.ctx, state))
		t.Logf("S begins at %d: %s", s.Loaded(), state)
		if !state.has(3) {
			t.Errorf("S serves without revision 3: the pass that read the refill came before a read of the lock that failed")
		}
	})
}

func TestAStandbyWhoseNextIndexWasCollectedRestores(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.must(a.Append(h.ctx, txn(3)))
		s, sw := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		pass := sw.on("list", "t/log/", hold)
		taken := h.acquire(s, state)
		<-pass.reached

		h.must(a.Append(h.ctx, txn(4)))
		h.must(a.Append(h.ctx, txn(5)))
		h.checkpoint(a, 5, 5)
		h.must(a.Append(h.ctx, txn(6)))
		h.checkpoint(a, 6, 6)
		floor := h.mem.lockOf("t/").Floor
		a.Release(h.ctx)
		pass.open()
		h.must(<-taken)
		atTake := s.Loaded()
		err := s.Begin(h.ctx, state)
		t.Logf("floor %d; S took the lock at %d; Begin: %v, its term start at %d: %s", floor, atTake, err, s.Loaded(), state)
		if err != nil {
			t.Fatalf("S cannot begin: %v", err)
		}
		if !state.has(6) {
			t.Errorf("S serves without revision 6")
		}
		if s.Loaded() <= floor {
			t.Errorf("S created its term start at %d, at or below the floor %d", s.Loaded(), floor)
		}
		if atTake < floor {
			t.Errorf("S took the lock at %d, below the floor %d, without restoring first", atTake, floor)
		}
	})
}

func TestATakeRightAfterARefusedOneRestoresInBegin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := h.sourceUpToA()
		b, bw := h.open()
		s, sw := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		take := sw.on("replace", "t/lock", hold)
		taken := h.acquire(s, state)
		<-take.reached

		h.must(b.Acquire(h.ctx, func() {}))
		held := h.beginBWithAHeldTermStart(a, b, bw)
		h.checkpoint(b, 4, 3)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, 5, 4)
		floor := h.mem.lockOf("t/").Floor
		b.Release(h.ctx)
		take.open()
		h.must(<-taken)
		atTake := s.Loaded()
		h.must(held.land())
		h.must(s.Begin(h.ctx, state))
		t.Logf("floor %d; S took the lock at %d and its term starts at %d: %s", floor, atTake, s.Loaded(), state)
		if !state.has(3) {
			t.Errorf("S serves without revision 3: it took the lock below the floor and Begin read B's late term start")
		}
	})
}

func TestATakeRightAfterARefusedOneWithNoRefillBegins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := h.sourceUpToA()
		b, bw := h.open()
		s, sw := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		take := sw.on("replace", "t/lock", hold)
		taken := h.acquire(s, state)
		<-take.reached

		h.must(b.Acquire(h.ctx, func() {}))
		h.beginBWithAHeldTermStart(a, b, bw)
		h.checkpoint(b, 4, 3)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, 5, 4)
		floor := h.mem.lockOf("t/").Floor
		b.Release(h.ctx)
		take.open()
		h.must(<-taken)
		atTake := s.Loaded()
		err := s.Begin(h.ctx, state)
		t.Logf("floor %d; S took the lock at %d; Begin: %v; its term start at %d: %s; log %v", floor, atTake, err, s.Loaded(), state, h.list("t/log/"))
		if err != nil {
			t.Errorf("S cannot begin after a take right after a refused one, its load stopped at a gap below the floor: %v", err)
		}
	})
}
