package ledger

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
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
		paused := w2w.on("append", key("t/", "log", 3), hold)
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
		t.Logf("W3 took the lock from W2 and collected: log %v", h.mem.Indexes("t/"))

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
		paused := w2w.on("append", key("t/", "log", 3), hold)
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
		t.Logf("W3 took the lock from W2 and collected: log %v", h.mem.Indexes("t/"))

		w2w.on("replace", "t/lock", fail)
		paused.open()
		err := <-begun
		t.Logf("W2's Begin once its term start landed at 3 and its first write of the lock was not answered: %v", err)
		if err == nil {
			t.Errorf("W2 serves after a write of the lock whose answer is not known; its next write: %v", w2.Append(h.ctx, txn(3)))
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
		pass := sw.on("read", key("t/", "log", 3), hold)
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
		pass := sw.on("read", key("t/", "log", 3), hold)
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
	standbyRestoresPastARefillBeforeARead(t, fail)
}

func TestAStandbyRestoresPastARefillBeforeAReadWithAnEmptyTag(t *testing.T) {
	standbyRestoresPastARefillBeforeARead(t, blank)
}

func standbyRestoresPastARefillBeforeARead(t *testing.T, m mode) {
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
		h.checkpoint(b, 4, 3)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, 5, 4)
		h.must(held.land())
		b.Release(h.ctx)
		sw.on("get", "t/lock", m)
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
		pass := sw.on("read", key("t/", "log", 4), hold)
		taken := h.acquire(s, state)
		<-pass.reached

		h.must(a.Append(h.ctx, txn(4)))
		h.must(a.Append(h.ctx, txn(5)))
		h.checkpoint(a, 5, 5)
		h.must(a.Append(h.ctx, txn(6)))
		h.checkpoint(a, 6, 6)
		floor := h.mem.LockOf("t/").Floor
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

func TestATakeFoundAfterAPassBelowItsFloorIsSettledOnlyOnceItRestored(t *testing.T) {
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
		floor := h.mem.LockOf("t/").Floor
		b.Release(h.ctx)
		h.must(held.land())
		sw.on("replace", "t/lock", lose).open()
		sw.on("get", "t/lock", fail, second)
		take.open()
		h.must(<-taken)
		if len(sw.sent("replace", "t/lock")) != 2 {
			t.Fatalf("S sent %d takes, want 2", len(sw.sent("replace", "t/lock")))
		}
		h.must(s.Begin(h.ctx, state))
		if got := h.mem.LockOf("t/").Floor; got != floor {
			t.Errorf("the lock S wrote carries floor %d, want %d", got, floor)
		}
		if !state.has(3) {
			t.Errorf("S serves without the acknowledged revision 3: %s", state)
		}
	})
}

func TestATakeFoundChallengedBelowItsFloorRestoresThoughItsAnswerIsCut(t *testing.T) {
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
		b.Release(h.ctx)
		h.must(held.land())
		sw.on("replace", "t/lock", lose).open()
		sw.on("get", "t/lock", fail, second)
		sw.on("get", "t/lock", late, meanwhile(h.challenge)).open()
		answer := sw.on("replace", "t/lock", late)
		take.open()
		h.must(<-taken)
		select {
		case <-answer.reached:
		default:
			t.Fatal("S answered no challenge on its take")
		}
		h.must(s.Begin(h.ctx, state))
		if !state.has(3) {
			t.Errorf("S serves without the acknowledged revision 3: %s", state)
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
		floor := h.mem.LockOf("t/").Floor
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
		floor := h.mem.LockOf("t/").Floor
		b.Release(h.ctx)
		take.open()
		h.must(<-taken)
		atTake := s.Loaded()
		err := s.Begin(h.ctx, state)
		t.Logf("floor %d; S took the lock at %d; Begin: %v; its term start at %d: %s; log %v", floor, atTake, err, s.Loaded(), state, h.mem.Indexes("t/"))
		if err != nil {
			t.Errorf("S cannot begin after a take right after a refused one, its load stopped at a gap below the floor: %v", err)
		}
		if !state.has(3) {
			t.Errorf("S serves without revision 3: its load stopped at a gap below the floor and Begin did not restore")
		}
		if s.Loaded() <= floor {
			t.Errorf("S created its term start at %d, at or below the floor %d", s.Loaded(), floor)
		}
	})
}

func TestATakeRightAfterARefusedOneOnABranchRestoresInBegin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2, 2)
		h.must(a.Append(h.ctx, txn(3)))
		root, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)

		x1, _ := h.openAt("x/")
		h.must(x1.Load(h.ctx, &recorded{}))
		h.must(x1.Acquire(h.ctx, func() {}))
		h.must(x1.Begin(h.ctx, &recorded{}))
		h.must(x1.Append(h.ctx, txn(10)))
		x1.Release(h.ctx)

		s, sw := h.openAt("x/")
		state := &recorded{}
		cut := sw.on("read", key("t/", "log", 3), hold)
		sctx, cancel := context.WithCancel(h.ctx)
		first := make(chan error, 1)
		go func() { first <- s.Load(sctx, state) }()
		<-cut.reached
		cancel()
		t.Logf("S's first Load, cut short: %v; S at %d", <-first, s.Loaded())
		take := sw.on("replace", "x/lock", hold)
		taken := h.acquire(s, state)
		<-take.reached

		x2, _ := h.openAt("x/")
		h.must(x2.Load(h.ctx, &recorded{}))
		h.must(x2.Acquire(h.ctx, func() {}))
		h.must(x2.Begin(h.ctx, &recorded{}))
		h.must(x2.Append(h.ctx, txn(11)))
		h.checkpoint(x2, x2.Loaded(), 11)
		h.must(x2.Append(h.ctx, txn(12)))
		h.checkpoint(x2, x2.Loaded(), 12)
		h.checkpoint(a, 3, 3)
		h.must(a.Append(h.ctx, txn(4)))
		h.checkpoint(a, 4, 4)
		h.must(a.Append(h.ctx, txn(5)))
		h.checkpoint(a, 5, 5)
		x2.Release(h.ctx)
		t.Logf("root %v; the branch's lock %v; the source's log %v", root, h.mem.LockOf("x/"), h.mem.Indexes("t/"))

		take.open()
		h.must(<-taken)
		atTake := s.Loaded()
		err = s.Begin(h.ctx, state)
		t.Logf("S took the lock at %d; Begin: %v; its term start at %d: %s", atTake, err, s.Loaded(), state)
		if err != nil || !state.has(12) {
			t.Errorf("S cannot begin on the branch after a take right after a refused one, its load below through: %v, %s", err, state)
		}
	})
}

func TestALoadStopsAtAHoleBelowTheFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w1, _ := h.open()
		h.must(w1.Acquire(h.ctx, func() {}))
		h.must(w1.Begin(h.ctx, &recorded{}))
		h.must(w1.Append(h.ctx, txn(2)))
		s, _ := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		w1.Release(h.ctx)

		w2, _ := h.open()
		h.must(w2.Acquire(h.ctx, func() {}))
		h.must(w2.Begin(h.ctx, &recorded{}))
		h.must(w2.Append(h.ctx, txn(3)))
		h.checkpoint(w2, 4, 3)
		h.must(w2.Append(h.ctx, txn(4)))
		h.checkpoint(w2, 5, 4)
		h.must(s.Load(h.ctx, state))
		t.Logf("the log %v, the floor %d; S at %d: %s", h.mem.Indexes("t/"), h.mem.LockOf("t/").Floor, s.Loaded(), state)
		if s.Loaded() != 3 || state.has(4) {
			t.Errorf("S read past the hole at 4: at %d, %s", s.Loaded(), state)
		}
	})
}

func TestALoadStopsAtASegmentAppendedAfterItsRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		for rev := int64(2); rev <= 4; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
		}

		b, bw := h.open()
		state := &recorded{}
		later := bw.on("read", key("t/", "log", 6), hold)
		loaded := make(chan error, 1)
		go func() { loaded <- b.Load(h.ctx, state) }()
		<-later.reached
		synctest.Wait()
		h.must(a.Append(h.ctx, txn(5)))
		h.must(a.Append(h.ctx, txn(6)))
		later.open()
		h.must(<-loaded)
		h.must(b.Load(h.ctx, state))
		if want := []int64{2, 3, 4, 5, 6}; !slices.Equal(state.replayed, want) {
			t.Errorf("B replayed %v, want %v", state.replayed, want)
		}
	})
}

func TestABeginReplacedWhileItsLoadMeetsAGapDoesNotServe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w1, _ := h.open()
		h.must(w1.Acquire(h.ctx, func() {}))
		h.must(w1.Begin(h.ctx, &recorded{}))
		h.must(w1.Append(h.ctx, txn(2)))
		h.must(w1.Append(h.ctx, txn(3)))
		w2, w2w := h.open()
		state := &recorded{}
		h.must(w2.Load(h.ctx, state))
		h.must(w1.Append(h.ctx, txn(4)))
		h.must(w1.Append(h.ctx, txn(5)))
		w1.Release(h.ctx)
		h.must(w2.Acquire(h.ctx, func() {}))
		paused := w2w.on("read", key("t/", "log", 4), hold)
		begun := make(chan error, 1)
		go func() { begun <- w2.Begin(h.ctx, state) }()
		<-paused.reached

		w3, _ := h.open()
		h.must(w3.Acquire(h.ctx, func() {}))
		h.must(w3.Begin(h.ctx, &recorded{}))
		h.must(w3.Append(h.ctx, txn(6)))
		h.checkpoint(w3, 7, 6)
		h.must(w3.Append(h.ctx, txn(7)))
		h.checkpoint(w3, 8, 7)
		t.Logf("W3 took the lock from W2, began at 6 and collected: log %v", h.mem.Indexes("t/"))

		paused.open()
		err := <-begun
		t.Logf("W2's Begin once its read of 4 answered absent: %v; its term start at %d", err, w2.Loaded())
		if err == nil {
			t.Errorf("W2 serves after its term start landed at %d, which W3 collected; its next write: %v", w2.Loaded(), w2.Append(h.ctx, txn(6)))
		}
	})
}

func TestAPollAtTheEndOfTheLogReadsOneIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, _ := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		s, sw := h.open()
		state := &recorded{}
		var reads atomic.Int64
		sw.on("read", "t/log/*", hold, every, meanwhile(func() { reads.Add(1) })).open()
		for k := range 4 {
			for range k {
				h.must(w.Append(h.ctx, txn(int64(w.Loaded())+1)))
			}
			h.must(s.Load(h.ctx, state))
			reads.Store(0)
			h.must(s.Load(h.ctx, state))
			t.Logf("a poll after %d new segments were loaded: %d reads of the log; S at %d", k, reads.Load(), s.Loaded())
			if n := reads.Load(); n != 1 || s.Loaded() != w.Loaded() {
				t.Errorf("a poll at the log's end, at %d of %d, read %d indexes, want 1", s.Loaded(), w.Loaded(), n)
			}
		}
	})
}

func TestAnAppendWhoseAnswerWasLostAfterItLandedIsTheWritersOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		ww.on("append", key("t/", "log", 2), lose).open()
		err := w.Append(h.ctx, txn(2))
		fenced := false
		select {
		case <-w.Lost():
			fenced = true
		default:
		}
		t.Logf("W's append at 2, its answer lost after it landed: %v; fenced %v; W at %d; the log %v", err, fenced, w.Loaded(), h.mem.Indexes("t/"))
		if err != nil || fenced || w.Loaded() != 2 {
			t.Errorf("W took its own segment at 2 for another writer's: Append %v, fenced %v, at %d", err, fenced, w.Loaded())
		}
	})
}

func TestAnAppendRefusedWhoseReadFailsIsNotTakenAsWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		a.Abandon()
		b, _ := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		h.must(b.Begin(h.ctx, &recorded{}))

		aw.on("read", key("t/", "log", 2), fail)
		if err := a.Append(h.ctx, txn(2)); !errors.Is(err, ErrFenced) {
			t.Errorf("A's append at the index of B's term start returned %v, want ErrFenced", err)
		}
	})
}

func TestAWriterReplacedBeforeItBeganDoesNotFenceItsReplacer(t *testing.T) {
	for _, c := range []struct {
		name         string
		checkpointed bool
	}{
		{"its replacer's term in the log", false},
		{"its replacer's term only in a checkpoint", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := h.open()
				h.must(a.Acquire(h.ctx, func() {}))
				b, _ := h.open()
				h.must(b.Acquire(h.ctx, func() {}))
				h.must(b.Begin(h.ctx, &recorded{}))
				h.must(b.Append(h.ctx, txn(2)))
				if c.checkpointed {
					h.checkpoint(b, b.Loaded(), 2)
				}
				before := h.mem.Indexes("t/")

				err := a.Begin(h.ctx, &recorded{})
				after := h.mem.Indexes("t/")
				t.Logf("A's Begin after B began and appended: %v; the log %v, before %v", err, after, before)
				if !errors.Is(err, ErrFenced) {
					t.Errorf("A's Begin returned %v, want ErrFenced", err)
				}
				if !slices.Equal(after, before) {
					t.Errorf("A's Begin wrote to the log: %v, before %v", after, before)
				}
				if err := b.Append(h.ctx, txn(3)); err != nil {
					t.Errorf("B's next append: %v", err)
				}
				select {
				case <-b.Lost():
					t.Errorf("B was fenced by a writer that was replaced before it began")
				default:
				}
			})
		})
	}
}

func TestAWindowOfTheLogIsReadAtOnceAndTheOneAfterALargeEntryHoldsNoMoreThanWindowBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		const large = 6 << 20
		for rev := int64(2); a.Loaded() < 60; rev++ {
			records := txn(rev)
			if a.Loaded()+1 == 10 {
				records[0].GetTxn().Events = []*mvccpb.Event{{Kv: &mvccpb.KeyValue{Key: []byte("k"), Value: make([]byte, large)}}}
			}
			h.must(a.Append(h.ctx, records))
		}
		b, bw := h.open()
		bw.on("read", "t/log/*", hold, every, meanwhile(func() { time.Sleep(time.Second) })).open()
		state := &recorded{}
		h.must(b.Load(h.ctx, state))
		if !state.has(60) {
			t.Errorf("the load ended with %s", state)
		}
		var windows []int
		var last time.Time
		for _, s := range bw.sent("read", "t/log/*") {
			if s.at != last {
				windows = append(windows, 0)
				last = s.at
			}
			windows[len(windows)-1]++
		}
		if want := []int{1, 2, 4, 8, windowBytes / large, 2 * (windowBytes / large)}; !slices.Equal(windows[:len(want)], want) {
			t.Errorf("the log was read in windows of %v, want %v first", windows, want)
		}
	})
}
