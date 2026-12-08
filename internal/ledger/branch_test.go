package ledger

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestABranchStandbyRestoresPastARefillInItsSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := h.sourceUpToA()
		b, bw := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		held := h.beginBWithAHeldTermStart(a, b, bw)
		root, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)

		w1 := &recorded{}
		x1, _ := h.openAt("x/")
		h.must(x1.Load(h.ctx, w1))
		h.must(x1.Acquire(h.ctx, func() {}))
		h.must(x1.Begin(h.ctx, w1))
		h.must(x1.Append(h.ctx, txn(4)))

		w2 := &recorded{}
		x2, x2w := h.openAt("x/")
		pass := x2w.on("list", "t/log/", hold)
		first := make(chan error, 1)
		go func() { first <- x2.Load(h.ctx, w2) }()
		<-pass.reached

		h.checkpoint(x1, x1.Loaded(), 4)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, b.Loaded(), 4)
		h.must(b.Append(h.ctx, txn(5)))
		h.checkpoint(b, b.Loaded(), 5)
		h.must(held.land())
		t.Logf("root %v; the source's log %v; the branch's lock %v", root, h.list("t/log/"), h.mem.lockOf("x/"))
		pass.open()
		h.must(<-first)
		x1.Release(h.ctx)
		h.must(<-h.acquire(x2, w2))
		h.must(x2.Begin(h.ctx, w2))
		t.Logf("X1: %s; X2 begins at %d: %s", w1, x2.Loaded(), w2)
		if w1.has(3) && !w2.has(3) {
			t.Errorf("X2 serves the branch without revision 3, which X1 served")
		}
	})
}

func forkRacingACollection(t *testing.T, rightAfterThePins bool) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2, 2)
		for rev := int64(3); rev <= 5; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
		}
		fw := &wire{Bucket: h.mem}
		pin := fw.on("create", "t/pins/*", hold)
		forked := make(chan error, 1)
		go func() {
			_, err := Fork(h.ctx, fw, "t/", "x/")
			forked <- err
		}()
		<-pin.reached
		var err error
		if rightAfterThePins {
			listings := 0
			h.mem.onLanded(func(op, key string) {
				if op == "list" && key == "t/pins/" {
					if listings++; listings == 2 {
						pin.open()
						err = <-forked
					}
				}
			})
		}
		h.checkpoint(a, 3, 3)
		h.checkpoint(a, 4, 4)
		h.mem.onLanded(nil)
		if !rightAfterThePins {
			pin.open()
			err = <-forked
		}
		t.Logf("Fork through 5 at checkpoint 2: %v; the source's floor %d; the source %v", err, h.mem.lockOf("t/").Floor, h.list("t/"))
		if err == nil {
			x, _ := h.openAt("x/")
			state := &recorded{}
			t.Errorf("Fork made a branch whose source collected its checkpoint: its Load %v, %s", x.Load(h.ctx, state), state)
		}
	})
}

func TestAForkRacingACollectionFails(t *testing.T) { forkRacingACollection(t, false) }

func TestAForkRightAfterThePinsAreListedFails(t *testing.T) { forkRacingACollection(t, true) }

func TestAForkOfASourceWithoutALockFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2, 2)
		a.Release(h.ctx)
		_, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)
		h.must(h.mem.Delete(h.ctx, "t/lock"))
		root, err := Fork(h.ctx, h.mem, "t/", "y/")
		t.Logf("Fork of the source once its lock was deleted: %v, %v", root, err)
		if err == nil {
			t.Errorf("Fork took a source without a lock")
		}
	})
}

func TestABranchOfASourceWithATakeoverBegins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		for rev := int64(2); rev <= 3; rev++ {
			w, _ := h.open()
			h.must(w.Acquire(h.ctx, func() {}))
			h.must(w.Begin(h.ctx, &recorded{}))
			h.must(w.Append(h.ctx, txn(rev)))
			w.Release(h.ctx)
		}
		_, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)
		x, _ := h.openAt("x/")
		state := &recorded{}
		h.must(x.Load(h.ctx, state))
		h.must(x.Acquire(h.ctx, func() {}))
		if err := x.Begin(h.ctx, state); err != nil {
			t.Errorf("the branch's first writer, at term %d, cannot begin: %v", x.Term(), err)
		}
	})
}

func TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints(t *testing.T) {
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
		x, _ := h.openAt("x/")
		h.must(x.Load(h.ctx, &recorded{}))
		h.must(x.Acquire(h.ctx, func() {}))
		h.must(x.Begin(h.ctx, &recorded{}))
		h.must(x.Append(h.ctx, txn(10)))
		h.checkpoint(x, x.Loaded(), 10)
		h.checkpoint(a, a.Loaded(), 3)
		h.must(a.Append(h.ctx, txn(4)))
		h.checkpoint(a, a.Loaded(), 4)
		pins, checkpoints := h.list("t/pins/"), h.list("t/checkpoint/")
		t.Logf("root %v; after the branch's checkpoint and two of the source's: pins %v, checkpoints %v", root, pins, checkpoints)
		if len(pins) > 0 || len(checkpoints) > 0 && checkpoints[0] == key("t/", "checkpoint", 2) {
			t.Errorf("the branch checkpointed and its pin still keeps the source's checkpoint 2")
		}
	})
}

func TestABranchKeepsItsPinUntilItHasACheckpoint(t *testing.T) {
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
		x, _ := h.openAt("x/")
		h.must(x.Load(h.ctx, &recorded{}))
		h.must(x.Acquire(h.ctx, func() {}))
		h.must(x.Begin(h.ctx, &recorded{}))
		h.must(x.Append(h.ctx, txn(10)))
		h.must(x.Collect(h.ctx))
		x.Release(h.ctx)
		h.checkpoint(a, a.Loaded(), 3)
		h.must(a.Append(h.ctx, txn(4)))
		h.checkpoint(a, a.Loaded(), 4)
		t.Logf("root %v; the branch collected with no checkpoint of its own, then the source twice: pins %v, the source %v, the branch's lock %v", root, h.list("t/pins/"), h.list("t/"), h.mem.lockOf("x/"))

		y, _ := h.openAt("x/")
		state := &recorded{}
		ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
		defer cancel()
		err = y.Load(ctx, state)
		if err == nil {
			err = y.Acquire(ctx, func() { _ = y.Load(ctx, state) })
		}
		if err == nil {
			err = y.Begin(ctx, state)
		}
		t.Logf("the branch's next node: %v, %s", err, state)
		if err != nil || !state.has(10) {
			t.Errorf("the branch's next node cannot serve its write: %v, %s", err, state)
		}
	})
}
