package ledger

import (
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/kitvapb"
)

func TestARenewalLostWhileTheFloorRisesKeepsTheFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		for rev := int64(2); rev <= 5; rev++ {
			h.must(w.Append(h.ctx, txn(rev)))
		}
		h.checkpoint(w, 3, 3)
		lost := ww.on("replace", "t/lock", lose)
		<-lost.reached

		collected := make(chan error, 1)
		go func() {
			if err := w.Checkpoint(h.ctx, 5, &kitvapb.CheckpointHeader{Revision: 5}, nil, 0, 0); err != nil {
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
		h.checkpoint(b, 4, 3)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, 5, 4)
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

func TestTheValidityCountsFromARenewalsFirstSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		time.Sleep(250 * time.Millisecond)
		lost := ww.on("replace", "t/lock", lose)
		ww.on("replace", "t/lock", fail, skip(1), every)
		<-lost.reached
		landed := time.Now()
		s, _ := h.open()
		h.must(s.Acquire(h.ctx, func() {}))
		took := time.Now()
		w.mu.Lock()
		until := w.validUntil
		w.mu.Unlock()
		t.Logf("the renewal landed at +0; the standby took the lock at +%v; the holder counts its lock valid until +%v", took.Sub(landed), until.Sub(landed))
		if w.Valid() {
			t.Errorf("the holder still counts its lock valid after the standby took it")
		}
	})
}

func TestTheValidityOfBeginsRenewalCountsFromItsFirstSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		lost := ww.on("replace", "t/lock", lose)
		ww.on("replace", "t/lock", fail, skip(1), every)
		begun := make(chan error, 1)
		go func() { begun <- w.Begin(h.ctx, &recorded{}) }()
		<-lost.reached
		landed := time.Now()
		s, _ := h.open()
		h.must(s.Acquire(h.ctx, func() {}))
		took := time.Now()
		h.must(<-begun)
		w.mu.Lock()
		until := w.validUntil
		w.mu.Unlock()
		t.Logf("Begin's renewal landed at +0; the standby took the lock at +%v; the holder counts its lock valid until +%v", took.Sub(landed), until.Sub(landed))
		if w.Valid() {
			t.Errorf("the holder still counts its lock valid after the standby took it")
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

func TestAnEmptyTagFromARenewalIsNotKnown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		blanked := ww.on("replace", "t/lock", blank)
		<-blanked.reached
		time.Sleep(3 * w.Renew)
		select {
		case <-w.Lost():
			t.Errorf("the writer fenced itself after a renewal answered with an empty tag")
		default:
		}
		if !w.Valid() {
			t.Errorf("the writer's lock lapsed after a renewal answered with an empty tag")
		}
	})
}

func TestAnEmptyTagFromTheReadThatSettlesARenewalIsNotKnown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		ww.on("replace", "t/lock", lose).open()
		blanked := ww.on("get", "t/lock", blank)
		<-blanked.reached
		time.Sleep(3 * w.Renew)
		select {
		case <-w.Lost():
			t.Errorf("the writer fenced itself after the read that settles a renewal answered with an empty tag")
		default:
		}
		if !w.Valid() {
			t.Errorf("the writer's lock lapsed after the read that settles a renewal answered with an empty tag")
		}
	})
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

func TestAWaitCountsFromTheAnswerOfTheReadThatFoundTheTag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		s, sw := h.open()
		slow := sw.on("get", "t/lock", hold)
		taken := h.acquire(s, &recorded{})
		<-slow.reached
		time.Sleep(250 * time.Millisecond)
		aw.mu.Lock()
		aw.calls = nil
		aw.mu.Unlock()
		for len(aw.sent("replace", "t/lock")) == 0 {
			time.Sleep(time.Millisecond)
		}
		synctest.Wait()
		aw.on("replace", "t/lock", fail, every)
		slow.open()
		for {
			select {
			case err := <-taken:
				h.must(err)
				if a.Valid() {
					t.Errorf("the standby holds the lock while the writer counts its own as valid")
				}
				return
			case <-time.After(time.Millisecond):
			}
		}
	})
}

func TestAWaitIsAsLongAsTheLockSays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		w := &wire{Journal: h.mem, t: t}
		s, err := Open(h.ctx, Config{Journal: w, Prefix: "t/", TTL: 60 * time.Millisecond, Renew: 10 * time.Millisecond, Log: h.log})
		h.must(err)
		h.ledgers, h.wires = append(h.ledgers, s), append(h.wires, w)
		aw.on("replace", "t/lock", fail, every)
		h.must(<-h.acquire(s, &recorded{}))
		if a.Valid() {
			t.Errorf("the standby holds the lock while the writer counts its own as valid")
		}
	})
}

func TestTheHoldersWindowEndsASixthBeforeTheValidity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		aw.mu.Lock()
		aw.calls = nil
		aw.mu.Unlock()
		for len(aw.sent("replace", "t/lock")) == 0 {
			time.Sleep(time.Millisecond)
		}
		synctest.Wait()
		aw.on("replace", "t/lock", fail, every)
		time.Sleep(time.Until(aw.sent("replace", "t/lock")[0].at.Add(a.TTL - a.TTL/6 - time.Millisecond)))
		if !a.Valid() {
			t.Error("the lock is not valid 1 ms before the end of its window")
		}
		time.Sleep(time.Millisecond)
		if a.Valid() {
			t.Error("the lock is valid after a sixth of the validity was left")
		}
	})
}
