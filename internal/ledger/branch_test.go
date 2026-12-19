package ledger

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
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
		pass := x2w.on("read", key("t/", "log", 3), hold)
		first := make(chan error, 1)
		go func() { first <- x2.Load(h.ctx, w2) }()
		<-pass.reached

		h.checkpoint(x1, 4)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, 4)
		h.must(b.Append(h.ctx, txn(5)))
		h.checkpoint(b, 5)
		h.must(held.land())
		t.Logf("root %v; the source's log %v; the branch's lock %v", root, h.mem.Indexes("t/"), h.mem.LockOf("x/"))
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
		h.checkpoint(a, 2)
		cuts := map[int64]uint64{}
		for rev := int64(3); rev <= 5; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
			cuts[rev] = a.Cut()
		}
		checkpoint := func(rev int64) {
			h.must(a.Checkpoint(h.ctx, cuts[rev], &kitvapb.CheckpointHeader{Revision: rev}, nil, nil))
			h.must(a.Collect(h.ctx))
		}
		fw := &wire{Journal: h.mem, t: t}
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
			h.mem.OnLanded(func(c mem.Call) {
				if c.Op == "list" && c.Keys[0] == "t/pins/" {
					if listings++; listings == 2 {
						pin.open()
						err = <-forked
					}
				}
			})
		}
		checkpoint(3)
		checkpoint(4)
		h.mem.OnLanded(nil)
		if !rightAfterThePins {
			pin.open()
			err = <-forked
		}
		_, _, rootErr := h.mem.Get(h.ctx, "x/root")
		t.Logf("Fork through 5 at checkpoint 2: %v; x/root: %v; the source's floor %d; the source %v", err, rootErr, h.mem.LockOf("t/").Floor, h.list("t/"))
		if err == nil {
			x, _ := h.openAt("x/")
			state := &recorded{}
			t.Errorf("Fork made a branch whose source collected its checkpoint: its Load %v, %s", x.Load(h.ctx, state), state)
		} else if !errors.Is(rootErr, journal.ErrNotFound) {
			t.Errorf("a fork that failed its floor check left x/root: %v", rootErr)
		}

		var trimmed []uint64
		h.mem.OnLanded(func(c mem.Call) {
			if c.Op == "trim" {
				trimmed = append(trimmed, c.Indexes...)
			}
		})
		h.checkpoint(a, 5)
		a.mu.Lock()
		collected := a.collected
		a.mu.Unlock()
		t.Logf("a collection with the failed fork's pin at 2 below collected: trimmed %v, collected %d, the log %v", trimmed, collected, h.mem.Indexes("t/"))
		if len(trimmed) > 0 || collected != 3 {
			t.Errorf("a collection whose pin lowered f below collected trimmed %v and moved collected to %d", trimmed, collected)
		}
	})
}

func TestAForkOfASourceWhoseNewestCheckpointIsDamagedTakesTheOneBeforeIt(t *testing.T) {
	for _, c := range []struct {
		name   string
		damage func(h *harness, header string, parts []string)
	}{
		{"its header object damaged", func(h *harness, header string, _ []string) {
			damage(h, header, flip(func(n int) int { return n / 2 }))
		}},
		{"a byte of a part changed", func(h *harness, _ string, parts []string) {
			damage(h, parts[len(parts)-1], flip(func(n int) int { return n / 2 }))
		}},
		{"a part gone", func(h *harness, _ string, parts []string) {
			h.must(h.mem.Delete(h.ctx, parts[len(parts)-1]))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				twoCheckpoints(h)
				header, parts := objectsOf(h, "t/", 3)
				if len(parts) < 2 {
					t.Fatalf("the newest checkpoint has the parts %v", parts)
				}
				c.damage(h, header, parts)
				root, err := Fork(h.ctx, h.mem, "t/", "x/")
				h.must(err)
				x, _ := h.openAt("x/")
				state := &recorded{}
				h.must(x.Load(h.ctx, state))
				if root.Checkpoint != 2 || state.restored != 2 || !slices.Equal(state.replayed, []int64{3, 4}) {
					t.Errorf("the fork took checkpoint %d and the branch's start holds %v, want checkpoint 2, then 3 and 4 replayed", root.Checkpoint, state)
				}
			})
		})
	}
}

func TestAnUnknownFormatEndsTheFork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		twoCheckpoints(h)
		damage(h, key("t/", "checkpoint", 3), recount(t, func(c *kitvapb.CheckpointHeader) { c.Format = 2 }))
		root, err := Fork(h.ctx, h.mem, "t/", "x/")
		_, _, rootErr := h.mem.Get(h.ctx, "x/root")
		if !errors.Is(err, errFormat) || len(h.list("t/pins/")) > 0 || !errors.Is(rootErr, journal.ErrNotFound) {
			t.Errorf("Fork answered %v, %v, with the pins %v and x/root %v, want the unknown format and nothing written", root, err, h.list("t/pins/"), rootErr)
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
		h.checkpoint(a, 2)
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

func TestABranchWhoseRootReadFailsOnceIsStillABranch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		h.must(a.Append(h.ctx, txn(3)))
		_, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)

		w := &wire{Journal: h.mem, t: t}
		w.on("get", "x/root", fail)
		x, err := Open(h.ctx, Config{Journal: w, Prefix: "x/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: testLog()})
		h.must(err)
		h.ledgers = append(h.ledgers, x)
		h.wires = append(h.wires, w)
		state := &recorded{}
		h.must(x.Load(h.ctx, state))
		h.must(x.Acquire(h.ctx, func() {}))
		h.must(x.Begin(h.ctx, state))
		t.Logf("root %v; the branch's node begins at %d: %s; x/'s log %v", x.root, x.Loaded(), state, h.mem.Indexes("x/"))
		if !state.has(3) {
			t.Errorf("the branch's node serves without its source's revision 3 after one failed read of its root: %s", state)
		}
	})
}

func TestASourceCollectsThePinnedCheckpointOnceTheBranchHasTwoCheckpoints(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		h.must(a.Append(h.ctx, txn(3)))
		root, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)
		x, _ := h.openAt("x/")
		h.must(x.Load(h.ctx, &recorded{}))
		h.must(x.Acquire(h.ctx, func() {}))
		h.must(x.Begin(h.ctx, &recorded{}))
		h.must(x.Append(h.ctx, txn(10)))
		h.checkpoint(x, 10)
		if pins := h.list("t/pins/"); len(pins) != 1 {
			t.Errorf("after the branch's first checkpoint the source holds the pins %v, want the branch's", pins)
		}
		h.must(x.Append(h.ctx, txn(11)))
		h.checkpoint(x, 11)
		h.checkpoint(a, 3)
		h.must(a.Append(h.ctx, txn(4)))
		h.checkpoint(a, 4)
		pins, checkpoints := h.list("t/pins/"), h.list("t/checkpoint/")
		t.Logf("root %v; after two of the branch's checkpoints and two of the source's: pins %v, checkpoints %v", root, pins, checkpoints)
		if len(pins) > 0 || len(checkpoints) > 0 && checkpoints[0] == key("t/", "checkpoint", 2) {
			t.Errorf("the branch checkpointed twice and its pin still keeps the source's checkpoint 2")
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
		h.checkpoint(a, 2)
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
		h.checkpoint(a, 3)
		h.must(a.Append(h.ctx, txn(4)))
		h.checkpoint(a, 4)
		t.Logf("root %v; the branch collected with no checkpoint of its own, then the source twice: pins %v, the source %v, the branch's lock %v", root, h.list("t/pins/"), h.list("t/"), h.mem.LockOf("x/"))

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

func TestABranchReadsItsSourceOnlyThroughThrough(t *testing.T) {
	for d := 1; d <= 70; d++ {
		t.Run(fmt.Sprint(d), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := h.open()
				h.must(a.Acquire(h.ctx, func() {}))
				h.must(a.Begin(h.ctx, &recorded{}))
				h.checkpoint(a, 1)
				var want []int64
				for rev := int64(2); rev <= int64(d)+1; rev++ {
					h.must(a.Append(h.ctx, txn(rev)))
					want = append(want, rev)
				}
				root, err := Fork(h.ctx, h.mem, "t/", "x/")
				h.must(err)
				for rev := int64(d) + 2; rev <= int64(d)+71; rev++ {
					h.must(a.Append(h.ctx, txn(rev)))
				}
				x, _ := h.openAt("x/")
				state := &recorded{}
				h.must(x.Load(h.ctx, state))
				state.mu.Lock()
				replayed := slices.Clone(state.replayed)
				state.mu.Unlock()
				if root.Through != uint64(d)+1 || x.Loaded() != root.Through || !slices.Equal(replayed, want) {
					t.Errorf("root %v; the branch loaded to %d and replayed %v, want %v", root, x.Loaded(), replayed, want)
				}
			})
		})
	}
}

func TestABranchTrimsNothingThroughThrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		h.must(a.Append(h.ctx, txn(3)))
		root, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)
		x, _ := h.openAt("x/")
		h.must(x.Load(h.ctx, &recorded{}))
		h.must(x.Acquire(h.ctx, func() {}))
		h.must(x.Begin(h.ctx, &recorded{}))
		var trimmed []uint64
		h.mem.OnLanded(func(c mem.Call) {
			if c.Op == "trim" && c.Log == "x/" {
				trimmed = append(trimmed, c.Indexes...)
			}
		})
		h.must(x.Append(h.ctx, txn(10)))
		h.checkpoint(x, 10)
		h.must(x.Append(h.ctx, txn(11)))
		h.checkpoint(x, 11)
		t.Logf("root %v; the branch's term start at 4, checkpoints at 5 and 6: trimmed %v", root, trimmed)
		if !slices.Equal(trimmed, []uint64{5}) {
			t.Errorf("the branch's second checkpoint trimmed %v, want [5]", trimmed)
		}
	})
}

func TestForkFindsTheEndOfItsSource(t *testing.T) {
	for n := uint64(0); n <= 70; n++ {
		synctest.Test(t, func(t *testing.T) {
			j := mem.New()
			const c = 5
			for i := uint64(c - 2); i <= c+n; i++ {
				if err := j.Append(t.Context(), "t/", i, []byte("s")); err != nil {
					t.Fatal(err)
				}
			}
			got, err := end(t.Context(), j, "t/", c)
			if err != nil || got != c+n {
				t.Errorf("%d entries above checkpoint %d: end %d, %v", n, c, got, err)
			}
		})
	}
}

func TestABranchWhoseSourceLacksAnIndexThroughThroughDoesNotServe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		h.must(a.Append(h.ctx, txn(3)))
		h.must(a.Append(h.ctx, txn(4)))
		root, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)
		h.must(h.mem.Trim(h.ctx, "t/", 3))
		h.mem.Excuse(key("t/", "log", 3) + " trimmed")

		x, _ := h.openAt("x/")
		state := &recorded{}
		loaded := x.Load(h.ctx, state)
		h.must(x.Acquire(h.ctx, func() {}))
		begun := x.Begin(h.ctx, state)
		t.Logf("root %v; the source's log %v; the branch's floor %d; Load: %v; Begin: %v; the branch at %d: %s", root, h.mem.Indexes("t/"), h.mem.LockOf("x/").Floor, loaded, begun, x.Loaded(), state)
		if loaded == nil || begun == nil {
			t.Errorf("the branch's node goes on though its source lacks index 3, at or below through %d: Load %v, Begin %v", root.Through, loaded, begun)
		}
		if state.restores != 1 {
			t.Errorf("Begin restored after an error that is no entry's refusal: %s", state)
		}
	})
}

func TestACollectionThatCannotReadAPinDeletesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		h.must(a.Append(h.ctx, txn(3)))
		_, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)
		aw.on("get", "t/pins/x", fail, every)
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 3}, nil, nil))
		first := a.Collect(h.ctx)
		h.must(a.Append(h.ctx, txn(4)))
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 4}, nil, nil))
		second := a.Collect(h.ctx)

		x, _ := h.openAt("x/")
		state := &recorded{}
		loaded := x.Load(h.ctx, state)
		checkpoints, log := h.list("t/checkpoint/"), h.mem.Indexes("t/")
		t.Logf("the collections: %v, %v; the source's checkpoints %v and log %v; the branch's Load: %v, %s", first, second, checkpoints, log, loaded, state)
		if first == nil || second == nil {
			t.Errorf("a collection went on without reading the pin: %v, %v", first, second)
		}
		if len(checkpoints) != 3 || !slices.Equal(log, []uint64{1, 2, 3, 4}) {
			t.Errorf("the source holds checkpoints %v and log %v after collections that could not read the pin, want all three and [1 2 3 4]", checkpoints, log)
		}
		if loaded != nil || !state.has(3) {
			t.Errorf("the branch lost its source to a collection that could not read its pin: Load %v, %s", loaded, state)
		}
	})
}

func TestAPinDeletedBetweenTheListingOfThePinsAndItsReadIsNoPin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		h.must(a.Append(h.ctx, txn(3)))
		_, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)
		x, _ := h.openAt("x/")
		h.must(x.Load(h.ctx, &recorded{}))
		h.must(x.Acquire(h.ctx, func() {}))
		h.must(x.Begin(h.ctx, &recorded{}))
		h.must(x.Append(h.ctx, txn(10)))
		h.checkpoint(x, 10)
		h.checkpoint(a, 3)
		h.must(a.Append(h.ctx, txn(4)))
		aw.on("get", "t/pins/x", hold, meanwhile(func() {
			h.must(x.Append(h.ctx, txn(11)))
			h.checkpoint(x, 11)
		})).open()
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 4}, nil, nil))
		err = a.Collect(h.ctx)
		checkpoints, log := h.list("t/checkpoint/"), h.mem.Indexes("t/")
		t.Logf("the collection: %v; the pins %v, the checkpoints %v and the log %v", err, h.list("t/pins/"), checkpoints, log)
		if err != nil || slices.Contains(checkpoints, key("t/", "checkpoint", 2)) || slices.Contains(log, 2) {
			t.Errorf("a collection whose pin was deleted before it was read: %v, the checkpoints %v and the log %v, want no error and nothing below 3", err, checkpoints, log)
		}
	})
}

func TestAForkThatCannotReadItsSourcesLogFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		h.must(a.Append(h.ctx, txn(3)))
		h.must(a.Append(h.ctx, txn(4)))
		fw := &wire{Journal: h.mem, t: t}
		fw.on("read", key("t/", "log", 4), fail)
		root, err := Fork(h.ctx, fw, "t/", "x/")
		t.Logf("Fork with its read of 4 failing: %v, %v; pins %v", root, err, h.list("t/pins/"))
		if err == nil {
			t.Errorf("Fork took a read that failed for the end of its source: through %d, and the source's log ends at 4", root.Through)
		}
		if pins := h.list("t/pins/"); len(pins) != 0 {
			t.Errorf("Fork pinned %v though it could not find its source's end", pins)
		}
	})
}

func TestAForkThatCannotReadItsSourcesLockFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.sourceUpToA()
		fw := &wire{Journal: h.mem, t: t}
		fw.on("get", "t/lock", fail)
		root, err := Fork(h.ctx, fw, "t/", "x/")
		_, _, rootErr := h.mem.Get(h.ctx, "x/root")
		t.Logf("Fork with its read of t/lock failing: %v, %v; x/root: %v", root, err, rootErr)
		if err == nil || !errors.Is(rootErr, journal.ErrNotFound) {
			t.Errorf("Fork passed its floor check on a read of the source's lock that failed: %v, %v; x/root: %v", root, err, rootErr)
		}
	})
}

func TestAForkWhosePinIsNotWrittenFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.sourceUpToA()
		fw := &wire{Journal: h.mem, t: t}
		fw.on("create", "t/pins/x", fail)
		root, err := Fork(h.ctx, fw, "t/", "x/")
		_, _, rootErr := h.mem.Get(h.ctx, "x/root")
		t.Logf("Fork with its pin's create failing: %v, %v; x/root: %v", root, err, rootErr)
		if err == nil || !errors.Is(rootErr, journal.ErrNotFound) {
			t.Errorf("Fork made a branch with no pin in its source: %v, %v; x/root: %v", root, err, rootErr)
		}
	})
}

func TestAForkOntoAPrefixThatHoldsALockFailsAndWritesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.sourceUpToA()
		x, _ := h.openAt("x/")
		state := &recorded{}
		h.must(x.Acquire(h.ctx, func() {}))
		h.must(x.Begin(h.ctx, state))
		h.must(x.Append(h.ctx, txn(102)))
		x.Release(h.ctx)

		root, err := Fork(h.ctx, h.mem, "t/", "x/")
		pins := h.list("t/pins/")
		_, _, rootErr := h.mem.Get(h.ctx, "x/root")
		t.Logf("Fork onto x/, which holds a lock and the log %v: %v, %v; pins %v; x/root: %v", h.mem.Indexes("x/"), root, err, pins, rootErr)
		if err == nil || !strings.Contains(err.Error(), `"x/"`) {
			t.Errorf("Fork onto a prefix in use: %v, want an error that names x/", err)
		}
		if len(pins) > 0 || !errors.Is(rootErr, journal.ErrNotFound) {
			t.Errorf("Fork onto a prefix in use wrote pins %v and x/root %v", pins, rootErr)
		}
	})
}

func TestAForkThatCannotReadTheBranchsLockFailsAndWritesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.sourceUpToA()
		fw := &wire{Journal: h.mem, t: t}
		fw.on("get", "x/lock", fail)
		root, err := Fork(h.ctx, fw, "t/", "x/")
		pins := h.list("t/pins/")
		_, _, rootErr := h.mem.Get(h.ctx, "x/root")
		t.Logf("Fork with its read of x/lock failing: %v, %v; pins %v; x/root: %v", root, err, pins, rootErr)
		if err == nil {
			t.Errorf("Fork took a read of the branch's lock that failed for no lock: %v", root)
		}
		if len(pins) > 0 || !errors.Is(rootErr, journal.ErrNotFound) {
			t.Errorf("Fork wrote pins %v and x/root %v though it could not read the branch's lock", pins, rootErr)
		}
	})
}

func TestAForkToAnEmptyPrefixIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.sourceUpToA()
		root, err := Fork(h.ctx, h.mem, "t/", "")
		pins := h.list("t/pins/")
		_, _, rootErr := h.mem.Get(h.ctx, "root")
		t.Logf("Fork to the empty prefix: %v, %v; pins %v; root: %v", root, err, pins, rootErr)
		if err == nil || len(pins) > 0 || !errors.Is(rootErr, journal.ErrNotFound) {
			t.Errorf("Fork to the empty prefix: %v, pins %v, root %v; want it refused before it writes", err, pins, rootErr)
		}
	})
}
