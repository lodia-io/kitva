package ledger

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
)

func TestAStaleCreateCannotRecreateACollectedSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))

		cut := aw.on("*", "*", hold, every)
		acked := make(chan error, 1)
		go func() { acked <- a.Append(h.ctx, txn(3)) }()

		b, _ := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		h.must(b.Begin(h.ctx, &recorded{}))
		h.must(b.Append(h.ctx, txn(3)))
		h.checkpoint(b, b.Loaded(), 3)
		h.must(b.Append(h.ctx, txn(4)))
		h.checkpoint(b, b.Loaded(), 4)
		t.Logf("B holds the log from %v; A's index is 3", h.mem.Indexes("t/"))

		cut.open()
		err := <-acked
		data, _, gerr := h.mem.Get(context.Background(), key("t/", "log", 3))
		segment := &kitvapb.Segment{}
		_ = proto.Unmarshal(data, segment)
		t.Logf("A's Append answered %v; log/3 now %v, writer %q (A is %q, B is %q)", err, gerr, segment.Writer, a.ID(), b.ID())
		if err == nil {
			t.Errorf("A acknowledged revision 3 in a segment below B's floor: no start reads it")
		}
	})
}

func TestAStaleCreateMeetsAKeptTermStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))

		aw.on("replace", "t/lock", hold, every)
		aw.on("append", key("t/", "log", 3), strand, meanwhile(func() {
			b, _ := h.open()
			h.must(b.Acquire(h.ctx, func() {}))
			h.must(b.Begin(h.ctx, &recorded{}))
			h.must(b.Append(h.ctx, txn(3)))
			h.checkpoint(b, b.Loaded(), 3)
			h.must(b.Append(h.ctx, txn(4)))
			h.checkpoint(b, b.Loaded(), 4)
		}))
		err := a.Append(h.ctx, txn(30))
		t.Logf("A's append of revision 30 at 3, sent again after its answer was lost: %v", err)
		if err == nil {
			t.Errorf("A acknowledged revision 30 at 3, which B collected: no start reads it")
		}
	})
}

func TestATermStartIsKeptAfterARestartFromAHeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))

		cut := aw.on("*", "*", hold, every)
		acked := make(chan error, 1)
		go func() { acked <- a.Append(h.ctx, txn(3)) }()

		b, _ := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		h.must(b.Begin(h.ctx, &recorded{}))
		h.must(b.Append(h.ctx, txn(3)))
		h.checkpoint(b, b.Loaded(), 3)
		b.Release(h.ctx)

		c, _ := h.open()
		h.must(c.Acquire(h.ctx, func() {}))
		h.must(c.Begin(h.ctx, &recorded{}))
		h.must(c.Append(h.ctx, txn(4)))
		h.checkpoint(c, c.Loaded(), 4)
		h.must(c.Append(h.ctx, txn(5)))
		h.checkpoint(c, c.Loaded(), 5)

		cut.open()
		if err := <-acked; err == nil {
			t.Errorf("A acknowledged revision 3 at index 3, which C collected after its restart")
		}
	})
}

func TestATermStartAtTheCheckpointsIndexIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))

		cut := aw.on("*", "*", hold, every)
		acked := make(chan error, 1)
		go func() { acked <- a.Append(h.ctx, txn(3)) }()

		b, _ := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		h.must(b.Begin(h.ctx, &recorded{}))
		h.checkpoint(b, b.Loaded(), 2)
		b.Release(h.ctx)

		c, _ := h.open()
		h.must(c.Acquire(h.ctx, func() {}))
		h.must(c.Begin(h.ctx, &recorded{}))
		h.must(c.Append(h.ctx, txn(3)))
		h.checkpoint(c, c.Loaded(), 3)
		h.must(c.Append(h.ctx, txn(4)))
		h.checkpoint(c, c.Loaded(), 4)
		t.Logf("B checkpointed at its own term start 3; C restarted from it and collected: log %v", h.mem.Indexes("t/"))

		cut.open()
		if err := <-acked; err == nil {
			t.Errorf("A acknowledged revision 3 at index 3, B's term start, which C collected after its restart")
		}
	})
}

func TestATermStartLearnedByFollowingIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2, 2)

		aw.on("replace", "t/lock", hold, every)
		aw.on("append", key("t/", "log", 3), strand, meanwhile(func() {
			b, _ := h.open()
			h.must(b.Acquire(h.ctx, func() {}))
			h.must(b.Begin(h.ctx, &recorded{}))
			h.must(b.Append(h.ctx, txn(3)))
			s, _ := h.open()
			state := &recorded{}
			h.must(s.Load(h.ctx, state))
			b.Release(h.ctx)
			h.must(s.Acquire(h.ctx, func() { _ = s.Load(h.ctx, state) }))
			h.must(s.Begin(h.ctx, state))
			h.must(s.Append(h.ctx, txn(4)))
			h.checkpoint(s, s.Loaded(), 4)
			h.must(s.Append(h.ctx, txn(5)))
			h.checkpoint(s, s.Loaded(), 5)
			t.Logf("S restored checkpoint 2, followed B's term start at 3, took over and collected: %s", state)
		}))
		err := a.Append(h.ctx, txn(30))
		t.Logf("A's append of revision 30 at 3, sent again after its answer was lost: %v", err)
		if err == nil {
			t.Errorf("A acknowledged revision 30 at 3, which S collected: no start reads it")
		}
	})
}

func TestAStaleCollectorDeletesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w1, w1w := h.open()
		h.must(w1.Acquire(h.ctx, func() {}))
		h.must(w1.Begin(h.ctx, &recorded{}))
		h.must(w1.Append(h.ctx, txn(2)))
		h.must(w1.Append(h.ctx, txn(3)))
		renewals := w1w.on("replace", "t/lock", hold, every)

		w2, _ := h.open()
		h.must(w2.Acquire(h.ctx, func() {}))
		h.must(w2.Begin(h.ctx, &recorded{}))
		h.must(w2.Append(h.ctx, txn(4)))
		h.must(w2.Append(h.ctx, txn(5)))
		h.must(w2.Checkpoint(h.ctx, 5, &kitvapb.CheckpointHeader{Revision: 4}, nil, 0, 0))
		h.must(w2.Checkpoint(h.ctx, 6, &kitvapb.CheckpointHeader{Revision: 5}, nil, 0, 0))
		segments := h.mem.Indexes("t/")

		collected := make(chan error, 1)
		go func() {
			if err := w1.Checkpoint(h.ctx, 3, &kitvapb.CheckpointHeader{Revision: 3}, nil, 0, 0); err != nil {
				collected <- err
				return
			}
			collected <- w1.Collect(h.ctx)
		}()
		synctest.Wait()
		renewals.open()
		err := <-collected
		t.Logf("W1's collection, its floor 5 past its loaded 3: %v; log %v, checkpoints %v", err, h.mem.Indexes("t/"), h.list("t/checkpoint/"))
		if !errors.Is(err, ErrFenced) {
			t.Errorf("the stale collector was not refused: %v", err)
		}
		if got := h.mem.Indexes("t/"); !slices.Equal(got, segments) {
			t.Errorf("the stale collector deleted from the log: %v, was %v", got, segments)
		}
	})
}

func TestACollectionWaitsForARenewalAskedAfterItsFloor(t *testing.T) {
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
		segments := h.mem.Indexes("t/")
		held := ww.on("replace", "t/lock", hold)
		<-held.reached

		collected := make(chan error, 1)
		go func() {
			if err := w.Checkpoint(h.ctx, 5, &kitvapb.CheckpointHeader{Revision: 5}, nil, 0, 0); err != nil {
				collected <- err
				return
			}
			collected <- w.Collect(h.ctx)
		}()
		synctest.Wait()
		held.open()
		synctest.Wait()
		if got := h.mem.Indexes("t/"); !slices.Equal(got, segments) {
			t.Errorf("the collection deleted after a renewal sent before its floor was asked for: log %v, was %v", got, segments)
		}
		h.must(<-collected)
		t.Logf("after the next renewal: log %v, the lock's floor %d", h.mem.Indexes("t/"), h.mem.lockOf("t/").Floor)
	})
}

func TestACollectionCutShortGoesOnFromItsLastWholeBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		for rev := int64(2); rev <= 250; rev++ {
			h.must(w.Append(h.ctx, txn(rev)))
		}
		h.must(w.Checkpoint(h.ctx, 250, &kitvapb.CheckpointHeader{Revision: 250}, nil, 0, 0))
		h.must(w.Append(h.ctx, txn(251)))
		h.must(w.Checkpoint(h.ctx, 251, &kitvapb.CheckpointHeader{Revision: 251}, nil, 0, 0))
		var trimmed []uint64
		h.mem.onLanded(func(c mem.Call) {
			if c.Op == "trim" && c.Log == "t/" {
				trimmed = append(trimmed, c.Indexes...)
			}
		})

		ww.on("trim", key("t/", "log", 101)+"*", fail)
		err := w.Collect(h.ctx)
		t.Logf("the first collection, its second batch failed: %v; trimmed %d indexes", err, len(trimmed))
		if err == nil {
			t.Fatalf("the first collection did not fail at its second batch")
		}
		time.Sleep(2 * w.Renew)
		if got := h.mem.lockOf("t/").Collected; got != 100 {
			t.Errorf("after a renewal the lock carries collected %d, want the first batch's end, 100", got)
		}

		trimmed = nil
		second := ww.on("trim", key("t/", "log", 101)+"*", fail)
		if err := w.Collect(h.ctx); err == nil {
			t.Fatalf("the second collection did not fail")
		}
		select {
		case <-second.reached:
		default:
			t.Errorf("the second collection did not go on from 101")
		}
		if len(trimmed) > 0 {
			t.Errorf("the second collection trimmed %v, which the first had", trimmed)
		}
		w.Abandon()

		s, _ := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		h.must(s.Acquire(h.ctx, func() { _ = s.Load(h.ctx, state) }))
		h.must(s.Begin(h.ctx, state))
		trimmed = nil
		h.must(s.Collect(h.ctx))
		t.Logf("the next writer's collection trimmed %d indexes; the log %v", len(trimmed), h.mem.Indexes("t/"))
		if len(trimmed) == 0 || trimmed[0] != 101 {
			t.Errorf("the next writer's collection did not start right after the first batch's end, 100: %v", trimmed)
		}
		if got := h.mem.Indexes("t/"); !slices.Equal(got, []uint64{1, 251, 252}) {
			t.Errorf("the log keeps %v at or below 250 besides the term start", got)
		}
	})
}

func TestAStandbyThatKeptUpTrimsOneIntervalOnceItTakesOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, _ := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		s, _ := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		taken := h.acquire(s, state)
		rev := int64(1)
		for range 5 {
			for range 10 {
				rev++
				h.must(w.Append(h.ctx, txn(rev)))
			}
			time.Sleep(s.TTL / 6)
			h.checkpoint(w, w.Loaded(), rev)
		}
		time.Sleep(2 * w.Renew)
		w.Release(h.ctx)
		h.must(<-taken)
		h.must(s.Begin(h.ctx, state))
		state.mu.Lock()
		restores := state.restores
		state.mu.Unlock()
		if restores != 0 {
			t.Fatalf("S restored %d times; it was to keep up by following", restores)
		}
		for range 10 {
			rev++
			h.must(s.Append(h.ctx, txn(rev)))
		}
		var trimmed []uint64
		h.mem.onLanded(func(c mem.Call) {
			if c.Op == "trim" && c.Log == "t/" {
				trimmed = append(trimmed, c.Indexes...)
			}
		})
		h.checkpoint(s, s.Loaded(), rev)
		t.Logf("S took over at %d with the lock's collected %d; its first collection trimmed %v", w.Loaded(), s.lock.Collected, trimmed)
		if len(trimmed) != 10 {
			t.Errorf("S's first collection trimmed %d indexes, want one interval of 10", len(trimmed))
		}
	})
}
