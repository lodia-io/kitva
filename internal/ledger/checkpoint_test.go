package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
		data, gerr := h.mem.Read(context.Background(), "t/", 3)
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
			time.Sleep(a.Renew / 4)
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
			time.Sleep(a.Renew / 4)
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
		lock := w1w.on("*", "t/lock", hold, every)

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
		lock.open()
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

func TestACollectionWaitsForAWriteOfTheLockAskedAfterItsFloor(t *testing.T) {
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
		held, next := ww.on("replace", "t/lock", hold), ww.on("replace", "t/lock", hold)
		h.challenge()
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
			t.Errorf("the collection deleted after a write of the lock sent before its floor was asked for: log %v, was %v", got, segments)
		}
		next.open()
		h.must(<-collected)
		t.Logf("after the next write: log %v, the lock's floor %d", h.mem.Indexes("t/"), h.mem.LockOf("t/").Floor)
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
		h.mem.OnLanded(func(c mem.Call) {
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
		h.challenge()
		time.Sleep(w.Renew)
		synctest.Wait()
		if got := h.mem.LockOf("t/").Collected; got != 100 {
			t.Errorf("after the next write of it the lock carries collected %d, want the first batch's end, 100", got)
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
		time.Sleep(s.Renew / 4)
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
		h.mem.OnLanded(func(c mem.Call) {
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

func TestACollectionThatIsOverMakesTheHolderWriteNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writerAtTheDefaults(h)
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2, 2)
		h.must(a.Append(h.ctx, txn(3)))
		h.checkpoint(a, 3, 3)
		if lock := h.mem.LockOf("t/"); lock.Floor != 2 || lock.Collected != 0 {
			t.Fatalf("after the collection the lock is %v, want its floor at 2 and collected behind it", lock)
		}
		aw.forget()
		time.Sleep(time.Hour)
		if got := len(aw.sent("replace", "t/lock")); got != 0 {
			t.Errorf("in the hour after a collection the holder wrote the lock %d times", got)
		}
	})
}

func TestCollectionsAskedWhileOneWaitsForTheLockRunAsOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.open()
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		h.must(a.Append(h.ctx, txn(2)))
		a.Release(h.ctx)

		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		rev := int64(2)
		checkpoint := func() uint64 {
			rev++
			h.must(w.Append(h.ctx, txn(rev)))
			h.must(w.Checkpoint(h.ctx, w.Loaded(), &kitvapb.CheckpointHeader{Revision: rev}, nil, 0, 0))
			return w.Loaded()
		}
		rev++
		h.must(w.Append(h.ctx, txn(rev)))
		checkpoint()
		h.must(w.Collect(h.ctx))
		lists := 0
		h.mem.OnLanded(func(c mem.Call) {
			if c.Op == "list" && c.Keys[0] == "t/checkpoint/" {
				lists++
			}
		})

		held := ww.on("replace", "t/lock", hold, every)
		for range 7 {
			checkpoint()
			w.CollectSoon(h.ctx)
			synctest.Wait()
		}
		forced := checkpoint()
		answered := make(chan error, 1)
		go func() { answered <- w.Collect(h.ctx) }()
		synctest.Wait()
		held.open()
		err := <-answered
		ran, floor := lists, h.mem.LockOf("t/").Floor
		t.Logf("%d collections ran; the forced checkpoint %d answered %v with the lock's floor %d; checkpoints %v, log %v", ran, forced, err, floor, h.list("t/checkpoint/"), h.mem.Indexes("t/"))
		if err != nil || floor+1 < forced {
			t.Errorf("the collection asked after checkpoint %d answered %v with the lock's floor %d, below the checkpoint before it", forced, err, floor)
		}
		if ran != 2 {
			t.Errorf("8 collections asked while one waited for the lock ran as %d, want the one waiting and one more", ran)
		}
		if got, want := h.list("t/checkpoint/"), []string{key("t/", "checkpoint", 12), key("t/", "checkpoint", 13)}; !slices.Equal(got, want) {
			t.Errorf("the checkpoints left are %v, want %v", got, want)
		}
		if got := h.mem.Indexes("t/"); !slices.Equal(got, []uint64{1, 3, 13}) {
			t.Errorf("the log keeps %v, want the two term starts and what is above the floor 12: [1 3 13]", got)
		}
	})
}

func TestACollectionKeepsWhatACheckpointInFlightNeeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		for rev := int64(2); rev <= 4; rev++ {
			h.must(w.Append(h.ctx, txn(rev)))
			h.checkpoint(w, w.Loaded(), rev)
		}
		h.must(w.Append(h.ctx, txn(5)))
		inFlight := ww.on("create", key("t/", "checkpoint", 5), hold)
		written := make(chan error, 1)
		go func() { written <- w.Checkpoint(h.ctx, 5, &kitvapb.CheckpointHeader{Revision: 5}, nil, 0, 0) }()
		<-inFlight.reached
		h.must(w.Collect(h.ctx))
		t.Logf("with checkpoint 5 in flight: checkpoints %v, log %v, the lock's floor %d", h.list("t/checkpoint/"), h.mem.Indexes("t/"), h.mem.LockOf("t/").Floor)
		if got := h.mem.Indexes("t/"); !slices.Equal(got, []uint64{1, 4, 5}) {
			t.Errorf("the log keeps %v while checkpoint 5 is not durable, want what is above checkpoint 3: [1 4 5]", got)
		}
		inFlight.open()
		h.must(<-written)
	})
}

func TestACallsCancellationEndsOnlyItsOwnWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		for rev := int64(2); rev <= 4; rev++ {
			h.must(w.Append(h.ctx, txn(rev)))
			h.must(w.Checkpoint(h.ctx, w.Loaded(), &kitvapb.CheckpointHeader{Revision: rev}, nil, 0, 0))
		}
		held := ww.on("replace", "t/lock", hold, every)
		ctx, cancel := context.WithCancel(h.ctx)
		first := make(chan error, 1)
		go func() { first <- w.Collect(ctx) }()
		synctest.Wait()
		second := make(chan error, 1)
		go func() { second <- w.Collect(h.ctx) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		held.open()
		errFirst, errSecond := <-first, <-second
		t.Logf("the call whose ctx was cancelled answered %v, the one that joined with a live ctx %v; log %v", errFirst, errSecond, h.mem.Indexes("t/"))
		if !errors.Is(errFirst, context.Canceled) {
			t.Errorf("the call whose ctx was cancelled answered %v, want its own ctx's error", errFirst)
		}
		if errSecond != nil {
			t.Errorf("the call that joined with a live ctx answered %v, another call's cancellation", errSecond)
		}
		if got := h.mem.Indexes("t/"); !slices.Equal(got, []uint64{1, 4}) {
			t.Errorf("the log keeps %v, want the term start and what is above the floor 3: [1 4]", got)
		}
	})
}

var ends = []struct {
	how  string
	end  func(*Ledger)
	want error
}{
	{"stopped", (*Ledger).Abandon, errStopped},
	{"fenced", func(l *Ledger) { l.fenced("another writer has taken the lock") }, ErrFenced},
}

func TestACollectionStopsWithItsWriter(t *testing.T) {
	for _, c := range []struct {
		call, op, key string
		branch        bool
	}{
		{"the list of checkpoints", "list", "t/checkpoint/", false},
		{"the list of pins", "list", "t/pins/", false},
		{"the read of a pin", "get", "t/pins/x", false},
		{"the delete of old checkpoints", "delete", "t/checkpoint/*", false},
		{"a trim", "trim", "*", false},
		{"the delete of a branch's pin", "delete", "t/pins/x", true},
		{"the write of the lock that carries a branch's through", "replace", "x/lock", true},
	} {
		for _, e := range ends {
			t.Run(e.how+" in "+c.call, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					l, lw := h.sourceWithAPin()
					if c.branch {
						l, lw = h.branchWithACheckpoint()
					}
					held := lw.on(c.op, c.key, hold)
					collected := make(chan error, 1)
					go func() { collected <- l.Collect(h.ctx) }()
					<-held.reached
					synctest.Wait()
					e.end(l)
					synctest.Wait()
					select {
					case err := <-collected:
						t.Logf("the collection whose writer was %s in %s answered %v", e.how, c.call, err)
						if !errors.Is(err, e.want) {
							t.Errorf("the collection whose writer was %s in %s answered %v, want %v", e.how, c.call, err, e.want)
						}
					default:
						t.Errorf("the collection goes on after its writer was %s in %s", e.how, c.call)
					}
				})
			})
		}
	}
}

type logLines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logLines) aboveInfo() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var lines []string
	for line := range strings.Lines(l.buf.String()) {
		_, rest, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		if !strings.HasPrefix(rest, "level=INFO ") {
			lines = append(lines, rest)
		}
	}
	return lines
}

func TestACollectionEndedByItsWritersStopWarnsOfNothingAndOneEndedByAFenceWarns(t *testing.T) {
	for _, a := range []struct {
		as  string
		err error
	}{
		{"its context's error", nil},
		{"gRPC's Canceled", status.Error(codes.Canceled, context.Canceled.Error())},
	} {
		for _, c := range []struct{ call, op, key string }{
			{"a trim", "trim", "*"},
			{"the write of the lock it waits for", "replace", "t/lock"},
		} {
			for _, e := range []struct {
				how  string
				end  func(*Ledger)
				want []string
			}{
				{"released", func(l *Ledger) { l.Release(context.Background()) }, nil},
				{"abandoned", (*Ledger).Abandon, nil},
				{"fenced", func(l *Ledger) { l.fenced("another writer has taken the lock") }, []string{
					`level=ERROR msg=superseded why="another writer has taken the lock"`,
					`level=WARN msg="the collection failed" err="ledger: another writer has taken the log"`,
				}},
			} {
				t.Run(e.how+" in "+c.call+", answered "+a.as, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						h := newHarness(t)
						defer h.close()
						logged := &logLines{}
						h.log = slog.New(slog.NewTextHandler(logged, nil))
						l, lw := h.sourceWithAPin()
						held := lw.on(c.op, c.key, hold, answering(a.err))
						collected := make(chan error, 1)
						go func() { collected <- l.Collect(h.ctx) }()
						<-held.reached
						synctest.Wait()
						e.end(l)
						t.Logf("the collection whose writer was %s in %s answered %v", e.how, c.call, <-collected)
						if got := logged.aboveInfo(); !slices.Equal(got, e.want) {
							t.Errorf("the collection whose writer was %s in %s, answered %s, logged %q above INFO, want %q", e.how, c.call, a.as, got, e.want)
						}
					})
				})
			}
		}
	}
}

func TestACallThatFailsOtherwiseThanByItsWritersStopWarns(t *testing.T) {
	for _, c := range []struct {
		call, op, key string
		want          error
		warns         string
	}{
		{"a trim", "trim", "*", errCut, `level=WARN msg="the collection failed" err="the journal cannot be reached"`},
		{"the write of the lock the collection waits for", "replace", "t/lock", errStopped, `level=WARN msg="the lock cannot be written" err="the journal cannot be reached"`},
	} {
		for _, e := range []struct {
			how string
			end func(*Ledger)
		}{
			{"released", func(l *Ledger) { l.Release(context.Background()) }},
			{"abandoned", (*Ledger).Abandon},
		} {
			t.Run(e.how+" in "+c.call, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					logged := &logLines{}
					h.log = slog.New(slog.NewTextHandler(logged, nil))
					l, lw := h.sourceWithAPin()
					held := lw.on(c.op, c.key, hold, answering(errCut))
					collected := make(chan error, 1)
					go func() { collected <- l.Collect(h.ctx) }()
					<-held.reached
					synctest.Wait()
					e.end(l)
					if err := <-collected; !errors.Is(err, c.want) {
						t.Errorf("the collection whose writer was %s while %s failed answered %v, want %v", e.how, c.call, err, c.want)
					}
					if got, want := logged.aboveInfo(), []string{c.warns}; !slices.Equal(got, want) {
						t.Errorf("the collection whose writer was %s while %s failed logged %q above INFO, want %q", e.how, c.call, got, want)
					}
				})
			})
		}
	}
}

func TestACollectionEndedByAFailedTrimWhileItsWriterLivesWarns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		logged := &logLines{}
		h.log = slog.New(slog.NewTextHandler(logged, nil))
		l, lw := h.sourceWithAPin()
		lw.on("trim", "*", fail)
		if err := l.Collect(h.ctx); !errors.Is(err, errCut) {
			t.Errorf("the collection whose trim failed answered %v, want %v", err, errCut)
		}
		want := []string{`level=WARN msg="the collection failed" err="the journal cannot be reached"`}
		if got := logged.aboveInfo(); !slices.Equal(got, want) {
			t.Errorf("the collection whose trim failed logged %q above INFO, want %q", got, want)
		}
	})
}

func TestACollectionWritesNothingOnceItsWriterIsStoppedOrFenced(t *testing.T) {
	for _, c := range []struct {
		after   string
		setup   func(*harness) *Ledger
		matches func(mem.Call) bool
	}{
		{"the list of a branch's checkpoints", func(h *harness) *Ledger {
			h.sourceWithAPin()
			x, _ := h.branchWithACheckpoint()
			h.must(x.Collect(h.ctx))
			h.must(x.Append(h.ctx, txn(11)))
			h.must(x.Checkpoint(h.ctx, x.Loaded(), &kitvapb.CheckpointHeader{Revision: 11}, nil, 0, 0))
			return x
		}, func(c mem.Call) bool { return c.Op == "list" && c.Keys[0] == "x/checkpoint/" }},
		{"the read of a pin", func(h *harness) *Ledger {
			w, _ := h.sourceWithAPin()
			return w
		}, func(c mem.Call) bool { return c.Op == "get" && c.Keys[0] == "t/pins/x" }},
		{"a trim", func(h *harness) *Ledger {
			w, _ := h.open()
			h.must(w.Acquire(h.ctx, func() {}))
			h.must(w.Begin(h.ctx, &recorded{}))
			for rev := int64(2); rev <= 350; rev++ {
				h.must(w.Append(h.ctx, txn(rev)))
			}
			h.must(w.Checkpoint(h.ctx, 350, &kitvapb.CheckpointHeader{Revision: 350}, nil, 0, 0))
			h.must(w.Append(h.ctx, txn(351)))
			h.must(w.Checkpoint(h.ctx, 351, &kitvapb.CheckpointHeader{Revision: 351}, nil, 0, 0))
			return w
		}, func(c mem.Call) bool { return c.Op == "trim" && c.Log == "t/" }},
	} {
		for _, e := range ends {
			t.Run(e.how+" after "+c.after, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					l := c.setup(h)
					var ended atomic.Bool
					var mu sync.Mutex
					var late []string
					h.mem.OnLanded(func(call mem.Call) {
						switch {
						case ended.Load():
							if call.Op == "delete" || call.Op == "trim" {
								mu.Lock()
								late = append(late, fmt.Sprintf("%s %v %d indexes", call.Op, call.Keys, len(call.Indexes)))
								mu.Unlock()
							}
						case c.matches(call):
							ended.Store(true)
							synctest.Wait()
							e.end(l)
							synctest.Wait()
						}
					})
					err := l.Collect(h.ctx)
					mu.Lock()
					landed := slices.Clone(late)
					mu.Unlock()
					t.Logf("the collection whose writer was %s after %s answered %v; landed after: %v", e.how, c.after, err, landed)
					if !errors.Is(err, e.want) {
						t.Errorf("the collection whose writer was %s after %s answered %v, want %v", e.how, c.after, err, e.want)
					}
					if len(landed) > 0 {
						t.Errorf("the collection whose writer was %s after %s went on with %v", e.how, c.after, landed)
					}
				})
			})
		}
	}
}

func TestACollectionSeesItsWritersEndWithoutWaitingForItsContext(t *testing.T) {
	for _, c := range []struct {
		after   string
		setup   func(*harness) *Ledger
		matches func(mem.Call) bool
	}{
		{"the read of a pin", func(h *harness) *Ledger {
			w, _ := h.sourceWithAPin()
			return w
		}, func(c mem.Call) bool { return c.Op == "get" && c.Keys[0] == "t/pins/x" }},
		{"a trim", func(h *harness) *Ledger {
			w, _ := h.open()
			h.must(w.Acquire(h.ctx, func() {}))
			h.must(w.Begin(h.ctx, &recorded{}))
			for rev := int64(2); rev <= 350; rev++ {
				h.must(w.Append(h.ctx, txn(rev)))
			}
			h.must(w.Checkpoint(h.ctx, 350, &kitvapb.CheckpointHeader{Revision: 350}, nil, 0, 0))
			h.must(w.Append(h.ctx, txn(351)))
			h.must(w.Checkpoint(h.ctx, 351, &kitvapb.CheckpointHeader{Revision: 351}, nil, 0, 0))
			return w
		}, func(c mem.Call) bool { return c.Op == "trim" && c.Log == "t/" }},
	} {
		for _, e := range ends {
			t.Run(e.how+" after "+c.after, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					l := c.setup(h)
					l.mu.Lock()
					stopped := l.done
					l.mu.Unlock()
					var ended atomic.Bool
					var mu sync.Mutex
					var late []string
					h.mem.OnLanded(func(call mem.Call) {
						switch {
						case ended.Load():
							if call.Op == "delete" || call.Op == "trim" {
								mu.Lock()
								late = append(late, fmt.Sprintf("%s %v %d indexes", call.Op, call.Keys, len(call.Indexes)))
								mu.Unlock()
							}
						case c.matches(call):
							ended.Store(true)
							e.end(l)
						}
					})
					err := l.collect(h.ctx, stopped, h.list("t/checkpoint/"))
					mu.Lock()
					landed := slices.Clone(late)
					mu.Unlock()
					t.Logf("the collection whose writer was %s after %s answered %v; landed after: %v", e.how, c.after, err, landed)
					if !errors.Is(err, e.want) {
						t.Errorf("the collection whose writer was %s after %s answered %v, want %v", e.how, c.after, err, e.want)
					}
					if len(landed) > 0 {
						t.Errorf("the collection whose writer was %s after %s went on with %v", e.how, c.after, landed)
					}
				})
			})
		}
	}
}

func TestACollectionAskedAfterItsWriterEndedWritesNothing(t *testing.T) {
	for _, c := range []struct {
		whose string
		setup func(*harness) *Ledger
	}{
		{"a source whose lock carries the floor", func(h *harness) *Ledger {
			w, ww := h.open()
			h.must(w.Acquire(h.ctx, func() {}))
			h.must(w.Begin(h.ctx, &recorded{}))
			for rev := int64(2); rev <= 250; rev++ {
				h.must(w.Append(h.ctx, txn(rev)))
			}
			h.must(w.Checkpoint(h.ctx, 250, &kitvapb.CheckpointHeader{Revision: 250}, nil, 0, 0))
			h.must(w.Append(h.ctx, txn(251)))
			h.must(w.Checkpoint(h.ctx, 251, &kitvapb.CheckpointHeader{Revision: 251}, nil, 0, 0))
			ww.on("trim", key("t/", "log", 101)+"*", fail)
			if err := w.Collect(h.ctx); err == nil {
				h.t.Fatal("the first collection did not fail at its second batch")
			}
			return w
		}},
		{"a branch whose lock carries through", func(h *harness) *Ledger {
			h.sourceWithAPin()
			x, _ := h.branchWithACheckpoint()
			h.must(x.Collect(h.ctx))
			return x
		}},
	} {
		for _, e := range ends {
			t.Run(e.how+" "+c.whose, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					l := c.setup(h)
					e.end(l)
					synctest.Wait()
					var mu sync.Mutex
					var late []string
					h.mem.OnLanded(func(call mem.Call) {
						if call.Op == "delete" || call.Op == "trim" {
							mu.Lock()
							late = append(late, fmt.Sprintf("%s %v %d indexes", call.Op, call.Keys, len(call.Indexes)))
							mu.Unlock()
						}
					})
					err := l.Collect(h.ctx)
					mu.Lock()
					landed := slices.Clone(late)
					mu.Unlock()
					t.Logf("a collection asked after the writer of %s was %s answered %v; landed: %v", c.whose, e.how, err, landed)
					if !errors.Is(err, e.want) {
						t.Errorf("a collection asked after the writer of %s was %s answered %v, want %v", c.whose, e.how, err, e.want)
					}
					if len(landed) > 0 {
						t.Errorf("a collection asked after the writer of %s was %s went on with %v", c.whose, e.how, landed)
					}
				})
			})
		}
	}
}

func TestACollectionQueuedWhenItsWriterEndsWritesNothing(t *testing.T) {
	for _, e := range ends {
		t.Run(e.how, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				w, ww := h.open()
				h.must(w.Acquire(h.ctx, func() {}))
				h.must(w.Begin(h.ctx, &recorded{}))
				for rev := int64(2); rev <= 350; rev++ {
					h.must(w.Append(h.ctx, txn(rev)))
				}
				h.must(w.Checkpoint(h.ctx, 350, &kitvapb.CheckpointHeader{Revision: 350}, nil, 0, 0))
				h.must(w.Append(h.ctx, txn(351)))
				h.must(w.Checkpoint(h.ctx, 351, &kitvapb.CheckpointHeader{Revision: 351}, nil, 0, 0))
				held := ww.on("trim", key("t/", "log", 101)+"*", hold)
				running := make(chan error, 1)
				go func() { running <- w.Collect(h.ctx) }()
				<-held.reached
				synctest.Wait()
				queued := make(chan error, 1)
				go func() { queued <- w.Collect(h.ctx) }()
				synctest.Wait()
				var mu sync.Mutex
				var late []string
				h.mem.OnLanded(func(call mem.Call) {
					if call.Op == "delete" || call.Op == "trim" {
						mu.Lock()
						late = append(late, fmt.Sprintf("%s %v %d indexes", call.Op, call.Keys, len(call.Indexes)))
						mu.Unlock()
					}
				})
				e.end(w)
				errRunning, errQueued := <-running, <-queued
				synctest.Wait()
				mu.Lock()
				landed := slices.Clone(late)
				mu.Unlock()
				t.Logf("the writer %s with a trim held: the running collection answered %v, the queued one %v; landed before the held trim was let through: %v", e.how, errRunning, errQueued, landed)
				if !errors.Is(errRunning, e.want) {
					t.Errorf("the running collection answered %v, want %v", errRunning, e.want)
				}
				if !errors.Is(errQueued, e.want) {
					t.Errorf("the queued collection answered %v, want %v", errQueued, e.want)
				}
				if len(landed) > 0 {
					t.Errorf("the queued collection went on with %v after its writer was %s", landed, e.how)
				}
			})
		})
	}
}

func TestACollectionLeavesNoGoroutineBehind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, _ := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		synctest.Wait()
		before := runtime.NumGoroutine()
		for rev := int64(2); rev <= 41; rev++ {
			h.must(w.Append(h.ctx, txn(rev)))
			h.checkpoint(w, w.Loaded(), rev)
		}
		synctest.Wait()
		after := runtime.NumGoroutine()
		t.Logf("%d goroutines before and %d after 40 collections", before, after)
		if after > before+3 {
			t.Errorf("%d goroutines more after 40 collections", after-before)
		}
	})
}

func TestEveryCallThatJoinsTheWaitingCollectionReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, ww := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		checkpoint := func(rev int64) {
			h.must(w.Append(h.ctx, txn(rev)))
			h.must(w.Checkpoint(h.ctx, w.Loaded(), &kitvapb.CheckpointHeader{Revision: rev}, nil, 0, 0))
		}
		checkpoint(2)
		checkpoint(3)
		held := ww.on("replace", "t/lock", hold, every)
		w.CollectSoon(h.ctx)
		synctest.Wait()
		var calls []chan error
		for rev := int64(4); rev <= 5; rev++ {
			checkpoint(rev)
			answered := make(chan error, 1)
			go func() { answered <- w.Collect(h.ctx) }()
			synctest.Wait()
			calls = append(calls, answered)
		}
		held.open()
		for i, answered := range calls {
			select {
			case err := <-answered:
				if err != nil {
					t.Errorf("call %d answered %v", i+1, err)
				}
			case <-time.After(time.Minute):
				t.Errorf("call %d of 2 that joined the waiting collection never returned", i+1)
			}
		}
		if floor := h.mem.LockOf("t/").Floor; floor < 4 {
			t.Errorf("the lock's floor is %d, below the checkpoint 4 before the last", floor)
		}
	})
}

func TestEveryCallThatAsksForACollectionIsAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w, _ := h.open()
		h.must(w.Acquire(h.ctx, func() {}))
		h.must(w.Begin(h.ctx, &recorded{}))
		for rev := int64(2); rev <= 3; rev++ {
			h.must(w.Append(h.ctx, txn(rev)))
			h.must(w.Checkpoint(h.ctx, w.Loaded(), &kitvapb.CheckpointHeader{Revision: rev}, nil, 0, 0))
		}
		h.must(w.Collect(h.ctx))
		for round := range 3000 {
			var calls sync.WaitGroup
			for g := range 6 {
				calls.Go(func() {
					if (round+g)%3 == 0 {
						w.CollectSoon(h.ctx)
						return
					}
					if err := w.Collect(h.ctx); err != nil {
						t.Error(err)
					}
				})
			}
			answered := make(chan struct{})
			go func() {
				calls.Wait()
				close(answered)
			}()
			select {
			case <-answered:
			case <-time.After(time.Minute):
				t.Fatalf("round %d: a call that asked for a collection was never answered", round)
			}
		}
	})
}

func TestMemoryGoesBackOnceOneMiBWentThroughIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		state := func(size int) []*mvccpb.KeyValue {
			return []*mvccpb.KeyValue{{Key: []byte("k"), Value: make([]byte, size), ModRevision: 2, CreateRevision: 2, Version: 1}}
		}
		begin := func(l *Ledger) {
			h.must(l.Acquire(h.ctx, func() {}))
			h.must(l.Begin(h.ctx, &recorded{}))
		}
		write := func(l *Ledger, size int) {
			h.must(l.Append(h.ctx, []*kitvapb.Record{{Kind: &kitvapb.Record_Txn{Txn: &kitvapb.Txn{Revision: 2, Events: []*mvccpb.Event{{Kv: state(size)[0]}}}}}}))
		}
		checkpoint := func(l *Ledger, size int) {
			h.must(l.Checkpoint(h.ctx, l.Loaded(), &kitvapb.CheckpointHeader{Revision: 2}, state(size), 0, 0))
		}
		a, _ := h.open()
		b, _ := h.open()
		c, _ := h.open()
		begin(a)
		const small, medium, large = 1 << 10, 400 << 10, 1 << 20
		for _, step := range []struct {
			name  string
			do    func()
			freed uint32
		}{
			{"a small checkpoint", func() { write(a, small); checkpoint(a, small) }, 0},
			{"a checkpoint of 1 MiB", func() { write(a, small); checkpoint(a, large) }, 1},
			{"a start from it", func() { h.must(b.Load(h.ctx, &recorded{})) }, 1},
			{"a small checkpoint once that state is gone", func() { write(a, small); checkpoint(a, small) }, 1},
			{"a small checkpoint after a small one", func() { write(a, small); checkpoint(a, small) }, 0},
			{"a checkpoint of 400 KiB", func() { write(a, small); checkpoint(a, medium) }, 0},
			{"a second one", func() { write(a, small); checkpoint(a, medium) }, 0},
			{"a third one", func() { write(a, small); checkpoint(a, medium) }, 1},
			{"a small checkpoint after 1 MiB of log", func() { write(a, large); checkpoint(a, small) }, 1},
			{"a start from 1 MiB of log", func() { write(a, large); a.Release(h.ctx); begin(c) }, 0},
			{"its first checkpoint, a small one", func() { write(c, small); checkpoint(c, small) }, 1},
		} {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			step.do()
			runtime.ReadMemStats(&after)
			if got := after.NumForcedGC - before.NumForcedGC; got != step.freed {
				t.Errorf("%s gave memory back %d times, want %d", step.name, got, step.freed)
			}
		}
	})
}
