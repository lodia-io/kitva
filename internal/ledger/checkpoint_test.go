package ledger

import (
	"context"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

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
		segments, _ := h.mem.List(context.Background(), "t/log/", "")
		t.Logf("B holds the log from %v; A's index is 3", segments)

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
		aw.on("create", key("t/", "log", 3), strand, meanwhile(func() {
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
		aw.on("create", key("t/", "log", 3), strand, meanwhile(func() {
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
