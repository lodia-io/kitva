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
