package ledger

import (
	"testing"
	"testing/synctest"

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
		inBucket := h.mem.lockOf("t/").Floor
		t.Logf("the collection: %v; the floor the writer counts on %d, the bucket's %d; log %v", err, mine, inBucket, h.list("t/log/"))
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
