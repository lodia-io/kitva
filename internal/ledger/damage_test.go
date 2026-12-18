package ledger

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

func objectsOf(h *harness, prefix string, at uint64) (header string, parts []string) {
	header = key(prefix, "checkpoint", at)
	for _, k := range h.list(prefix + "checkpoint/") {
		if strings.HasPrefix(k, header+".") {
			parts = append(parts, k)
		}
	}
	return header, parts
}

func twoCheckpoints(h *harness) *Ledger {
	h.t.Helper()
	a := writerWith(h, Config{PartBytes: 64})
	for rev := int64(2); rev <= 3; rev++ {
		h.must(a.Append(h.ctx, txn(rev)))
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: rev}, nil, randomKVs(8, 40, byte(rev))))
	}
	h.must(a.Collect(h.ctx))
	h.must(a.Append(h.ctx, txn(4)))
	return a
}

func sameKVs(a, b []*mvccpb.KeyValue) bool {
	return slices.EqualFunc(a, b, func(x, y *mvccpb.KeyValue) bool { return proto.Equal(x, y) })
}

func TestAStartPassesOverADamagedNewestCheckpointToTheOlderAndLosesNothing(t *testing.T) {
	for _, c := range []struct {
		name   string
		damage func(h *harness, header string, parts []string, bw *wire)
		waits  bool
	}{
		{"a sector of its header object overwritten", func(h *harness, header string, _ []string, _ *wire) {
			damage(h, header, func(b []byte) []byte {
				clear(b[len(b)/2 : min(len(b), len(b)/2+512)])
				return b
			})
		}, false},
		{"a byte of a part changed", func(h *harness, _ string, parts []string, _ *wire) {
			damage(h, parts[0], flip(func(n int) int { return n / 2 }))
		}, false},
		{"a part gone", func(h *harness, _ string, parts []string, _ *wire) {
			h.must(h.mem.Delete(h.ctx, parts[0]))
		}, false},
		{"a part whose read always fails", func(_ *harness, _ string, parts []string, bw *wire) {
			bw.on("get", parts[0], fail, every)
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				twoCheckpoints(h)
				b, bw := h.open()
				header, parts := objectsOf(h, "t/", 3)
				if len(parts) < 2 {
					t.Fatalf("the newest checkpoint has the parts %v", parts)
				}
				c.damage(h, header, parts, bw)
				state := &recorded{}
				began := time.Now()
				h.must(b.Load(h.ctx, state))
				if state.restored != 2 || !slices.Equal(state.replayed, []int64{3, 4}) || !sameKVs(state.kvs, randomKVs(8, 40, 2)) {
					t.Errorf("the start holds %v and %d keys, want checkpoint 2 and its 8 keys, then 3 and 4 replayed", state, len(state.kvs))
				}
				if took, patience := time.Since(began), b.patience(); c.waits != (took >= patience) || took > patience+2*time.Second {
					t.Errorf("the start took %v, with a patience of %v", took, patience)
				}
			})
		})
	}
}

func TestAStartWhoseFirstCheckpointIsDamagedStartsFromWhereItsLogBegins(t *testing.T) {
	t.Run("a log of its own", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			defer h.close()
			a := writerWith(h, Config{PartBytes: 64})
			h.must(a.Append(h.ctx, txn(2)))
			h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, randomKVs(8, 40, 2)))
			h.must(a.Collect(h.ctx))
			h.must(a.Append(h.ctx, txn(3)))
			damage(h, key("t/", "checkpoint", 2), flip(func(n int) int { return n / 2 }))
			b, _ := h.open()
			state := &recorded{}
			h.must(b.Load(h.ctx, state))
			if state.restores != 0 || !slices.Equal(state.replayed, []int64{2, 3}) {
				t.Errorf("the start holds %v, want no checkpoint and 2 and 3 replayed", state)
			}
		})
	})
	t.Run("a branch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			defer h.close()
			w, _ := h.sourceWithAPin()
			h.must(w.Collect(h.ctx))
			x, _ := h.openAt("x/")
			h.must(x.Load(h.ctx, &recorded{}))
			h.must(x.Acquire(h.ctx, func() {}))
			h.must(x.Begin(h.ctx, &recorded{}))
			h.must(x.Append(h.ctx, txn(10)))
			h.must(x.Checkpoint(h.ctx, x.Cut(), &kitvapb.CheckpointHeader{Revision: 10}, nil, randomKVs(8, 40, 10)))
			h.must(x.Collect(h.ctx))
			h.must(x.Append(h.ctx, txn(11)))
			header, _ := objectsOf(h, "x/", x.Loaded()-1)
			damage(h, header, flip(func(n int) int { return n / 2 }))
			y, _ := h.openAt("x/")
			state := &recorded{}
			h.must(y.Load(h.ctx, state))
			if state.restored != 2 || !slices.Equal(state.replayed, []int64{10, 11}) {
				t.Errorf("the start holds %v, want its source's checkpoint 2, then 10 and 11 replayed", state)
			}
		})
	})
}

func TestANodeThatWaitsWhileEveryCheckpointAtOrAboveTheFloorIsDamagedTakesAReleasedLockAndEndsWithTheError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 64})
		h.wires[len(h.wires)-1].on("delete", "t/checkpoint/*", fail, every)
		for rev := int64(2); rev <= 5; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
			h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: rev}, nil, randomKVs(8, 40, byte(rev))))
			_ = a.Collect(h.ctx)
		}
		if floor := h.mem.LockOf("t/").Floor; floor != 4 || !slices.Contains(h.list("t/checkpoint/"), key("t/", "checkpoint", 3)) {
			t.Fatalf("the lock's floor is %d with the checkpoints %v, want 4 with 2 and 3 still there", floor, h.list("t/checkpoint/"))
		}
		for _, at := range []uint64{4, 5} {
			damage(h, key("t/", "checkpoint", at), flip(func(n int) int { return n / 2 }))
		}
		b, bw := h.open()
		state := &recorded{}
		taken := h.acquire(b, state)
		time.Sleep(time.Second)
		a.Release(h.ctx)
		select {
		case err := <-taken:
			h.must(err)
		case <-time.After(time.Minute):
			t.Fatalf("the node that waits has not taken the released lock; it holds %v", state)
		}
		if err := b.Begin(h.ctx, state); !errors.Is(err, errDamaged) || state.restores != 0 {
			t.Errorf("Begin answered %v and the state is %v, want the damage and no restore", err, state)
		}
		if gets := len(bw.sent("get", key("t/", "checkpoint", 5))); gets != 1 {
			t.Errorf("the damaged checkpoint 5 was read %d times, want once", gets)
		}
	})
}

func TestAnOutageOfTheJournalEndsNoStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		twoCheckpoints(h).Release(h.ctx)
		b, bw := h.open()
		bw.on("get", "t/checkpoint/*", fail, every)
		h.must(b.Acquire(h.ctx, func() {}))
		state := &recorded{}
		began := make(chan error, 1)
		go func() { began <- b.Begin(h.ctx, state) }()
		time.Sleep(3 * b.patience())
		bw.heal()
		h.must(<-began)
		if state.restored != 3 || !slices.Equal(state.replayed, []int64{4}) {
			t.Errorf("the start holds %v, want checkpoint 3 and 4 replayed", state)
		}
	})
}

func TestAWriterKeepsItsLastGoodCheckpointUntilTwoGoodOnesFollowIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := twoCheckpoints(h)
		damage(h, key("t/", "checkpoint", 3), flip(func(n int) int { return n / 2 }))
		a.Release(h.ctx)
		b := writerWith(h, Config{})
		good := key("t/", "checkpoint", 2)
		for i, rev := range []int64{5, 6} {
			h.must(b.Append(h.ctx, txn(rev)))
			h.checkpoint(b, b.Cut(), rev)
			if kept := slices.Contains(h.list("t/checkpoint/"), good); kept != (i == 0) {
				t.Errorf("after %d good checkpoints followed it, checkpoint 2 is kept: %v", i+1, kept)
			}
		}
	})
}

func TestAnUnknownFormatEndsTheStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		twoCheckpoints(h)
		damage(h, key("t/", "checkpoint", 3), recount(t, func(c *kitvapb.CheckpointHeader) { c.Format = 2 }))
		b, _ := h.open()
		state := &recorded{}
		if err := b.Load(h.ctx, state); !errors.Is(err, errFormat) || state.restores != 0 {
			t.Errorf("the start answered %v and holds %v, want the unknown format and no restore", err, state)
		}
	})
}

type refusing struct {
	journal.Journal
	mu  sync.Mutex
	src *rand.Rand
}

func (r *refusing) Get(ctx context.Context, key string) ([]byte, string, error) {
	if strings.Contains(key, "checkpoint/") {
		r.mu.Lock()
		refused := r.src.IntN(7) > 0
		r.mu.Unlock()
		if refused {
			return nil, "", errCut
		}
	}
	return r.Journal.Get(ctx, key)
}

func TestAStartOfManyObjectsAtAJournalThatRefusesMostReadsEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 1})
		for rev := int64(2); rev <= 3; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
			h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: rev}, nil, randomKVs(171, 40, byte(rev))))
		}
		h.must(a.Collect(h.ctx))
		a.Release(h.ctx)
		if _, parts := objectsOf(h, "t/", 3); len(parts) != 170 {
			t.Fatalf("the newest checkpoint has %d parts, want 170", len(parts))
		}
		b, err := Open(h.ctx, Config{Journal: &refusing{Journal: h.mem, src: rand.New(rand.NewChaCha8([32]byte{7}))}, Prefix: "t/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: h.log})
		h.must(err)
		h.ledgers = append(h.ledgers, b)
		h.must(b.Acquire(h.ctx, func() {}))
		state := &recorded{}
		began := make(chan error, 1)
		go func() { began <- b.Begin(h.ctx, state) }()
		select {
		case err := <-began:
			h.must(err)
		case <-time.After(6 * time.Hour):
			t.Fatal("the start has not ended after six hours")
		}
		if state.restores != 1 || len(state.kvs) != 171 || !state.has(3) {
			t.Errorf("the start holds %v and %d keys, want a checkpoint of 171 keys and 3", state, len(state.kvs))
		}
	})
}

func TestABranchUnderItsSourcesCheckpointsIsSeenByNoneOfTheSourcesStartCollectionAndFork(t *testing.T) {
	for _, nested := range []string{"t/checkpoint/x/", "t/checkpoint/"} {
		t.Run(nested, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				seen := func(w *wire) []string {
					var keys []string
					for _, k := range []string{nested + "lock", nested + "root", nested + "checkpoint/*"} {
						for _, s := range w.sent("get", k) {
							keys = append(keys, s.key)
						}
					}
					return keys
				}
				a := writerWith(h, Config{})
				h.must(a.Append(h.ctx, txn(2)))
				h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, nil))
				h.must(a.Append(h.ctx, txn(3)))
				_, err := Fork(h.ctx, h.mem, "t/", nested)
				h.must(err)
				x, _ := h.openAt(nested)
				h.must(x.Load(h.ctx, &recorded{}))
				h.must(x.Acquire(h.ctx, func() {}))
				h.must(x.Begin(h.ctx, &recorded{}))
				h.must(x.Append(h.ctx, txn(99)))
				h.must(x.Checkpoint(h.ctx, x.Cut(), &kitvapb.CheckpointHeader{Revision: 99}, nil, nil))
				branch := h.list(nested + "checkpoint/")
				for rev := int64(4); rev <= 9; rev++ {
					h.must(a.Append(h.ctx, txn(rev)))
					h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: rev}, nil, nil))
					h.must(a.Collect(h.ctx))
				}
				_, _, lockErr := h.mem.Get(h.ctx, nested+"lock")
				_, _, rootErr := h.mem.Get(h.ctx, nested+"root")
				if got := h.list(nested + "checkpoint/"); len(branch) == 0 || !slices.Equal(got, branch) || lockErr != nil || rootErr != nil {
					t.Errorf("the source's collections at floor %d left the branch's checkpoints %v of %v, its lock (%v) and its root (%v)", h.mem.LockOf("t/").Floor, got, branch, lockErr, rootErr)
				}
				fw := &wire{Journal: h.mem, t: t}
				root, err := Fork(h.ctx, fw, "t/", "y/")
				h.must(err)
				if root.Checkpoint != a.Loaded() || len(seen(fw)) > 0 {
					t.Errorf("a fork of the source took checkpoint %d, want its own newest, %d, and read the branch's %v", root.Checkpoint, a.Loaded(), seen(fw))
				}
				for _, c := range []struct {
					prefix string
					want   int64
				}{{"t/", 9}, {nested, 99}} {
					l, lw := h.openAt(c.prefix)
					state := &recorded{}
					h.must(l.Load(h.ctx, state))
					if state.restored != c.want || l.Loaded() == 0 || c.prefix == "t/" && len(seen(lw)) > 0 {
						t.Errorf("a start of %s holds %v and read %v, want its own checkpoint of revision %d", c.prefix, state, seen(lw), c.want)
					}
				}
				h.must(x.Append(h.ctx, txn(100)))
				h.must(a.Append(h.ctx, txn(10)))
			})
		})
	}
}

func TestABranchWhoseSourceIsUnderItsCheckpointsTakesNoneOfTheSourcesAsItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		const source = "x/checkpoint/p/"
		p, _ := h.openAt(source)
		h.must(p.Acquire(h.ctx, func() {}))
		h.must(p.Begin(h.ctx, &recorded{}))
		h.must(p.Append(h.ctx, txn(2)))
		h.must(p.Checkpoint(h.ctx, p.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, nil))
		h.must(p.Append(h.ctx, txn(3)))
		_, err := Fork(h.ctx, h.mem, source, "x/")
		h.must(err)
		x, _ := h.openAt("x/")
		h.must(x.Load(h.ctx, &recorded{}))
		h.must(x.Acquire(h.ctx, func() {}))
		h.must(x.Begin(h.ctx, &recorded{}))
		h.must(x.Append(h.ctx, txn(10)))
		h.checkpoint(x, x.Cut(), 10)
		if pins, floor := h.list(source+"pins/"), h.mem.LockOf("x/").Floor; len(pins) != 1 || floor != 0 {
			t.Errorf("after the branch's first checkpoint its source holds the pins %v and the branch's lock the floor %d, want the branch's pin and no floor", pins, floor)
		}
	})
}

func TestAProcesssFirstStartRestoresBelowTheFloorAndTheNextReadOfTheLockRestoresAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 64})
		h.wires[len(h.wires)-1].on("delete", "t/checkpoint/*", fail, every)
		for rev := int64(2); rev <= 5; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
			h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: rev}, nil, randomKVs(8, 40, byte(rev))))
			_ = a.Collect(h.ctx)
		}
		for _, at := range []uint64{4, 5} {
			damage(h, key("t/", "checkpoint", at), flip(func(n int) int { return n / 2 }))
		}
		b, _ := h.open()
		state := &recorded{}
		h.must(b.Load(h.ctx, state))
		if floor := h.mem.LockOf("t/").Floor; floor != 4 || state.restored != 3 {
			t.Fatalf("the first start holds %v with the lock's floor at %d, want checkpoint 3 below the floor 4", state, floor)
		}
		taken := h.acquire(b, state)
		time.Sleep(time.Second)
		state.mu.Lock()
		restores := state.restores
		state.mu.Unlock()
		if state.has(2) || restores != 2 {
			t.Errorf("after a second of reads of the lock the node holds %v, want the state it restored dropped once", state)
		}
		a.Release(h.ctx)
		select {
		case err := <-taken:
			h.must(err)
		case <-time.After(time.Minute):
			t.Fatalf("the node that waits has not taken the released lock; it holds %v", state)
		}
		if err := b.Begin(h.ctx, state); !errors.Is(err, errDamaged) {
			t.Errorf("Begin answered %v and the state is %v, want the damage of every checkpoint at or above the floor", err, state)
		}
	})
}
