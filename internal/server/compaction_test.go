package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/ledger"
)

type held struct {
	armed   atomic.Bool
	reached chan struct{}
	release chan struct{}
	done    chan struct{}
}

func holdAppends(t *testing.T, n *testNode) *held {
	t.Helper()
	h := &held{reached: make(chan struct{}), release: make(chan struct{}), done: make(chan struct{})}
	t.Cleanup(func() { close(h.done) })
	n.gate.mu.Lock()
	n.gate.onCall = func(_ int, op, key string) {
		if op != "append" || !strings.HasPrefix(key, "t/log/") || !h.armed.Load() {
			return
		}
		select {
		case h.reached <- struct{}{}:
		case <-h.done:
			return
		}
		select {
		case <-h.release:
		case <-h.done:
		}
	}
	n.gate.mu.Unlock()
	return h
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func async(f func() error) <-chan error {
	out := make(chan error, 1)
	go func() { out <- f() }()
	return out
}

func compactAsync(c *clientv3.Client, rev int64) <-chan error {
	return async(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := c.Compact(ctx, rev)
		return err
	})
}

func putAsync(c *clientv3.Client, key, value string) <-chan error {
	return async(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := c.Put(ctx, key, value)
		return err
	})
}

func putN(t *testing.T, c *clientv3.Client, key string, n int) int64 {
	t.Helper()
	var rev int64
	for i := range n {
		got, err := c.Put(short(t), key, fmt.Sprint(i))
		if err != nil {
			t.Fatal(err)
		}
		rev = got.Header.Revision
	}
	return rev
}

func valueAt(t *testing.T, c *clientv3.Client, key string, rev int64) (string, error) {
	t.Helper()
	got, err := c.Get(short(t), key, clientv3.WithRev(rev))
	if err != nil {
		return "", err
	}
	if len(got.Kvs) == 0 {
		return "", nil
	}
	return string(got.Kvs[0].Value), nil
}

func mustBeCompacted(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("%s: %v, want %v", what, err, rpctypes.ErrCompacted)
	}
}

func watchCancelledAt(t *testing.T, c *clientv3.Client, from int64) int64 {
	t.Helper()
	resp, ok := <-c.Watch(short(t), "k", clientv3.WithRev(from))
	if !ok || !resp.Canceled || !errors.Is(resp.Err(), rpctypes.ErrCompacted) {
		t.Fatalf("a watch from %d: %+v %v", from, resp, resp.Err())
	}
	return resp.CompactRevision
}

func watchedRevisions(t *testing.T, c *clientv3.Client, from, until int64) []int64 {
	t.Helper()
	var revs []int64
	for resp := range c.Watch(short(t), "k", clientv3.WithRev(from)) {
		if resp.Err() != nil {
			t.Fatalf("a watch from %d after %v: %v", from, revs, resp.Err())
		}
		for _, ev := range resp.Events {
			revs = append(revs, ev.Kv.ModRevision)
		}
		if len(revs) > 0 && revs[len(revs)-1] >= until {
			return revs
		}
	}
	t.Fatalf("a watch from %d ended after %v", from, revs)
	return nil
}

func killAndWait(t *testing.T, n *testNode) {
	t.Helper()
	n.Kill()
	select {
	case err := <-n.done:
		t.Logf("the killed node ended with %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the killed node does not end")
	}
}

func checkpointNow(t *testing.T, n *testNode) {
	t.Helper()
	for n.Checkpoint(short(t)) != nil {
		time.Sleep(10 * time.Millisecond)
	}
}

func TestACompactionAheadOfWhatIsVisibleHidesNoKey(t *testing.T) {
	n := newNode(t, testBucket(t), "t/", nil)
	n.gate.onCall = func(_ int, op, _ string) {
		if op == "append" {
			time.Sleep(time.Millisecond)
		}
	}
	n.serve(t)
	n.waitServing(t)
	c := n.client
	if _, err := c.Put(short(t), "a", "0"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var reads, missing, accepted atomic.Int64
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				_, _ = c.Put(ctx, "a", fmt.Sprint(i))
			}
		})
	}
	for range 6 {
		wg.Go(func() {
			for ctx.Err() == nil {
				got, err := c.Get(ctx, "a")
				if err != nil {
					continue
				}
				reads.Add(1)
				if len(got.Kvs) == 0 {
					missing.Add(1)
				}
			}
		})
	}
	wg.Go(func() {
		for ctx.Err() == nil {
			got, err := c.Get(ctx, "a")
			if err != nil {
				continue
			}
			if _, err := c.Compact(ctx, got.Header.Revision+1+rand.Int64N(5)); err == nil {
				accepted.Add(1)
			}
		}
	})
	wg.Wait()
	t.Logf("%d reads, %d compactions accepted", reads.Load(), accepted.Load())
	if missing.Load() != 0 {
		t.Fatalf("%d of %d reads found no key a, which every write puts", missing.Load(), reads.Load())
	}
	if reads.Load() < 1000 || accepted.Load() < 10 {
		t.Fatalf("too little ran: %d reads, %d compactions accepted", reads.Load(), accepted.Load())
	}
}

func TestACompactionTakesEffectWhenItsBatchIsDurable(t *testing.T) {
	n := newNode(t, testBucket(t), "t/", nil)
	h := holdAppends(t, n)
	n.serve(t)
	n.waitServing(t)
	c := n.client
	if _, err := c.Put(short(t), "a", "old"); err != nil {
		t.Fatal(err)
	}
	h.armed.Store(true)
	first := putAsync(c, "b", "v")
	<-h.reached
	overwrite := putAsync(c, "a", "new")
	eventually(t, "the overwrite queued", func() bool { return len(n.proposals) == 1 })
	compact := compactAsync(c, 4)
	eventually(t, "the compaction queued", func() bool { return len(n.proposals) == 2 })
	h.release <- struct{}{}
	<-h.reached

	got, err := c.Get(short(t), "a")
	if err != nil || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "old" || got.Header.Revision != 3 {
		t.Fatalf("a read while the batch of the overwrite and Compact(4) is written: %v %v", got, err)
	}
	if v, err := valueAt(t, c, "a", 3); err != nil || v != "old" {
		t.Fatalf("a read at 3 while Compact(4) is written: %q %v", v, err)
	}

	h.armed.Store(false)
	h.release <- struct{}{}
	for _, done := range []<-chan error{first, overwrite, compact} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	_, err = valueAt(t, c, "a", 3)
	mustBeCompacted(t, "a read at 3 once Compact(4) has answered", err)
	if v, err := valueAt(t, c, "a", 4); err != nil || v != "new" {
		t.Fatalf("a read at 4: %q %v", v, err)
	}
}

func TestACompactionIsInEffectOnceItHasAnswered(t *testing.T) {
	n := newNode(t, testBucket(t), "t/", nil)
	h := holdAppends(t, n)
	n.serve(t)
	n.waitServing(t)
	c := n.client
	if _, err := c.Put(short(t), "a", "old"); err != nil {
		t.Fatal(err)
	}
	h.armed.Store(true)
	first := putAsync(c, "b", "v")
	<-h.reached
	overwrite := putAsync(c, "a", "new")
	eventually(t, "the overwrite queued", func() bool { return len(n.proposals) == 1 })
	var answered atomic.Bool
	compact := async(func() error {
		err := <-compactAsync(c, 4)
		answered.Store(true)
		return err
	})
	eventually(t, "the compaction queued", func() bool { return len(n.proposals) == 2 })
	h.armed.Store(false)

	seen := make(chan error, 1)
	spinning := make(chan struct{})
	go func() {
		close(spinning)
		for {
			n.mu.RLock()
			if n.visible >= 4 {
				deadline := time.Now().Add(5 * time.Second)
				for !answered.Load() && time.Now().Before(deadline) {
					runtime.Gosched()
				}
				if !answered.Load() {
					seen <- errors.New("Compact(4) did not answer")
				} else {
					seen <- rpctypes.Error(n.kv.CheckRev(3, n.visible))
				}
				n.mu.RUnlock()
				return
			}
			n.mu.RUnlock()
		}
	}()
	<-spinning
	h.release <- struct{}{}
	mustBeCompacted(t, "a read at 3 made once Compact(4) had answered", <-seen)
	for _, done := range []<-chan error{first, overwrite, compact} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestASecondCompactInABatchIsCheckedAgainstTheFirst(t *testing.T) {
	n := newNode(t, testBucket(t), "t/", nil)
	h := holdAppends(t, n)
	n.serve(t)
	n.waitServing(t)
	c := n.client
	putN(t, c, "a", 3)
	h.armed.Store(true)
	first := putAsync(c, "b", "v")
	<-h.reached
	var compacts []<-chan error
	for i, rev := range []int64{4, 4, 3} {
		compacts = append(compacts, compactAsync(c, rev))
		eventually(t, fmt.Sprintf("Compact(%d) queued", rev), func() bool { return len(n.proposals) == i+1 })
	}
	h.armed.Store(false)
	h.release <- struct{}{}
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-compacts[0]; err != nil {
		t.Fatalf("the first Compact(4): %v", err)
	}
	mustBeCompacted(t, "a second Compact(4) in the same batch", <-compacts[1])
	mustBeCompacted(t, "a Compact(3) after Compact(4) in the same batch", <-compacts[2])
	if _, err := c.Compact(short(t), 4); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("Compact(4) once the batch is written: %v", err)
	}
}

func TestACompactionOutlivesAKill(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	putN(t, a.client, "k", 10)
	if _, err := a.client.Compact(short(t), 6); err != nil {
		t.Fatal(err)
	}
	_, err := valueAt(t, a.client, "k", 3)
	mustBeCompacted(t, "a read at 3 before the kill", err)
	killAndWait(t, a)

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	_, err = valueAt(t, b.client, "k", 3)
	mustBeCompacted(t, "a read at 3 after the start", err)
	if v, err := valueAt(t, b.client, "k", 6); err != nil || v != "4" {
		t.Fatalf("a read at 6 after the start: %q %v", v, err)
	}
	_, err = b.client.Compact(short(t), 4)
	mustBeCompacted(t, "Compact(4) after the start", err)
	_, err = b.client.Compact(short(t), 6)
	mustBeCompacted(t, "Compact(6) after the start", err)
	if got := watchCancelledAt(t, b.client, 5); got != 6 {
		t.Fatalf("a watch from 5 was cancelled at %d, want 6", got)
	}
	if _, err := b.client.Compact(short(t), 7); err != nil {
		t.Fatalf("Compact(7) after the start: %v", err)
	}
}

func TestACompactionOutlivesACheckpoint(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	putN(t, a.client, "k", 10)
	if _, err := a.client.Compact(short(t), 2); err != nil {
		t.Fatal(err)
	}
	checkpointNow(t, a)
	killAndWait(t, a)

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	_, err := b.client.Compact(short(t), 2)
	mustBeCompacted(t, "Compact(2) after a start from the checkpoint", err)
	if _, err := b.client.Compact(short(t), 4); err != nil {
		t.Fatalf("Compact(4) after a start from a checkpoint at 11 with 2 compacted: %v", err)
	}
	_, err = valueAt(t, b.client, "k", 5)
	mustBeCompacted(t, "a read at 5 below the restored checkpoint", err)
	if v, err := valueAt(t, b.client, "k", 11); err != nil || v != "9" {
		t.Fatalf("a read at the checkpoint's revision: %q %v", v, err)
	}
	if got := watchCancelledAt(t, b.client, 5); got != 11 {
		t.Fatalf("a watch from 5 was cancelled at %d, want 11", got)
	}
}

func TestTheCompactedRevisionAndTheOldestHeldAnswerApartAcrossStarts(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	putN(t, a.client, "k", 10)
	if _, err := a.client.Compact(short(t), 3); err != nil {
		t.Fatal(err)
	}
	checkpointNow(t, a)
	putN(t, a.client, "k", 3)
	killAndWait(t, a)

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	for _, rev := range []int64{2, 3} {
		_, err := b.client.Compact(short(t), rev)
		mustBeCompacted(t, fmt.Sprintf("Compact(%d) with 3 compacted and 11 restored", rev), err)
	}
	for _, rev := range []int64{2, 5, 10} {
		_, err := valueAt(t, b.client, "k", rev)
		mustBeCompacted(t, fmt.Sprintf("a read at %d with 3 compacted and 11 restored", rev), err)
	}
	for rev, want := range map[int64]string{11: "9", 13: "1"} {
		if v, err := valueAt(t, b.client, "k", rev); err != nil || v != want {
			t.Fatalf("a read at %d: %q %v, want %q", rev, v, err, want)
		}
	}
	for _, from := range []int64{3, 5, 11} {
		if got := watchCancelledAt(t, b.client, from); got != 11 {
			t.Fatalf("a watch from %d was cancelled at %d, want 11", from, got)
		}
	}
	if got := watchedRevisions(t, b.client, 12, 14); fmt.Sprint(got) != "[12 13 14]" {
		t.Fatalf("a watch from 12: %v", got)
	}
	checkpointNow(t, b)
	killAndWait(t, b)

	c := startNode(t, mem, "t/", nil)
	c.waitServing(t)
	if _, err := c.client.Compact(short(t), 4); err != nil {
		t.Fatalf("Compact(4) with 3 compacted and 14 restored: %v", err)
	}
	_, err := c.client.Compact(short(t), 4)
	mustBeCompacted(t, "Compact(4) again", err)
	_, err = valueAt(t, c.client, "k", 5)
	mustBeCompacted(t, "a read at 5 with 4 compacted and 14 restored", err)
	if got := watchCancelledAt(t, c.client, 5); got != 14 {
		t.Fatalf("a watch from 5 with 4 compacted and 14 restored was cancelled at %d, want 14", got)
	}
	if _, err := c.client.Compact(short(t), 12); err != nil {
		t.Fatalf("Compact(12) with 4 compacted and 14 restored: %v", err)
	}
	putN(t, c.client, "k", 1)
	if _, err := c.client.Compact(short(t), 15); err != nil {
		t.Fatalf("Compact(15) at the head: %v", err)
	}
	_, err = valueAt(t, c.client, "k", 14)
	mustBeCompacted(t, "a read at 14 with 15 compacted", err)
	if got := watchCancelledAt(t, c.client, 14); got != 15 {
		t.Fatalf("a watch from 14 with 15 compacted was cancelled at %d, want 15", got)
	}
	killAndWait(t, c)

	d := startNode(t, mem, "t/", nil)
	d.waitServing(t)
	for _, rev := range []int64{12, 15} {
		_, err := d.client.Compact(short(t), rev)
		mustBeCompacted(t, fmt.Sprintf("Compact(%d) after a start that replayed Compact(15)", rev), err)
	}
	_, err = valueAt(t, d.client, "k", 14)
	mustBeCompacted(t, "a read at 14 after a start that replayed Compact(15)", err)
	if v, err := valueAt(t, d.client, "k", 15); err != nil || v != "0" {
		t.Fatalf("a read at 15: %q %v", v, err)
	}
	if got := watchCancelledAt(t, d.client, 15); got != 15 {
		t.Fatalf("a watch from 15 after a start that replayed Compact(15) was cancelled at %d, want 15", got)
	}
	putN(t, d.client, "k", 1)
	if _, err := d.client.Compact(short(t), 16); err != nil {
		t.Fatalf("Compact(16): %v", err)
	}
}

func TestAReplayNeverLowersTheCompactedRevision(t *testing.T) {
	s := New(Config{Log: testLog()})
	compaction := func(rev int64) *kitvapb.Segment {
		return &kitvapb.Segment{Records: []*kitvapb.Record{{Kind: &kitvapb.Record_Compaction{Compaction: &kitvapb.Compaction{Revision: rev}}}}}
	}
	s.Restore(&kitvapb.CheckpointHeader{Revision: 12, CompactRevision: 10}, nil)
	s.Replay(compaction(5))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = s.Run(ctx) }()
	k := &kvServer{Server: s}
	for _, rev := range []int64{5, 8, 10} {
		_, err := k.Compact(ctx, &pb.CompactionRequest{Revision: rev})
		mustBeCompacted(t, fmt.Sprintf("Compact(%d) after a replay of Compact(5) over a checkpoint compacted at 10", rev), rpctypes.Error(err))
	}
	if _, err := k.Compact(ctx, &pb.CompactionRequest{Revision: 11}); err != nil {
		t.Fatalf("Compact(11): %v", err)
	}
	s.Replay(compaction(7))
	s.mu.RLock()
	compacted := s.kv.CompactRev()
	s.mu.RUnlock()
	if compacted != 11 {
		t.Fatalf("a replay of Compact(7) after Compact(11) left %d compacted", compacted)
	}
}

func TestAReplayedCompactionBelowTheRestoredRevisionRaisesTheCompactedRevision(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	putN(t, a.client, "k", 10)
	checkpointNow(t, a)
	if _, err := a.client.Compact(short(t), 5); err != nil {
		t.Fatal(err)
	}
	killAndWait(t, a)

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	for _, rev := range []int64{3, 5} {
		_, err := b.client.Compact(short(t), rev)
		mustBeCompacted(t, fmt.Sprintf("Compact(%d) after a start that replayed Compact(5) over a checkpoint at 11", rev), err)
	}
	if _, err := b.client.Compact(short(t), 6); err != nil {
		t.Fatalf("Compact(6): %v", err)
	}
}

func TestAStandbyFollowsACompaction(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	b := startNode(t, mem, "t/", nil)
	putN(t, a.client, "k", 10)
	if _, err := a.client.Compact(short(t), 6); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the standby following the writer", func() bool { return b.Ledger.Loaded() >= a.Ledger.Loaded() })
	for name, n := range map[string]*testNode{"writer": a, "standby": b} {
		n.mu.RLock()
		compacted, oldest := n.kv.CompactRev(), int64(0)
		if len(n.history) > 0 {
			oldest = n.history[0].rev
		}
		n.mu.RUnlock()
		if compacted != 6 || oldest != 7 {
			t.Fatalf("the %s has compacted at %d and its history starts at %d", name, compacted, oldest)
		}
	}

	killAndWait(t, a)
	b.waitServing(t)
	_, err := valueAt(t, b.client, "k", 5)
	mustBeCompacted(t, "a read at 5 on the standby that took over", err)
	_, err = b.client.Compact(short(t), 6)
	mustBeCompacted(t, "Compact(6) on the standby that took over", err)
	if got := watchCancelledAt(t, b.client, 6); got != 6 {
		t.Fatalf("a watch from 6 on the standby that took over was cancelled at %d, want 6", got)
	}
	if got := watchedRevisions(t, b.client, 7, 11); fmt.Sprint(got) != "[7 8 9 10 11]" {
		t.Fatalf("a watch from 7 on the standby that took over: %v", got)
	}
}

func TestABranchInheritsItsSourcesCompactions(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	putN(t, a.client, "k", 10)
	if _, err := a.client.Compact(short(t), 4); err != nil {
		t.Fatal(err)
	}
	checkpointNow(t, a)
	putN(t, a.client, "k", 5)
	if _, err := a.client.Compact(short(t), 14); err != nil {
		t.Fatal(err)
	}
	putN(t, a.client, "k", 2)
	root, err := ledger.Fork(t.Context(), mem, "t/", "x/")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.client.Compact(short(t), 16); err != nil {
		t.Fatal(err)
	}

	x := startNode(t, mem, "x/", nil)
	x.waitServing(t)
	if root.Checkpoint == 0 {
		t.Fatalf("the branch's root: %v", root)
	}
	_, err = x.client.Compact(short(t), 14)
	mustBeCompacted(t, "Compact(14) on the branch", err)
	_, err = valueAt(t, x.client, "k", 13)
	mustBeCompacted(t, "a read at 13 on the branch", err)
	if v, err := valueAt(t, x.client, "k", 15); err != nil || v != "3" {
		t.Fatalf("a read at 15 on the branch, which its source compacted after the fork: %q %v", v, err)
	}
	if _, err := x.client.Compact(short(t), 16); err != nil {
		t.Fatalf("Compact(16) on the branch: %v", err)
	}
}

func TestATxnsRangeBelowTheOldestHeldIsRefusedAsCompacted(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	putN(t, a.client, "k", 10)
	if _, err := a.client.Compact(short(t), 3); err != nil {
		t.Fatal(err)
	}
	checkpointNow(t, a)
	killAndWait(t, a)

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	resp, err := b.client.Txn(short(t)).Then(clientv3.OpGet("k", clientv3.WithRev(5))).Commit()
	if err == nil {
		t.Fatalf("a Txn's Range at 5 with 3 compacted and 11 restored was served: %v", resp.Responses[0].GetResponseRange().Kvs)
	}
	mustBeCompacted(t, "a Txn's Range at 5 with 3 compacted and 11 restored", err)
}

func TestAStandbyTrimsACompactionBatchedAfterItsWrites(t *testing.T) {
	mem := testBucket(t)
	a := newNode(t, mem, "t/", nil)
	h := holdAppends(t, a)
	a.serve(t)
	a.waitServing(t)
	b := startNode(t, mem, "t/", nil)
	putN(t, a.client, "k", 3)
	h.armed.Store(true)
	first := putAsync(a.client, "x", "v")
	<-h.reached
	six := putAsync(a.client, "k", "a")
	eventually(t, "6 queued", func() bool { return len(a.proposals) == 1 })
	seven := putAsync(a.client, "k", "b")
	eventually(t, "7 queued", func() bool { return len(a.proposals) == 2 })
	compact := compactAsync(a.client, 7)
	eventually(t, "Compact(7) queued", func() bool { return len(a.proposals) == 3 })
	h.armed.Store(false)
	h.release <- struct{}{}
	for _, done := range []<-chan error{first, six, seven, compact} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the standby following the writer", func() bool { return b.Ledger.Loaded() >= a.Ledger.Loaded() })
	for name, n := range map[string]*testNode{"writer": a, "standby": b} {
		n.mu.RLock()
		compacted, held := n.kv.CompactRev(), len(n.history)
		n.mu.RUnlock()
		if compacted != 7 || held != 0 {
			t.Errorf("the %s has compacted at %d and holds %d history entries", name, compacted, held)
		}
	}
}

func TestATxnsRangeBelowTheCompactedRevisionIsRefused(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	putN(t, n.client, "k", 10)
	if _, err := n.client.Compact(short(t), 6); err != nil {
		t.Fatal(err)
	}
	resp, err := n.client.Txn(short(t)).Then(clientv3.OpGet("k", clientv3.WithRev(3))).Commit()
	if err == nil {
		t.Fatalf("a Txn's Range at 3 with 6 compacted was served: %v", resp.Responses[0].GetResponseRange().Kvs)
	}
	mustBeCompacted(t, "a Txn's Range at 3 with 6 compacted", err)
}

func TestTwoCompactionsAcceptedInOneBatchBothTakeEffect(t *testing.T) {
	mem := testBucket(t)
	n := newNode(t, mem, "t/", nil)
	h := holdAppends(t, n)
	n.serve(t)
	n.waitServing(t)
	c := n.client
	putN(t, c, "a", 5)
	h.armed.Store(true)
	first := putAsync(c, "b", "v")
	<-h.reached
	var compacts []<-chan error
	for i, rev := range []int64{3, 5} {
		compacts = append(compacts, compactAsync(c, rev))
		eventually(t, fmt.Sprintf("Compact(%d) queued", rev), func() bool { return len(n.proposals) == i+1 })
	}
	h.armed.Store(false)
	h.release <- struct{}{}
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	for _, done := range compacts {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	_, err := valueAt(t, c, "a", 4)
	mustBeCompacted(t, "a read at 4 once Compact(3) and Compact(5) of one batch answered", err)
	_, err = c.Compact(short(t), 4)
	mustBeCompacted(t, "Compact(4) once Compact(5) answered", err)
	killAndWait(t, n)

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	_, err = valueAt(t, b.client, "a", 4)
	mustBeCompacted(t, "a read at 4 after the start", err)
	_, err = b.client.Compact(short(t), 5)
	mustBeCompacted(t, "Compact(5) after the start", err)
}

func TestACompactAnswersAtTheRevisionOfTheWritesBeforeIt(t *testing.T) {
	n := newNode(t, testBucket(t), "t/", nil)
	h := holdAppends(t, n)
	n.serve(t)
	n.waitServing(t)
	c := n.client
	putN(t, c, "a", 3)
	h.armed.Store(true)
	first := putAsync(c, "b", "v")
	<-h.reached
	second := putAsync(c, "a", "x")
	eventually(t, "the put queued", func() bool { return len(n.proposals) == 1 })
	var resp *clientv3.CompactResponse
	compact := async(func() error {
		var err error
		resp, err = c.Compact(short(t), 3)
		return err
	})
	eventually(t, "Compact(3) queued", func() bool { return len(n.proposals) == 2 })
	h.armed.Store(false)
	h.release <- struct{}{}
	for _, done := range []<-chan error{first, second, compact} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if resp.Header.Revision != 6 {
		t.Fatalf("Compact(3) after the put at 6 in its batch answered at %d", resp.Header.Revision)
	}
}

func TestACompactionAtTheCheckpointsRevisionOutlivesIt(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	head := putN(t, a.client, "k", 10)
	if _, err := a.client.Compact(short(t), head); err != nil {
		t.Fatal(err)
	}
	checkpointNow(t, a)
	killAndWait(t, a)

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	_, err := b.client.Compact(short(t), head)
	mustBeCompacted(t, "Compact at the head after a start from a checkpoint compacted at its revision", err)
}

func TestACompactOneAboveTheHeadIsAFutureRevision(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	head := putN(t, n.client, "k", 3)
	if _, err := n.client.Compact(short(t), head+1); !errors.Is(err, rpctypes.ErrFutureRev) {
		t.Fatalf("Compact(%d) with the head at %d: %v", head+1, head, err)
	}
}
