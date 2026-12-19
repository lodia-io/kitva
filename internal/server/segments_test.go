package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/sim"
	"go.kitva.io/kitva/journal"
)

func reach(t *testing.T, h *held) {
	t.Helper()
	select {
	case <-h.reached:
	case <-time.After(10 * time.Second):
		t.Fatal("no append came")
	}
}

func evaluatedWhileSent(t *testing.T, n *testNode) int64 {
	t.Helper()
	if !n.mu.TryRLock() {
		t.Fatal("the store's lock is held while a segment is sent")
	}
	defer n.mu.RUnlock()
	return n.kv.Rev()
}

func segmentsAfter(t *testing.T, j journal.Journal, prefix string, from, through uint64) (sizes []int, segments []*kitvapb.Segment) {
	t.Helper()
	var in sim.Stream
	for i := uint64(1); i <= through; i++ {
		data, err := j.Read(t.Context(), prefix, i)
		if err != nil {
			t.Fatal(err)
		}
		seg, err := in.Read(data)
		if err != nil {
			t.Fatalf("entry %d: %v", i, err)
		}
		if i > from {
			sizes, segments = append(sizes, proto.Size(seg)), append(segments, seg)
		}
	}
	return sizes, segments
}

func grantWithAKeyOfAMiB(t *testing.T, c *clientv3.Client, count int) []clientv3.LeaseID {
	t.Helper()
	ids := make([]clientv3.LeaseID, count)
	for i := range ids {
		g, err := c.Grant(short(t), 600)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = g.ID
		if _, err := c.Put(short(t), fmt.Sprintf("/l/%02d/%s", i, strings.Repeat("k", 1<<20)), "", clientv3.WithLease(g.ID)); err != nil {
			t.Fatal(err)
		}
	}
	return ids
}

func endTogether(n *testNode, ids []clientv3.LeaseID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, id := range ids {
		n.expiry[int64(id)] = time.Now()
	}
}

func keysOf(t *testing.T, c *clientv3.Client, prefix string) int64 {
	t.Helper()
	got, err := c.Get(short(t), prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	return got.Count
}

func TestLeasesThatEndTogetherMakeSegmentsWithinTheLimit(t *testing.T) {
	j := testBucket(t)
	n := startNode(t, j, "t/", nil)
	n.waitServing(t)
	ids := grantWithAKeyOfAMiB(t, n.client, 16)
	from := n.Ledger.Loaded()
	endTogether(n, ids)
	eventually(t, "the leases' keys go with them", func() bool { return keysOf(t, n.client, "/l/") == 0 })

	sizes, segments := segmentsAfter(t, j, "t/", from, n.Ledger.Loaded())
	withRevokes := 0
	for i, seg := range segments {
		revokes := 0
		for _, r := range seg.Records {
			if r.GetLeaseRevoke() != nil {
				revokes++
			}
		}
		if revokes > 0 {
			withRevokes++
		}
		if sizes[i] > maxSegmentBytes+(1<<20)+(1<<10) {
			t.Errorf("segment %d holds %d revokes in %d bytes", i, revokes, sizes[i])
		}
	}
	if withRevokes < 3 {
		t.Errorf("16 revokes of a MiB each came in %d segments", withRevokes)
	}
}

func TestALeaseRenewedWhileTheSegmentBeforeItsRevokeIsSentKeepsItsKeys(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	ids := grantWithAKeyOfAMiB(t, n.client, 16)
	h := holdAppends(t, n)
	h.armed.Store(true)
	endTogether(n, ids)
	reach(t, h)
	renewed := map[int]bool{}
	ctx := short(t)
	for i, id := range ids {
		if _, err := n.client.KeepAliveOnce(ctx, id); err == nil {
			renewed[i] = true
		}
	}
	h.armed.Store(false)
	h.release <- struct{}{}
	if len(renewed) == 0 || len(renewed) == len(ids) {
		t.Fatalf("%d of %d leases were renewed while the first segment of their revokes was sent", len(renewed), len(ids))
	}
	if _, err := n.client.Put(short(t), "/after", ""); err != nil {
		t.Fatal(err)
	}
	for i := range ids {
		if got := keysOf(t, n.client, fmt.Sprintf("/l/%02d/", i)); (got == 1) != renewed[i] {
			t.Errorf("lease %d, renewed %v, holds %d keys", i, renewed[i], got)
		}
	}
}

func TestABatchOfMoreThanASegmentLandsAsSeveralEachAnsweredAfterItsOwn(t *testing.T) {
	j := testBucket(t)
	n := startNode(t, j, "t/", nil)
	n.waitServing(t)
	k := &kvServer{Server: n.Server}
	h := holdAppends(t, n)
	h.armed.Store(true)
	go func() { _, _ = k.Put(context.Background(), &pb.PutRequest{Key: []byte("/first"), Value: []byte("v")}) }()
	reach(t, h)

	const puts, perSegment = 10, maxSegmentBytes >> 20
	var answered atomic.Int64
	failed := make(chan error, puts)
	for i := range puts {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if _, err := k.Put(ctx, &pb.PutRequest{Key: fmt.Appendf(nil, "/b/%d", i), Value: make([]byte, 1<<20)}); err != nil {
				failed <- err
			}
			answered.Add(1)
		}()
	}
	eventually(t, "the puts wait for the committer", func() bool { return len(n.proposals) == puts })
	base := evaluatedWhileSent(t, n)
	from := n.Ledger.Loaded() + 1
	h.release <- struct{}{}

	reach(t, h)
	evaluated := evaluatedWhileSent(t, n) - base
	if evaluated != perSegment || answered.Load() != 0 {
		t.Fatalf("while the batch's first segment is sent %d of its puts were evaluated and %d answered, want %d and 0", evaluated, answered.Load(), perSegment)
	}
	h.release <- struct{}{}

	reach(t, h)
	eventually(t, "the puts of the first segment are answered once it landed", func() bool { return answered.Load() == perSegment })
	evaluated = evaluatedWhileSent(t, n) - base
	if evaluated != puts {
		t.Fatalf("while the batch's second segment is sent %d of its puts were evaluated, want %d", evaluated, puts)
	}
	h.armed.Store(false)
	h.release <- struct{}{}
	eventually(t, "the puts of the second segment are answered once it landed", func() bool { return answered.Load() == puts })
	close(failed)
	for err := range failed {
		t.Error(err)
	}

	_, segments := segmentsAfter(t, j, "t/", from, n.Ledger.Loaded())
	if len(segments) != 2 || len(segments[0].Records) != perSegment || len(segments[1].Records) != puts-perSegment {
		t.Errorf("the batch landed as %d segments", len(segments))
	}
}

func TestAWriteEvaluatedAfterTheLastSegmentThatLandedIsNotAnsweredAsWritten(t *testing.T) {
	j := testBucket(t)
	n := startNode(t, j, "t/", nil)
	n.waitServing(t)
	k := &kvServer{Server: n.Server}
	h := holdAppends(t, n)
	h.armed.Store(true)
	go func() { _, _ = k.Put(context.Background(), &pb.PutRequest{Key: []byte("/first"), Value: []byte("v")}) }()
	reach(t, h)

	const puts, perSegment = 10, maxSegmentBytes >> 20
	answers := make([]chan error, puts)
	for i := range answers {
		answers[i] = make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_, err := k.Put(ctx, &pb.PutRequest{Key: fmt.Appendf(nil, "/b/%d", i), Value: make([]byte, 1<<20)})
			answers[i] <- err
		}()
		eventually(t, "the put waits for the committer", func() bool { return len(n.proposals) == i+1 })
	}
	h.release <- struct{}{}
	reach(t, h)
	h.release <- struct{}{}
	reach(t, h)
	if err := j.Append(t.Context(), "t/", n.Ledger.Loaded()+1, (&sim.Packer{}).Pack(&kitvapb.Segment{Term: n.Ledger.Term() + 1, Writer: "another"}, true)); err != nil {
		t.Fatal(err)
	}
	h.armed.Store(false)
	h.release <- struct{}{}

	for i, answer := range answers {
		select {
		case err := <-answer:
			if landed := i < perSegment; landed != (err == nil) || !landed && !errors.Is(err, errSuperseded) {
				t.Errorf("put %d, in the segment that landed %v, was answered %v", i, landed, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("put %d is not answered", i)
		}
	}
}
