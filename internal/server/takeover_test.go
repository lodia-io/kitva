package server

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/bucket"
	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/ledger"
)

func writers(t *testing.T, b bucket.Bucket, prefix string) map[string]int {
	t.Helper()
	keys, err := b.List(t.Context(), prefix+"log/", "")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int{}
	for _, k := range keys {
		data, _, err := b.Get(t.Context(), k)
		if err != nil {
			t.Fatal(err)
		}
		seg := &kitvapb.Segment{}
		if err := proto.Unmarshal(data, seg); err != nil {
			t.Fatal(err)
		}
		out[seg.Writer]++
	}
	return out
}

func bump(ctx context.Context, c *clientv3.Client, rev int64, value int) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	got, err := c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision("/counter"), "=", rev)).Then(clientv3.OpPut("/counter", strconv.Itoa(value))).Commit()
	if err != nil {
		return 0, err
	}
	if !got.Succeeded {
		return 0, errors.New("the counter moved under its only writer")
	}
	return got.Header.Revision, nil
}

func counter(t *testing.T, c *clientv3.Client) (int, int64) {
	t.Helper()
	got, err := c.Get(short(t), "/counter")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Kvs) == 0 {
		return 0, 0
	}
	n, _ := strconv.Atoi(string(got.Kvs[0].Value))
	return n, got.Kvs[0].ModRevision
}

func TestASecondNodeBesideALivingOneNeverWrites(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	b := startNode(t, mem, "t/", nil)
	var rev int64
	var err error
	for i := 1; i <= 30; i++ {
		if rev, err = bump(t.Context(), a.client, rev, i); err != nil {
			t.Fatal(err)
		}
		time.Sleep(testTTL / 10)
	}
	if b.Serving() {
		t.Fatal("the second node serves beside the first")
	}
	if got := writers(t, mem, "t/"); len(got) != 1 || got[a.Ledger.ID()] == 0 {
		t.Fatalf("the log's writers: %v", got)
	}

	killed := time.Now()
	a.Kill()
	b.waitServing(t)
	if took := time.Since(killed); took < testTTL-testTTL/12 {
		t.Fatalf("the second node took over %v after the first died, before the lock ran out", took)
	}
	n, at := counter(t, b.client)
	if n != 30 || at != rev {
		t.Fatalf("the second node has the counter at %d (revision %d), want 30 (%d)", n, at, rev)
	}
	next, err := bump(t.Context(), b.client, at, 31)
	if err != nil || next != rev+1 {
		t.Fatalf("the first write after the takeover: revision %d, %v", next, err)
	}
}

func TestAWriterThatWakesAfterATakeoverWritesNothing(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	rev, err := bump(t.Context(), a.client, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	a.gate.freeze()
	late := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, err := a.client.Put(ctx, "/late", "from the first node")
		late <- err
	}()

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	if _, err := a.client.Get(short(t), "/counter"); err == nil {
		t.Fatal("the first node still answers reads after its lock ran out")
	}
	if _, err := bump(t.Context(), b.client, rev, 2); err != nil {
		t.Fatal(err)
	}

	a.gate.thaw()
	if err := <-late; err == nil {
		t.Fatal("the first node acknowledged a write after the takeover")
	}
	select {
	case err := <-a.done:
		if !errors.Is(err, ledger.ErrFenced) {
			t.Fatalf("the first node ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first node lives on")
	}
	if got, err := b.client.Get(short(t), "/late"); err != nil || len(got.Kvs) != 0 {
		t.Fatalf("the late write on the second node: %v %v", got, err)
	}
	if n, _ := counter(t, b.client); n != 2 {
		t.Fatalf("the counter is %d", n)
	}
}

func TestAWriteInFlightAtATakeoverIsNotAcknowledged(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	if _, err := bump(t.Context(), a.client, 0, 1); err != nil {
		t.Fatal(err)
	}
	a.gate.mu.Lock()
	a.gate.onCall = func(_ int, op, key string) {
		if op == "create" {
			a.gate.freeze()
		}
	}
	a.gate.mu.Unlock()
	late := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, err := a.client.Put(ctx, "/late", "from the first node")
		late <- err
	}()

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	if got, err := b.client.Get(short(t), "/late"); err != nil || len(got.Kvs) != 0 {
		t.Fatalf("the second node's read before the first wakes: %v %v", got, err)
	}
	a.gate.mu.Lock()
	a.gate.onCall = nil
	a.gate.mu.Unlock()
	a.gate.thaw()
	if err := <-late; err == nil {
		t.Fatal("the first node acknowledged a write the second node had already answered without")
	}
	if got := writers(t, mem, "t/"); got[a.Ledger.ID()] != 2 {
		t.Fatalf("the first node's segments: %v", got)
	}
}

func TestAStopInOrderHandsOverAtOnce(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	rev, err := bump(t.Context(), a.client, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	a.stopInOrder(t)
	started := time.Now()
	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	if took := time.Since(started); took > testTTL/2 {
		t.Fatalf("the takeover of a released lock took %v", took)
	}
	if n, at := counter(t, b.client); n != 1 || at != rev {
		t.Fatalf("the counter is %d at %d", n, at)
	}
}

func TestAKillAtEveryBucketCall(t *testing.T) {
	ttl, renew := testTTL, testRenew
	testTTL, testRenew = time.Duration(testScale)*240*time.Millisecond, time.Duration(testScale)*40*time.Millisecond
	defer func() { testTTL, testRenew = ttl, renew }()
	small := func(c *Config) { c.CheckpointSegments = 4 }

	for at := 1; ; at++ {
		mem := testBucket(t)
		a := newNode(t, mem, "t/", small)
		a.gate.calls = 0
		a.gate.onCall = func(n int, _, _ string) {
			if n == at {
				a.Kill()
			}
		}
		a.serve(t)

		acked, rev, dead := 0, int64(0), false
		deadline := time.Now().Add(5 * time.Second)
		for !a.Serving() && time.Now().Before(deadline) {
			select {
			case <-a.kill:
				dead = true
			default:
				time.Sleep(time.Millisecond)
				continue
			}
			break
		}
		for i := 1; i <= 12 && !dead; i++ {
			next, err := bump(t.Context(), a.client, rev, i)
			if err != nil {
				dead = true
				break
			}
			acked, rev = i, next
		}
		for !dead && a.Checkpoint(short(t)) != nil {
			select {
			case <-a.kill:
				dead = true
			case <-time.After(10 * time.Millisecond):
			}
		}
		select {
		case <-a.kill:
			dead = true
		default:
		}
		if !dead {
			t.Logf("the first node made %d bucket calls for the whole run", at-1)
			return
		}
		select {
		case err := <-a.done:
			t.Logf("call %d: the killed node ended with %v", at, err)
		case <-time.After(5 * time.Second):
			t.Fatalf("call %d: the killed node does not end", at)
		}

		b := startNode(t, mem, "t/", small)
		b.waitServing(t)
		n, now := counter(t, b.client)
		if n != acked && n != acked+1 {
			t.Fatalf("call %d: %d writes were acknowledged and the next node has %d", at, acked, n)
		}
		if n == acked && acked > 0 && now != rev {
			t.Fatalf("call %d: the counter's revision is %d, acknowledged at %d", at, now, rev)
		}
		for i := n + 1; i <= n+6; i++ {
			var err error
			if now, err = bump(t.Context(), b.client, now, i); err != nil {
				t.Fatalf("call %d: write %d on the next node: %v", at, i, err)
			}
		}
		b.stopInOrder(t)

		c := startNode(t, mem, "t/", small)
		c.waitServing(t)
		if m, _ := counter(t, c.client); m != n+6 {
			t.Fatalf("call %d: a third node has %d, want %d", at, m, n+6)
		}
		c.stopInOrder(t)
	}
}

func TestACheckpointBoundsTheLog(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", func(c *Config) { c.CheckpointSegments = 10 })
	a.waitServing(t)
	var rev int64
	var err error
	for i := 1; i <= 100; i++ {
		if rev, err = bump(t.Context(), a.client, rev, i); err != nil {
			t.Fatal(err)
		}
		if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	for a.Checkpoint(short(t)) != nil {
		time.Sleep(10 * time.Millisecond)
	}
	a.stopInOrder(t)
	segments, _ := mem.List(t.Context(), "t/log/", "")
	checkpoints, _ := mem.List(t.Context(), "t/checkpoint/", "")
	if len(checkpoints) != 2 || len(segments) > 40 {
		t.Fatalf("%d checkpoints and %d segments are left", len(checkpoints), len(segments))
	}

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	got, err := b.client.Get(short(t), "/k/", clientv3.WithPrefix())
	if err != nil || len(got.Kvs) != 100 || got.Header.Revision != rev+1 {
		t.Fatalf("after a start from a checkpoint: %d keys at %d, want 100 at %d: %v", len(got.Kvs), got.Header.Revision, rev+1, err)
	}
	if n, at := counter(t, b.client); n != 100 || at != rev {
		t.Fatalf("the counter is %d at %d", n, at)
	}
}

type refusing struct {
	bucket.Bucket
	mu          sync.Mutex
	reads, left int
}

func (r *refusing) refuse() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads++
	if r.left > 0 && r.reads%2 == 1 {
		r.left--
		return errors.New("throttled")
	}
	return nil
}

func (r *refusing) Get(ctx context.Context, key string) ([]byte, string, error) {
	if err := r.refuse(); err != nil {
		return nil, "", err
	}
	return r.Bucket.Get(ctx, key)
}

func (r *refusing) List(ctx context.Context, prefix, after string) ([]string, error) {
	if err := r.refuse(); err != nil {
		return nil, err
	}
	return r.Bucket.List(ctx, prefix, after)
}

func TestAStartThroughRefusedReads(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", func(c *Config) { c.CheckpointSegments = 10 })
	a.waitServing(t)
	for i := 1; i <= 50; i++ {
		if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	for a.Checkpoint(short(t)) != nil {
		time.Sleep(10 * time.Millisecond)
	}
	for i := 51; i <= 60; i++ {
		if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	a.stopInOrder(t)

	b := startNode(t, &refusing{Bucket: mem, left: 40}, "t/", nil)
	b.waitServing(t)
	got, err := b.client.Get(short(t), "/k/", clientv3.WithPrefix())
	if err != nil || len(got.Kvs) != 60 {
		t.Fatalf("after a start through refused reads: %d keys: %v", len(got.Kvs), err)
	}
}

func TestABranchSharesNothingItWrites(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	var rev int64
	write := func(from, to int) {
		t.Helper()
		for i := from; i <= to; i++ {
			var err error
			if rev, err = bump(t.Context(), a.client, rev, i); err != nil {
				t.Fatal(err)
			}
		}
	}
	checkpoint := func(n *testNode) {
		t.Helper()
		if err := n.Checkpoint(short(t)); err != nil {
			t.Fatal(err)
		}
	}
	write(1, 16)
	checkpoint(a)
	write(17, 20)
	before, _ := mem.List(t.Context(), "t/", "")
	root, err := ledger.Fork(t.Context(), mem, "t/", "x/")
	if err != nil {
		t.Fatal(err)
	}
	if root.Checkpoint == 0 || root.Through <= root.Checkpoint {
		t.Fatalf("the branch's root: %v", root)
	}
	if copied, _ := mem.List(t.Context(), "x/", ""); len(copied) != 1 {
		t.Fatalf("the branch's prefix holds %v", copied)
	}

	x := startNode(t, mem, "x/", nil)
	x.waitServing(t)
	if n, at := counter(t, x.client); n != 20 || at != rev {
		t.Fatalf("the branch has the counter at %d (%d)", n, at)
	}
	if _, err := bump(t.Context(), x.client, rev, 1000); err != nil {
		t.Fatal(err)
	}
	write(21, 40)
	checkpoint(a)
	write(41, 60)
	checkpoint(a)
	if n, _ := counter(t, x.client); n != 1000 {
		t.Fatalf("the source's writes reached the branch: %d", n)
	}
	if n, _ := counter(t, a.client); n != 60 {
		t.Fatalf("the branch's write reached the source: %d", n)
	}
	for _, k := range before {
		if k == "t/lock" {
			continue
		}
		if _, _, err := mem.Get(t.Context(), k); err != nil && k <= fmt.Sprintf("t/log/%020d", root.Through) && k > fmt.Sprintf("t/log/%020d", root.Checkpoint) {
			t.Fatalf("the source collected %s, which the branch starts from", k)
		}
	}

	x.stopInOrder(t)
	y := startNode(t, mem, "x/", nil)
	y.waitServing(t)
	if n, _ := counter(t, y.client); n != 1000 {
		t.Fatalf("the branch after a restart: %d", n)
	}

	checkpoint(y)
	if pins, _ := mem.List(t.Context(), "t/pins/", ""); len(pins) != 0 {
		t.Fatalf("the branch has a checkpoint of its own and the source holds %v", pins)
	}
	write(61, 64)
	checkpoint(a)
	through := fmt.Sprintf("t/log/%020d", root.Through)
	if _, _, err := mem.Get(t.Context(), through); err == nil {
		t.Fatalf("the source kept %s once the branch no longer needed it", through)
	}
	y.stopInOrder(t)
	z := startNode(t, mem, "x/", nil)
	z.waitServing(t)
	if n, _ := counter(t, z.client); n != 1000 {
		t.Fatalf("the branch after a restart from its own checkpoint: %d", n)
	}
}

func TestANodeWhoseFirstLoadMeetsAGapServes(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	put := func(from, to int) {
		for i := from; i <= to; i++ {
			if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
				t.Fatal(err)
			}
		}
	}
	checkpoint := func() {
		for a.Checkpoint(short(t)) != nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
	put(1, 5)
	checkpoint()
	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	held := &gate{Bucket: mem, onCall: func(_ int, op, key string) {
		if op == "list" && key == "t/log/" {
			once.Do(func() {
				close(reached)
				<-release
			})
		}
	}}
	s := startNode(t, held, "t/", nil)
	<-reached
	put(6, 10)
	checkpoint()
	put(11, 15)
	checkpoint()
	segments, _ := mem.List(t.Context(), "t/log/", "")
	t.Logf("S restored the first checkpoint; the log is now %v", segments)
	close(release)
	select {
	case err := <-s.done:
		t.Fatalf("S ended after its first Load met the gap: %v", err)
	case <-time.After(time.Second):
	}
	a.stopInOrder(t)
	s.waitServing(t)
	got, err := s.client.Get(short(t), "/k/", clientv3.WithPrefix())
	if err != nil || len(got.Kvs) != 15 {
		t.Fatalf("S serves %d keys: %v", len(got.Kvs), err)
	}
}
