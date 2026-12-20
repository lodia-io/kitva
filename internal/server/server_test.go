package server

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"go.kitva.io/kitva/internal/sim"
)

func create(t *testing.T, c *clientv3.Client, key, value string, lease clientv3.LeaseID) int64 {
	t.Helper()
	got, err := c.Txn(short(t)).If(clientv3.Compare(clientv3.ModRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, value, clientv3.WithLease(lease))).Commit()
	if err != nil || !got.Succeeded {
		t.Fatalf("create %s: %v %v", key, got, err)
	}
	return got.Header.Revision
}

func TestWhatTheAPIServerAsks(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c := n.client

	if empty, err := c.Get(short(t), "/registry/health"); err != nil || empty.Header.Revision != 1 {
		t.Fatalf("an empty Kitva: %v %v", empty, err)
	}
	first := create(t, c, "/registry/pods/a", "1", 0)
	again, err := c.Txn(short(t)).If(clientv3.Compare(clientv3.ModRevision("/registry/pods/a"), "=", 0)).
		Then(clientv3.OpPut("/registry/pods/a", "x")).Else(clientv3.OpGet("/registry/pods/a")).Commit()
	if err != nil || again.Succeeded || again.Header.Revision != first {
		t.Fatalf("a second create: %v %v", again, err)
	}
	if kv := again.Responses[0].GetResponseRange().Kvs[0]; string(kv.Value) != "1" || kv.ModRevision != first {
		t.Fatalf("the failed create returned %v", kv)
	}

	update, err := c.Txn(short(t)).If(clientv3.Compare(clientv3.ModRevision("/registry/pods/a"), "=", first)).
		Then(clientv3.OpPut("/registry/pods/a", "2")).Commit()
	if err != nil || !update.Succeeded || update.Header.Revision != first+1 {
		t.Fatalf("update: %v %v", update, err)
	}
	for i := range 5 {
		create(t, c, fmt.Sprintf("/registry/pods/b%d", i), "v", 0)
	}
	create(t, c, "/registry/podsx", "other", 0)
	last := first + 7

	page, err := c.Get(short(t), "/registry/pods/", clientv3.WithRange(clientv3.GetPrefixRangeEnd("/registry/pods/")), clientv3.WithLimit(4))
	if err != nil || len(page.Kvs) != 4 || !page.More || page.Count != 6 || page.Header.Revision != last {
		t.Fatalf("first page: %v %v", page, err)
	}
	create(t, c, "/registry/pods/c", "late", 0)
	next := string(page.Kvs[3].Key) + "\x00"
	rest, err := c.Get(short(t), next, clientv3.WithRange(clientv3.GetPrefixRangeEnd("/registry/pods/")), clientv3.WithRev(last))
	if err != nil || len(rest.Kvs) != 2 || rest.More {
		t.Fatalf("second page at the first page's revision: %v %v", rest, err)
	}
	count, err := c.Get(short(t), "/registry/pods/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil || count.Count != 7 || len(count.Kvs) != 0 {
		t.Fatalf("count: %v %v", count, err)
	}
	one, err := c.Get(short(t), "/registry/pods/a", clientv3.WithRev(first))
	if err != nil || string(one.Kvs[0].Value) != "1" {
		t.Fatalf("a read at an old revision: %v %v", one, err)
	}
	if _, err := c.Get(short(t), "/registry/pods/a", clientv3.WithRev(last+100)); !errors.Is(err, rpctypes.ErrFutureRev) {
		t.Fatalf("a read at a revision to come: %v", err)
	}

	w := c.Watch(clientv3.WithRequireLeader(short(t)), "/registry/pods/", clientv3.WithPrefix(), clientv3.WithRev(first+1), clientv3.WithPrevKV(), clientv3.WithProgressNotify())
	var seen []*clientv3.Event
	for len(seen) < 7 {
		resp := <-w
		if resp.Err() != nil {
			t.Fatal(resp.Err())
		}
		seen = append(seen, resp.Events...)
	}
	if ev := seen[0]; string(ev.Kv.Value) != "2" || ev.PrevKv == nil || string(ev.PrevKv.Value) != "1" || ev.IsCreate() {
		t.Fatalf("the update's event: %v", ev)
	}
	if ev := seen[6]; string(ev.Kv.Key) != "/registry/pods/c" || !ev.IsCreate() {
		t.Fatalf("the last event: %v", ev)
	}

	gone, err := c.Txn(short(t)).If(clientv3.Compare(clientv3.ModRevision("/registry/pods/a"), "=", first+1)).
		Then(clientv3.OpDelete("/registry/pods/a")).Commit()
	if err != nil || !gone.Succeeded {
		t.Fatalf("delete: %v %v", gone, err)
	}
	if ev := (<-w).Events[0]; ev.Type != mvccpb.DELETE || ev.PrevKv == nil || string(ev.PrevKv.Value) != "2" || ev.Kv.ModRevision != gone.Header.Revision {
		t.Fatalf("the delete's event: %v", ev)
	}
	if err := c.RequestProgress(clientv3.WithRequireLeader(short(t))); err != nil {
		t.Fatal(err)
	}
	if resp := <-w; !resp.IsProgressNotify() || resp.Header.Revision != gone.Header.Revision {
		t.Fatalf("progress: %+v", resp)
	}

	if _, err := c.Compact(short(t), gone.Header.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(short(t), "/registry/pods/", clientv3.WithPrefix(), clientv3.WithRev(last)); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("a list before the compaction: %v", err)
	}
	old := c.Watch(short(t), "/registry/pods/", clientv3.WithPrefix(), clientv3.WithRev(first+1))
	if resp := <-old; resp.CompactRevision != gone.Header.Revision || !errors.Is(resp.Err(), rpctypes.ErrCompacted) {
		t.Fatalf("a watch from before the compaction: %+v", resp)
	}
	if _, err := c.Compact(short(t), gone.Header.Revision+50); !errors.Is(err, rpctypes.ErrFutureRev) {
		t.Fatalf("a compaction ahead of Kitva: %v", err)
	}
	status, err := c.Status(short(t), c.Endpoints()[0])
	if err != nil || status.Version != Version || status.Header.Revision != gone.Header.Revision {
		t.Fatalf("status: %v %v", status, err)
	}
}

func TestALeaseTakesItsKeysWithIt(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c := n.client
	lease, err := c.Grant(short(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	rev := create(t, c, "/registry/events/e1", "v", lease.ID)
	create(t, c, "/registry/events/kept", "v", 0)
	w := c.Watch(short(t), "/registry/events/", clientv3.WithPrefix(), clientv3.WithRev(rev+2), clientv3.WithPrevKV())
	select {
	case resp := <-w:
		if ev := resp.Events[0]; ev.Type != mvccpb.DELETE || string(ev.Kv.Key) != "/registry/events/e1" || ev.PrevKv == nil {
			t.Fatalf("the expiry's event: %v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the lease did not expire")
	}
	left, err := c.Get(short(t), "/registry/events/", clientv3.WithPrefix())
	if err != nil || len(left.Kvs) != 1 {
		t.Fatalf("after the expiry: %v %v", left, err)
	}
	if _, err := c.Put(short(t), "/k", "v", clientv3.WithLease(lease.ID)); !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		t.Fatalf("a put on the expired lease: %v", err)
	}
}

func TestARevokeAnswersAtItsOwnRevision(t *testing.T) {
	n := newNode(t, testBucket(t), "t/", nil)
	h := holdAppends(t, n)
	n.serve(t)
	n.waitServing(t)
	c := n.client
	lease, err := c.Grant(short(t), 600)
	if err != nil {
		t.Fatal(err)
	}
	rev := create(t, c, "leased", "v", lease.ID)
	h.armed.Store(true)
	first := putAsync(c, "b", "v")
	<-h.reached
	revoked := make(chan *clientv3.LeaseRevokeResponse, 1)
	revoke := async(func() error {
		got, err := c.Revoke(short(t), lease.ID)
		revoked <- got
		return err
	})
	eventually(t, "the revoke queued", func() bool { return len(n.proposals) == 1 })
	after := putAsync(c, "c", "v")
	eventually(t, "the put after the revoke queued", func() bool { return len(n.proposals) == 2 })
	h.armed.Store(false)
	h.release <- struct{}{}
	for _, done := range []<-chan error{first, revoke, after} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if got := (<-revoked).Header.Revision; got != rev+2 {
		t.Fatalf("the revoke answered at %d, want %d", got, rev+2)
	}
	if v, err := valueAt(t, c, "leased", rev+2); err != nil || v != "" {
		t.Fatalf("the leased key at the revoke's revision: %q %v", v, err)
	}
}

func TestAStartFromTheBucketAlone(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	lease, err := a.client.Grant(short(t), 600)
	if err != nil {
		t.Fatal(err)
	}
	var last int64
	for i := range 20 {
		create(t, a.client, fmt.Sprintf("/k/%02d", i), strings.Repeat("v", i), 0)
	}
	last = create(t, a.client, "/leased", "v", lease.ID)
	if _, err := a.client.Delete(short(t), "/k/03"); err != nil {
		t.Fatal(err)
	}
	last++
	a.stopInOrder(t)

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	got, err := b.client.Get(short(t), "/k/", clientv3.WithPrefix())
	if err != nil || len(got.Kvs) != 19 || got.Header.Revision != last {
		t.Fatalf("after the restart: %d keys at %d, want 19 at %d: %v", len(got.Kvs), got.Header.Revision, last, err)
	}
	if kv := got.Kvs[4]; string(kv.Key) != "/k/05" || string(kv.Value) != "vvvvv" || kv.Version != 1 {
		t.Fatalf("a key after the restart: %v", kv)
	}
	next := create(t, b.client, "/k/new", "v", 0)
	if next != last+1 {
		t.Fatalf("the revision after the restart is %d, want %d", next, last+1)
	}
	ttl, err := b.client.TimeToLive(short(t), lease.ID, clientv3.WithAttachedKeys())
	if err != nil || ttl.GrantedTTL != 600 || len(ttl.Keys) != 1 {
		t.Fatalf("the lease after the restart: %v %v", ttl, err)
	}
	w := b.client.Watch(short(t), "/k/", clientv3.WithPrefix(), clientv3.WithRev(2), clientv3.WithPrevKV())
	var events []*clientv3.Event
	for len(events) < 22 {
		resp := <-w
		if resp.Err() != nil {
			t.Fatal(resp.Err())
		}
		events = append(events, resp.Events...)
	}
	if ev := events[20]; ev.Type != mvccpb.DELETE || string(ev.Kv.Key) != "/k/03" || string(ev.PrevKv.Value) != "vvv" {
		t.Fatalf("the delete replayed from the log: %v", ev)
	}
}

func TestAPutThatKeepsWhatADeleteToTheEndBeforeItTookIsRefusedAndChangesNothing(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c := n.client
	kept := create(t, c, "/z/b", "kept", 0)
	for _, keep := range []clientv3.OpOption{clientv3.WithIgnoreValue(), clientv3.WithIgnoreLease()} {
		_, err := c.Txn(short(t)).Then(clientv3.OpDelete("/z/a", clientv3.WithFromKey()), clientv3.OpPut("/z/b", "", keep)).Commit()
		if !errors.Is(err, rpctypes.ErrKeyNotFound) {
			t.Fatalf("a delete from /z/a to the end, then a put of /z/b that keeps what it had: %v, want %v", err, rpctypes.ErrKeyNotFound)
		}
	}
	got, err := c.Get(short(t), "/z/", clientv3.WithPrefix())
	if err != nil || got.Header.Revision != kept || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "kept" {
		t.Fatalf("after the two refusals: %v, %v; want /z/b alone, kept at %d", got, err, kept)
	}
	if next := create(t, c, "/z/c", "v", 0); next != kept+1 {
		t.Fatalf("the next write took %d, want %d", next, kept+1)
	}
}

func TestALogWithoutATransactionStartedFromWhereItBeginsAnswersRevision1(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	checkpointNow(t, a)
	a.stopInOrder(t)
	k := checkpoints(mem, "t/")[0]
	data, tag, err := mem.Get(short(t), k)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0x10
	if _, err := mem.Replace(short(t), k, data, tag); err != nil {
		t.Fatal(err)
	}
	if _, err := sim.ReadCheckpoint(short(t), mem, k); err == nil {
		t.Fatalf("%s reads whole", k)
	}

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	got, err := b.client.Get(short(t), "/k")
	if err != nil {
		t.Fatal(err)
	}
	if got.Header.Revision != 1 {
		t.Fatalf("a read answered revision %d, want 1", got.Header.Revision)
	}
	if next := create(t, b.client, "/k", "v", 0); next != 2 {
		t.Fatalf("the first write is at revision %d, want 2", next)
	}
}
