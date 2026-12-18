package server

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func next(t *testing.T, w clientv3.WatchChan, what string) clientv3.WatchResponse {
	t.Helper()
	select {
	case resp, ok := <-w:
		if !ok || resp.Err() != nil {
			t.Fatalf("%s: the watch ended: %v", what, resp.Err())
		}
		return resp
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: nothing came", what)
	}
	return clientv3.WatchResponse{}
}

func quiet(t *testing.T, what string, ws ...clientv3.WatchChan) {
	t.Helper()
	time.Sleep(500 * time.Millisecond)
	for _, w := range ws {
		select {
		case resp := <-w:
			t.Fatalf("%s: %+v", what, resp)
		default:
		}
	}
}

func events(t *testing.T, w clientv3.WatchChan, what string, until int64) []int64 {
	t.Helper()
	var revs []int64
	for len(revs) == 0 || revs[len(revs)-1] < until {
		resp := next(t, w, what)
		if resp.IsProgressNotify() {
			t.Fatalf("%s: a progress at %d after %v", what, resp.Header.Revision, revs)
		}
		for _, ev := range resp.Events {
			revs = append(revs, ev.Kv.ModRevision)
		}
	}
	return revs
}

func progressAt(t *testing.T, w clientv3.WatchChan, what string, rev int64) {
	t.Helper()
	if resp := next(t, w, what); !resp.IsProgressNotify() || resp.Header.Revision != rev {
		t.Fatalf("%s: %+v, want a progress at %d", what, resp, rev)
	}
}

func TestAWatchFromARevisionNotYetReachedGetsNothingBelowIt(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c := n.client
	head := putN(t, c, "k", 3)
	w := c.Watch(short(t), "k", clientv3.WithRev(head+5), clientv3.WithCreatedNotify())
	if !next(t, w, "the watch from 9").Created {
		t.Fatal("the watch from 9 was not created first")
	}
	putN(t, c, "k", 7)
	if got := events(t, w, "the watch from 9", head+7); fmt.Sprint(got) != "[9 10 11]" {
		t.Fatalf("a watch from 9 with the head at 4 got events at %v", got)
	}
}

func TestNoProgressReachesAWatchBelowItsStart(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c := n.client
	head := putN(t, c, "k", 3)

	alone, err := clientv3.New(clientv3.Config{Endpoints: c.Endpoints(), DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer alone.Close()
	far := alone.Watch(short(t), "k", clientv3.WithRev(head+50), clientv3.WithCreatedNotify())
	next(t, far, "the watch from 54")
	if err := alone.RequestProgress(short(t)); err != nil {
		t.Fatal(err)
	}
	quiet(t, "a progress asked for on a stream whose one watch starts at 54, with the head at 4", far)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	now := c.Watch(ctx, "k", clientv3.WithCreatedNotify())
	next(t, now, "the watch from now")
	if err := c.RequestProgress(ctx); err != nil {
		t.Fatal(err)
	}
	progressAt(t, now, "a progress asked for on a watch from now on an idle store", head)

	future := c.Watch(ctx, "k", clientv3.WithRev(head+5), clientv3.WithCreatedNotify())
	next(t, future, "the watch from 9")
	if err := c.RequestProgress(ctx); err != nil {
		t.Fatal(err)
	}
	quiet(t, "a progress asked for on a stream with a watch from 9, with the head at 4", now, future)

	putN(t, c, "k", 4)
	events(t, now, "the watch from now", head+4)
	if err := c.RequestProgress(ctx); err != nil {
		t.Fatal(err)
	}
	quiet(t, "a progress asked for on a stream with a watch from 9, with the head at 8", now, future)

	putN(t, c, "k", 1)
	if got := events(t, now, "the watch from now", head+5); fmt.Sprint(got) != "[9]" {
		t.Fatalf("the watch from now got %v", got)
	}
	if got := events(t, future, "the watch from 9", head+5); fmt.Sprint(got) != "[9]" {
		t.Fatalf("the watch from 9 got %v", got)
	}
	if err := c.RequestProgress(ctx); err != nil {
		t.Fatal(err)
	}
	progressAt(t, now, "a progress asked for once the head reached 9, on the watch from now", head+5)
	progressAt(t, future, "a progress asked for once the head reached 9, on the watch from 9", head+5)
}

func TestABatchAcrossAWatchsStartDeliversNothingBelowIt(t *testing.T) {
	n := newNode(t, testBucket(t), "t/", nil)
	h := holdAppends(t, n)
	n.serve(t)
	n.waitServing(t)
	c := n.client
	head := putN(t, c, "k", 3)
	w := c.Watch(short(t), "k", clientv3.WithRev(head+3), clientv3.WithCreatedNotify())
	if !next(t, w, "the watch from 7").Created {
		t.Fatal("not created first")
	}
	h.armed.Store(true)
	first := putAsync(c, "k", "5")
	<-h.reached
	second := putAsync(c, "k", "6")
	eventually(t, "6 queued", func() bool { return len(n.proposals) == 1 })
	third := putAsync(c, "k", "7")
	eventually(t, "7 queued", func() bool { return len(n.proposals) == 2 })
	h.armed.Store(false)
	h.release <- struct{}{}
	for _, done := range []<-chan error{first, second, third} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if got := events(t, w, "the watch from 7", head+3); fmt.Sprint(got) != "[7]" {
		t.Fatalf("a watch from 7 whose batch held 6 and 7 got %v", got)
	}
}

func TestNoProgressReachesAWatchBelowItsStartWhileTheBatchThatReachesItIsInFlight(t *testing.T) {
	n := newNode(t, testBucket(t), "t/", nil)
	h := holdAppends(t, n)
	n.serve(t)
	n.waitServing(t)
	c := n.client
	head := putN(t, c, "k", 3)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	w := c.Watch(ctx, "k", clientv3.WithRev(head+1), clientv3.WithCreatedNotify())
	next(t, w, "the watch from 5")
	st := newStream()
	n.create(st, &pb.WatchCreateRequest{Key: []byte("k"), StartRevision: head + 1, ProgressNotify: true})
	h.armed.Store(true)
	p := putAsync(c, "k", "x")
	<-h.reached
	if err := c.RequestProgress(ctx); err != nil {
		t.Fatal(err)
	}
	n.mu.RLock()
	n.periodicProgress(st)
	n.mu.RUnlock()
	for _, r := range queued(st) {
		if !r.Created {
			t.Errorf("a periodic progress below the start while 5 is in flight: %+v", r)
		}
	}
	quiet(t, "a progress asked for while the batch of 5 is in flight", w)
	h.armed.Store(false)
	h.release <- struct{}{}
	if err := <-p; err != nil {
		t.Fatal(err)
	}
	if got := events(t, w, "the watch from 5", head+1); fmt.Sprint(got) != "[5]" {
		t.Fatalf("the watch from 5 got %v", got)
	}
}

func TestNoPeriodicProgressReachesAWatchBelowItsStart(t *testing.T) {
	s := New(Config{Log: testLog()})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = s.Run(ctx) }()
	k := &kvServer{Server: s}
	st := listening(s)
	s.create(st, &pb.WatchCreateRequest{Key: []byte("k"), ProgressNotify: true})
	s.create(st, &pb.WatchCreateRequest{Key: []byte("k"), StartRevision: 3, ProgressNotify: true})
	s.create(st, &pb.WatchCreateRequest{Key: []byte("k"), StartRevision: 2})
	progressTo := func() []int64 {
		read(s, st)
		s.mu.RLock()
		visible := s.visible
		s.periodicProgress(st)
		s.mu.RUnlock()
		var ids []int64
		for _, r := range queued(st) {
			if len(r.Events) != 0 || r.Header.Revision != visible {
				t.Fatalf("a periodic progress: %+v", r)
			}
			ids = append(ids, r.WatchId)
		}
		slices.Sort(ids)
		return ids
	}
	if got := progressTo(); fmt.Sprint(got) != "[0]" {
		t.Fatalf("at revision 1 the periodic progress went to %v, want [0]", got)
	}
	for _, want := range []string{"[0]", "[0 1]"} {
		put, err := k.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v")})
		if err != nil {
			t.Fatal(err)
		}
		if got := progressTo(); fmt.Sprint(got) != want {
			t.Fatalf("at revision %d the periodic progress went to %v, want %s", put.Header.Revision, got, want)
		}
	}
}

func TestAWatchFromAHeldRevisionGetsProgressOnAnIdleStore(t *testing.T) {
	s := New(Config{Log: testLog()})
	ctx := t.Context()
	go func() { _ = s.Run(ctx) }()
	k := &kvServer{Server: s}
	for range 3 {
		if _, err := k.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}
	st := newStream()
	s.create(st, &pb.WatchCreateRequest{Key: []byte("k"), StartRevision: 2, ProgressNotify: true})
	count := func(f func(*stream)) int {
		read(s, st)
		s.mu.RLock()
		f(st)
		s.mu.RUnlock()
		return len(queued(st))
	}
	if n := count(s.periodicProgress); n != 1 {
		t.Fatalf("periodic progress to a watch from 2 at 4: %d responses", n)
	}
	if n := count(s.requestedProgress); n != 1 {
		t.Fatalf("requested progress on a stream with a watch from 2 at 4: %d responses", n)
	}
}

func TestAWatchCreatedWhileACompactionIsInFlightIsServed(t *testing.T) {
	n := newNode(t, testBucket(t), "t/", nil)
	h := holdAppends(t, n)
	n.serve(t)
	n.waitServing(t)
	c := n.client
	putN(t, c, "k", 5)
	h.armed.Store(true)
	compact := compactAsync(c, 5)
	<-h.reached
	w := c.Watch(short(t), "k", clientv3.WithRev(4), clientv3.WithCreatedNotify())
	if !next(t, w, "the watch from 4 while Compact(5) is written").Created {
		t.Fatal("not created first")
	}
	if got := events(t, w, "the watch from 4 while Compact(5) is written", 6); fmt.Sprint(got) != "[4 5 6]" {
		t.Fatalf("the watch from 4 got %v", got)
	}
	h.armed.Store(false)
	h.release <- struct{}{}
	if err := <-compact; err != nil {
		t.Fatal(err)
	}
}

func TestEveryWatchOfAStreamGetsTheEventsBelowAnothersStart(t *testing.T) {
	st := newStream()
	st.watchers[0] = &watcher{id: 0, key: []byte("k"), next: 5}
	for id := int64(1); id <= 32; id++ {
		st.watchers[id] = &watcher{id: id, key: []byte("k"), start: 100, next: 100}
	}
	for rev := int64(5); rev <= 8; rev++ {
		st.deliver(entry{rev: rev, events: []*mvccpb.Event{{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{Key: []byte("k"), ModRevision: rev}}}}, rev)
	}
	var got []int64
	for _, r := range queued(st) {
		if r.WatchId != 0 {
			t.Fatalf("the watch from 100 got %v at %d", r.Events, r.Header.Revision)
		}
		got = append(got, r.Events[0].Kv.ModRevision)
	}
	if fmt.Sprint(got) != "[5 6 7 8]" {
		t.Fatalf("the watch from now beside 32 watches from 100 got %v", got)
	}
}

func TestAStreamWhoseClientClosesItsSendingSideGoesOnSending(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	w, err := pb.NewWatchClient(n.client.ActiveConnection()).Watch(short(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte("k")}}}); err != nil {
		t.Fatal(err)
	}
	if r, err := w.Recv(); err != nil || !r.Created {
		t.Fatalf("the watch's creation: %v, %v", r, err)
	}
	if err := w.CloseSend(); err != nil {
		t.Fatal(err)
	}
	put, err := n.client.Put(short(t), "k", "v")
	if err != nil {
		t.Fatal(err)
	}
	if r, err := w.Recv(); err != nil || len(r.Events) != 1 || r.Events[0].Kv.ModRevision != put.Header.Revision {
		t.Fatalf("after the client closed its sending side, a put at %d: %v, %v", put.Header.Revision, r, err)
	}
}
