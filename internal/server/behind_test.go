package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/net/http2"

	"go.kitva.io/kitva/internal/mvcc"
)

func listening(s *Server) *stream {
	st := newStream()
	s.mu.Lock()
	s.streams[st] = struct{}{}
	s.mu.Unlock()
	return st
}

func unread(t *testing.T) (*Server, *stream) {
	t.Helper()
	s := New(Config{Log: testLog()})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = s.Run(ctx) }()
	return s, listening(s)
}

func putMiBs(t *testing.T, s *Server, key string, n int) (rev int64) {
	t.Helper()
	k := &kvServer{Server: s}
	for range n {
		resp, err := k.Put(t.Context(), &pb.PutRequest{Key: []byte(key), Value: make([]byte, 1<<20)})
		if err != nil {
			t.Fatal(err)
		}
		rev = resp.Header.Revision
	}
	return rev
}

func compactAt(t *testing.T, s *Server, rev int64) {
	t.Helper()
	if _, err := (&kvServer{Server: s}).Compact(t.Context(), &pb.CompactionRequest{Revision: rev}); err != nil {
		t.Fatal(err)
	}
}

func queued(st *stream) []*pb.WatchResponse {
	st.mu.Lock()
	defer st.mu.Unlock()
	var out []*pb.WatchResponse
	for _, q := range st.queue {
		out = append(out, q.WatchResponse)
	}
	return out
}

func read(s *Server, st *stream) (out []*pb.WatchResponse) {
	_ = s.drain(st, func(r *pb.WatchResponse) error {
		out = append(out, r)
		return nil
	})
	return out
}

func of(rs []*pb.WatchResponse, id int64) (out []*pb.WatchResponse) {
	for _, r := range rs {
		if r.WatchId == id {
			out = append(out, r)
		}
	}
	return out
}

func describe(rs []*pb.WatchResponse) string {
	var out []string
	for _, r := range rs {
		switch {
		case r.Created && r.Canceled:
			out = append(out, fmt.Sprintf("%d refused", r.WatchId))
		case r.Created:
			out = append(out, fmt.Sprintf("%d created", r.WatchId))
		case r.Canceled && r.CompactRevision != 0 && r.CancelReason == "" && r.Header.Revision == 0:
			out = append(out, fmt.Sprintf("%d compacted at %d", r.WatchId, r.CompactRevision))
		case r.Canceled:
			out = append(out, fmt.Sprintf("%d canceled", r.WatchId))
		case len(r.Events) == 0:
			out = append(out, fmt.Sprintf("%d progress", r.WatchId))
		default:
			out = append(out, fmt.Sprintf("%d %s at %d", r.WatchId, r.Events[0].Kv.Key, r.Events[0].Kv.ModRevision))
		}
	}
	return strings.Join(out, ", ")
}

func eventsFrom(id, from, through int64, then string) string {
	want := fmt.Sprintf("%d created", id)
	for rev := from; rev <= through; rev++ {
		want += fmt.Sprintf(", %d a at %d", id, rev)
	}
	if then != "" {
		want += ", " + then
	}
	return want
}

func TestAStreamNotReadHoldsNoMoreThan32MiBAndItsWatchesEndCompactedOnceACompactionPassesThem(t *testing.T) {
	s, st := unread(t)
	s.create(st, &pb.WatchCreateRequest{Key: []byte("a"), PrevKv: true, ProgressNotify: true})
	s.create(st, &pb.WatchCreateRequest{Key: []byte("a")})
	s.create(st, &pb.WatchCreateRequest{Key: []byte("b"), ProgressNotify: true})
	head := putMiBs(t, s, "a", 40)

	st.mu.Lock()
	weight := st.weight
	st.mu.Unlock()
	version := mvcc.Weight(&mvccpb.KeyValue{Key: []byte("a"), Value: make([]byte, 1<<20)})
	if weight < streamBounds.weight || weight >= streamBounds.weight+3*version {
		t.Fatalf("a stream not read with 40 versions of 1 MiB for two watches holds %d bytes of versions, want %d and less than one revision more", weight, streamBounds.weight)
	}
	const last = 12
	if held := queued(st); describe(of(held, 0)) != eventsFrom(0, 2, last, "") || describe(of(held, 1)) != eventsFrom(1, 2, last, "") || describe(of(held, 2)) != "2 created" {
		t.Fatalf("a stream not read with 40 versions of 1 MiB for a watch with prev_kv and one without holds %s, want each given the revisions 2 to %d", describe(held), last)
	}

	from := listening(s)
	s.create(from, &pb.WatchCreateRequest{Key: []byte("a"), StartRevision: 2})
	s.fill(from)
	from.mu.Lock()
	took := from.weight
	from.mu.Unlock()
	for r, _ := from.take(); r != nil; r, _ = from.take() {
	}
	from.mu.Lock()
	left := from.weight
	from.mu.Unlock()
	if took < streamBounds.weight || took >= streamBounds.weight+version || left != 0 {
		t.Fatalf("a read of the history for a watch 40 versions of 1 MiB behind took %d bytes of versions and held %d once they were sent, want %d and less than one version more, then none", took, left, streamBounds.weight)
	}

	s.mu.RLock()
	s.periodicProgress(st)
	s.requestedProgress(st)
	s.mu.RUnlock()
	compactAt(t, s, head)
	b := putMiBs(t, s, "b", 1)

	got := read(s, st)
	if want := eventsFrom(0, 2, last, fmt.Sprintf("0 compacted at %d", head)); describe(of(got, 0)) != want {
		t.Fatalf("a watch with prev_kv of a stream read after a compaction passed it got %s, want %s", describe(of(got, 0)), want)
	}
	if want := eventsFrom(1, 2, last, fmt.Sprintf("1 compacted at %d", head)); describe(of(got, 1)) != want {
		t.Fatalf("a watch of a stream read after a compaction passed it got %s, want %s", describe(of(got, 1)), want)
	}
	if want := fmt.Sprintf("2 created, 2 progress, 2 b at %d", b); describe(of(got, 2)) != want {
		t.Fatalf("the watch that was up to date got %s, want %s", describe(of(got, 2)), want)
	}
	if rest := of(got, -1); len(rest) != 0 {
		t.Fatalf("a progress asked for while two watches are behind was answered: %s", describe(rest))
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.watchers) != 1 || st.watchers[2] == nil || st.weight != 0 || st.asked != 0 || st.behind {
		t.Fatalf("a stream read to its end has %d watches, holds %d bytes and %d answers to its requests, behind: %v; want watch 2 alone and nothing", len(st.watchers), st.weight, st.asked, st.behind)
	}
}

func TestAStreamNotReadHolds1024AnswersAndItsWatchReadsOnInOrder(t *testing.T) {
	s, st := unread(t)
	s.create(st, &pb.WatchCreateRequest{Key: []byte("a")})
	k := &kvServer{Server: s}
	var head int64
	put := func() {
		resp, err := k.Put(t.Context(), &pb.PutRequest{Key: []byte("a"), Value: []byte("v")})
		if err != nil {
			t.Fatal(err)
		}
		head = resp.Header.Revision
	}
	for range 3 * streamBounds.answers {
		put()
	}
	if got := len(queued(st)); got != streamBounds.answers {
		t.Fatalf("a stream not read with %d events for its watch holds %d answers, want %d", 3*streamBounds.answers, got, streamBounds.answers)
	}

	s.create(st, &pb.WatchCreateRequest{Key: []byte("b"), ProgressNotify: true})
	for range 3 {
		s.mu.RLock()
		s.periodicProgress(st)
		s.mu.RUnlock()
	}
	if got := len(queued(st)); got != streamBounds.answers+1 {
		t.Fatalf("a full queue took a create and periodic progress to a watch that is up to date: %d answers, want %d", got, streamBounds.answers+1)
	}

	var got []*pb.WatchResponse
	for range 10 {
		r, _ := st.take()
		got = append(got, r)
	}
	put()
	got = append(got, read(s, st)...)
	if want := eventsFrom(0, 2, head, ""); describe(of(got, 0)) != want {
		t.Fatalf("a watch behind, read after a commit found room in its queue, got %s, want %s", describe(of(got, 0)), want)
	}
	if want := "1 created"; describe(of(got, 1)) != want {
		t.Fatalf("the watch of b got %s, want %s", describe(of(got, 1)), want)
	}
}

func TestACreateFarBehindReplaysNothingAndAReadOfTheHistoryLooksAt1024RevisionsAtMost(t *testing.T) {
	s, st := unread(t)
	k := &kvServer{Server: s}
	n := 3 * streamBounds.revisions
	for range n {
		if _, err := k.Put(t.Context(), &pb.PutRequest{Key: []byte("a"), Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}
	s.create(st, &pb.WatchCreateRequest{Key: []byte("none"), StartRevision: 2})
	s.create(st, &pb.WatchCreateRequest{Key: []byte("a"), StartRevision: 2})
	looked := func() (revisions int64, behind bool) {
		st.mu.Lock()
		defer st.mu.Unlock()
		for _, w := range st.watchers {
			revisions += w.next - 2
		}
		return revisions, st.behind
	}
	if revisions, _ := looked(); revisions != 0 || describe(queued(st)) != "0 created, 1 created" {
		t.Fatalf("two creates %d revisions behind looked at %d and queued %s, want none and their two answers", n, revisions, describe(queued(st)))
	}
	s.fill(st)
	if revisions, behind := looked(); revisions == 0 || revisions > int64(streamBounds.revisions) || !behind {
		t.Fatalf("one read of the history for two watches %d revisions behind looked at %d and left the stream behind: %v; want %d at most and true", n, revisions, behind, streamBounds.revisions)
	}
	events := 0
	for range 8 {
		for {
			r, _ := st.take()
			if r == nil {
				break
			}
			events += len(r.Events)
		}
		s.fill(st)
	}
	if revisions, behind := looked(); revisions != int64(2*n) || behind || events != n {
		t.Fatalf("after eight reads the watches looked at %d revisions and got %d events, behind: %v; want %d, %d and false", revisions, events, behind, 2*n, n)
	}
}

func theStream(t *testing.T, n *testNode) *stream {
	t.Helper()
	var st *stream
	eventually(t, "the stream", func() bool {
		n.mu.RLock()
		defer n.mu.RUnlock()
		for s := range n.streams {
			st = s
		}
		return st != nil
	})
	return st
}

func TestASlowWatchGetsEveryEventOnceAndInOrderOnOneStream(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	w, err := pb.NewWatchClient(n.client.ActiveConnection()).Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte("a")}}}); err != nil {
		t.Fatal(err)
	}
	if r, err := w.Recv(); err != nil || !r.Created {
		t.Fatalf("the watch's creation: %v, %v", r, err)
	}
	st := theStream(t, n)
	behind := func() (bool, int) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.behind, len(st.queue)
	}
	value := strings.Repeat("v", 4<<10)
	var head int64
	for i := 0; ; i++ {
		if late, held := behind(); held > streamBounds.answers {
			t.Fatalf("the stream holds %d answers, past the %d its queue takes", held, streamBounds.answers)
		} else if late && i >= 2*streamBounds.answers {
			break
		}
		if i > 16*streamBounds.answers {
			t.Fatal("the watch is not behind")
		}
		put, err := n.client.Put(short(t), "a", value)
		if err != nil {
			t.Fatal(err)
		}
		head = put.Header.Revision
	}
	for want := int64(2); want <= head; want++ {
		r, err := w.Recv()
		if err != nil {
			t.Fatalf("after the event at %d of %d: %v", want-1, head, err)
		}
		if len(r.Events) != 1 || r.Events[0].Kv.ModRevision != want || len(r.Events[0].Kv.Value) != len(value) {
			t.Fatalf("got %s, want the event at %d", describe([]*pb.WatchResponse{r}), want)
		}
	}
	if err := w.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_ProgressRequest{ProgressRequest: &pb.WatchProgressRequest{}}}); err != nil {
		t.Fatal(err)
	}
	if r, err := w.Recv(); err != nil || describe([]*pb.WatchResponse{r}) != "-1 progress" || r.Header.Revision != head {
		t.Fatalf("after every event, a progress asked for: %v, %v; want -1 progress at %d", r, err, head)
	}
}

func TestAWatchNotReadOverTheNetworkGetsWhatItsQueueTookThenCompactedAndAnotherOfItsStreamLivesOn(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	var head int64
	for range 40 {
		put, err := n.client.Put(short(t), "a", string(make([]byte, 1<<20)))
		if err != nil {
			t.Fatal(err)
		}
		head = put.Header.Revision
	}
	w, err := pb.NewWatchClient(n.client.ActiveConnection()).Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []*pb.WatchCreateRequest{{Key: []byte("b")}, {Key: []byte("a"), StartRevision: 2}} {
		if err := w.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: c}}); err != nil {
			t.Fatal(err)
		}
	}
	st := theStream(t, n)
	eventually(t, "the watch from 2 created", func() bool {
		st.mu.Lock()
		defer st.mu.Unlock()
		return len(st.watchers) == 2
	})
	if _, err := n.client.Compact(short(t), head); err != nil {
		t.Fatal(err)
	}
	b, err := n.client.Put(short(t), "b", "v")
	if err != nil {
		t.Fatal(err)
	}
	var got []*pb.WatchResponse
	for len(of(got, 0)) < 2 || len(of(got, 1)) < 2 || !of(got, 1)[len(of(got, 1))-1].Canceled {
		r, err := w.Recv()
		if err != nil {
			t.Fatalf("after %s: %v", describe(got), err)
		}
		got = append(got, r)
	}
	if want := fmt.Sprintf("0 created, 0 b at %d", b.Header.Revision); describe(of(got, 0)) != want {
		t.Fatalf("the watch of b got %s, want %s", describe(of(got, 0)), want)
	}
	two := of(got, 1)
	if want := eventsFrom(1, 2, int64(len(two)-1), fmt.Sprintf("1 compacted at %d", head)); describe(two) != want || len(two)-2 > 32 {
		t.Fatalf("a watch from 2 not read while 40 MiB of its events wait for it, compacted at %d: %s, want 32 events at most, each the next, then compacted", head, describe(two))
	}
}

func TestAWatchIDUsedAgainKeepsItsNewWatch(t *testing.T) {
	s, st := unread(t)
	s.create(st, &pb.WatchCreateRequest{WatchId: 7, Key: []byte("a")})
	head := putMiBs(t, s, "a", 40)
	s.cancel(st, 7)
	s.create(st, &pb.WatchCreateRequest{WatchId: 7, Key: []byte("a")})
	st.mu.Lock()
	again := st.watchers[7]
	st.mu.Unlock()
	compactAt(t, s, head)
	next := putMiBs(t, s, "a", 1)
	if got, want := describe(read(s, st)), eventsFrom(7, 2, 33, fmt.Sprintf("7 canceled, 7 created, 7 a at %d", next)); got != want {
		t.Fatalf("a watch behind, cancelled by its client and made again under its id: %s, want %s", got, want)
	}
	st.mu.Lock()
	kept := st.watchers[7]
	st.mu.Unlock()
	if kept != again {
		t.Fatal("the watch made again under its id is gone")
	}
}

func TestAWatchBehindAtTheOldestRevisionHeldEndsCompactedThere(t *testing.T) {
	s, st := unread(t)
	s.create(st, &pb.WatchCreateRequest{Key: []byte("a")})
	putMiBs(t, s, "a", 40)
	st.mu.Lock()
	place := st.watchers[0].next
	st.mu.Unlock()
	compactAt(t, s, place)
	if got, want := describe(read(s, st)), eventsFrom(0, 2, place-1, fmt.Sprintf("0 compacted at %d", place)); got != want {
		t.Fatalf("a watch behind at %d, compacted there: %s, want %s", place, got, want)
	}
}

func TestACreateRefusedForATakenIDIsAnsweredUnderMinusOne(t *testing.T) {
	s, st := unread(t)
	s.create(st, &pb.WatchCreateRequest{WatchId: 7, Key: []byte("a")})
	putMiBs(t, s, "a", 2)
	s.create(st, &pb.WatchCreateRequest{WatchId: 7, Key: []byte("b")})
	head := putMiBs(t, s, "a", 38)
	compactAt(t, s, head)
	want := "7 created, 7 a at 2, 7 a at 3, -1 refused" + strings.TrimPrefix(eventsFrom(7, 4, 33, fmt.Sprintf("7 compacted at %d", head)), "7 created")
	if got := describe(read(s, st)); got != want {
		t.Fatalf("a watch behind with a create refused for its id among its events: %s, want %s", got, want)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if _, there := st.watchers[7]; there {
		t.Fatal("the watch a compaction passed is still there")
	}
}

func TestAStreamThatAsksAndReadsNoAnswerIsHeldAt128(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	w, err := pb.NewWatchClient(n.client.ActiveConnection()).Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	create := &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{WatchId: 7, Key: []byte("a")}}}
	asks := []*pb.WatchRequest{
		create,
		create,
		{RequestUnion: &pb.WatchRequest_ProgressRequest{ProgressRequest: &pb.WatchProgressRequest{}}},
		{RequestUnion: &pb.WatchRequest_CancelRequest{CancelRequest: &pb.WatchCancelRequest{WatchId: 7}}},
	}
	answers := []string{"7 created", "-1 refused", "-1 progress", "7 canceled"}
	const rounds = 1 << 12
	go func() {
		for i := range rounds * len(asks) {
			if w.Send(asks[i%len(asks)]) != nil {
				return
			}
		}
	}()
	st := theStream(t, n)
	held := func() (asked, queued int) {
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.asked, len(st.queue)
	}
	eventually(t, "the stream held at its bound of answers", func() bool {
		asked, _ := held()
		return asked >= streamBounds.asked
	})
	for range 300 {
		time.Sleep(time.Millisecond)
		if asked, queued := held(); asked > streamBounds.asked || queued > streamBounds.asked {
			t.Fatalf("a stream whose client asks and reads nothing holds %d answers to requests among %d, want %d at most", asked, queued, streamBounds.asked)
		}
	}
	for i := range rounds * len(asks) {
		r, err := w.Recv()
		if err != nil {
			t.Fatalf("answer %d: %v", i, err)
		}
		if got, want := describe([]*pb.WatchResponse{r}), answers[i%len(answers)]; got != want {
			t.Fatalf("answer %d: %s, want %s", i, got, want)
		}
	}
}

func TestAHundredWatchesThatReadOnOneStreamAreNotEndedByCompactionsAtTheHead(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	ctx := t.Context()
	var ws []clientv3.WatchChan
	for range 100 {
		w := n.client.Watch(ctx, "k", clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		if r := <-w; !r.Created {
			t.Fatalf("a watch's creation: %v", r.Err())
		}
		ws = append(ws, w)
	}
	value := strings.Repeat("v", 50<<10)
	for round := range 20 {
		put, err := n.client.Put(ctx, "k", value)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n.client.Compact(ctx, put.Header.Revision); err != nil {
			t.Fatal(err)
		}
		for i, w := range ws {
			if r := next(t, w, fmt.Sprintf("watch %d in round %d", i, round)); len(r.Events) != 1 || r.Events[0].Kv.ModRevision != put.Header.Revision {
				t.Fatalf("watch %d in round %d got %+v", i, round, r)
			}
		}
	}
}

func gigabit(t *testing.T, to string) string {
	t.Helper()
	front, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { front.Close() })
	go func() {
		for {
			c, err := front.Accept()
			if err != nil {
				return
			}
			u, err := net.Dial("tcp", to)
			if err != nil {
				c.Close()
				continue
			}
			go func() {
				_, _ = io.Copy(u, c)
				u.Close()
			}()
			go func() {
				buf := make([]byte, 64<<10)
				began, sent := time.Now(), 0
				for {
					n, err := u.Read(buf)
					if err != nil {
						c.Close()
						return
					}
					if time.Duration(sent)*8 < time.Since(began) {
						began, sent = time.Now(), 0
					}
					sent += n
					time.Sleep(time.Until(began.Add(time.Duration(sent) * 8)))
					if _, err := c.Write(buf[:n]); err != nil {
						return
					}
				}
			}()
		}
	}()
	return front.Addr().String()
}

func TestAWatchThatReadsBehindAGigabitIsNotEndedByCompactionsAtTheHeadAmongLargeValues(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{gigabit(t, strings.TrimPrefix(n.client.Endpoints()[0], "http://"))}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	w := c.Watch(ctx, "/k/", clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
	if r := <-w; !r.Created {
		t.Fatalf("the watch's creation: %v", r.Err())
	}
	const keys = 5
	for round := range 20 {
		value := strings.Repeat(string(rune('a'+round)), 1400<<10)
		var wg sync.WaitGroup
		revs := make(chan int64, keys)
		for i := range keys {
			wg.Go(func() {
				put, err := n.client.Put(ctx, fmt.Sprint("/k/", i), value)
				if err != nil {
					t.Error(err)
					return
				}
				revs <- put.Header.Revision
			})
		}
		wg.Wait()
		close(revs)
		var head int64
		for rev := range revs {
			head = max(head, rev)
		}
		if _, err := n.client.Compact(ctx, head); err != nil {
			t.Fatal(err)
		}
		for got := 0; got < keys; {
			r, ok := <-w
			if !ok || r.Err() != nil {
				t.Fatalf("round %d: the watch ended after %d events: %v", round, got, r.Err())
			}
			got += len(r.Events)
		}
	}
}

func TestTheServerPingsAQuietConnectionAndClosesOneThatDoesNotAnswer(t *testing.T) {
	was := pings
	pings.Time, pings.Timeout = time.Second, time.Second
	t.Cleanup(func() { pings = was })
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	conn, err := net.Dial("tcp", strings.TrimPrefix(n.client.Endpoints()[0], "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte(http2.ClientPreface)); err != nil {
		t.Fatal(err)
	}
	f := http2.NewFramer(conn, conn)
	if err := f.WriteSettings(); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	if err := conn.SetReadDeadline(began.Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var pinged time.Duration
	for {
		frame, err := f.ReadFrame()
		if err != nil {
			if pinged == 0 || isTimeout(err) {
				t.Fatalf("after %v, pinged after %v: %v", time.Since(began), pinged, err)
			}
			return
		}
		switch fr := frame.(type) {
		case *http2.SettingsFrame:
			if !fr.IsAck() {
				if err := f.WriteSettingsAck(); err != nil {
					t.Fatal(err)
				}
			}
		case *http2.PingFrame:
			if pinged == 0 && !fr.IsAck() {
				pinged = time.Since(began)
			}
		case *http2.GoAwayFrame:
			if pinged == 0 {
				t.Fatalf("the connection went away before a ping: %v", fr.ErrCode)
			}
			return
		}
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
