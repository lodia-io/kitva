package server

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

type made struct {
	delete     bool
	key        string
	rev, prev  int64
	size, was  int
	prevExists bool
}

type checked struct {
	req     *pb.WatchCreateRequest
	start   int64
	pos     int
	reached int64
}

func (w *checked) wants(ev made) bool {
	for _, f := range w.req.Filters {
		if f == pb.WatchCreateRequest_NOPUT && !ev.delete || f == pb.WatchCreateRequest_NODELETE && ev.delete {
			return false
		}
	}
	key, end := string(w.req.Key), string(w.req.RangeEnd)
	switch end {
	case "":
		return ev.key == key
	case "\x00":
		return ev.key >= key
	}
	return ev.key >= key && ev.key < end
}

func (w *checked) next(log [][]made) []made {
	for ; w.pos < len(log); w.pos++ {
		if log[w.pos][0].rev < w.start {
			continue
		}
		var events []made
		for _, ev := range log[w.pos] {
			if w.wants(ev) {
				events = append(events, ev)
			}
		}
		if events != nil {
			return events
		}
	}
	return nil
}

type client struct {
	st      *stream
	creates []*pb.WatchCreateRequest
	got     []*pb.WatchResponse
	behind  int
	most    int
}

func TestEveryWatchGetsEachOfItsRevisionsOnceWholeAndInOrderOrAPrefixAndCompacted(t *testing.T) {
	for _, compacting := range []bool{false, true} {
		t.Run(fmt.Sprint("compacting=", compacting), func(t *testing.T) { everyWatch(t, compacting, rand.Uint64()) })
	}
}

func everyWatch(t *testing.T, compacting bool, seed uint64) {
	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("seed %d: %s", seed, fmt.Sprintf(format, args...))
	}
	small := bounds{answers: 32, weight: 8 << 10, revisions: 16, asked: 4}
	const most = 24
	s := New(Config{Log: testLog()})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = s.Run(ctx) }()
	k := &kvServer{Server: s}
	key := func(r *rand.Rand) string { return fmt.Sprint("k", r.IntN(8)) }

	var mu sync.Mutex
	moved := sync.NewCond(&mu)
	var wrote int64
	writing := true
	head := func() int64 {
		mu.Lock()
		defer mu.Unlock()
		return wrote
	}
	reach := func(rev int64) bool {
		mu.Lock()
		defer mu.Unlock()
		for writing && wrote < rev {
			moved.Wait()
		}
		return writing
	}
	var asking atomic.Bool
	asking.Store(true)
	clients := make([]*client, 4)
	var asked, sent sync.WaitGroup
	for i := range clients {
		c := &client{st: newStream()}
		c.st.bounds = small
		clients[i] = c
		s.mu.Lock()
		s.streams[c.st] = struct{}{}
		s.mu.Unlock()
		asked.Go(func() {
			r := rand.New(rand.NewPCG(seed, uint64(2*i)))
			for next := int64(0); reach(next) && c.st.reads(ctx); next += r.Int64N(8) {
				c.st.mu.Lock()
				watching := len(c.st.watchers)
				c.st.mu.Unlock()
				switch pick := r.IntN(10); {
				case pick < 5 && watching < most:
					s.mu.RLock()
					visible, oldest := s.visible, s.kv.Oldest()
					s.mu.RUnlock()
					req := &pb.WatchCreateRequest{Key: []byte(key(r)), PrevKv: r.IntN(2) == 0, ProgressNotify: r.IntN(2) == 0}
					switch r.IntN(4) {
					case 0:
						req.RangeEnd = []byte("k6")
					case 1:
						req.RangeEnd = []byte{0}
					}
					switch r.IntN(4) {
					case 0:
						req.Filters = []pb.WatchCreateRequest_FilterType{pb.WatchCreateRequest_NOPUT}
					case 1:
						req.Filters = []pb.WatchCreateRequest_FilterType{pb.WatchCreateRequest_NODELETE}
					}
					switch r.IntN(3) {
					case 0:
						req.StartRevision = max(1, oldest-4+r.Int64N(visible-oldest+5))
					case 1:
						req.StartRevision = visible + 1 + r.Int64N(40)
					}
					if len(c.creates) > 0 && r.IntN(8) == 0 {
						req.WatchId = 1 + r.Int64N(int64(len(c.creates)))
					}
					c.creates = append(c.creates, req)
					s.create(c.st, req)
				case pick < 8 && len(c.creates) > 0:
					s.cancel(c.st, 1+r.Int64N(int64(len(c.creates))))
				default:
					s.mu.RLock()
					s.requestedProgress(c.st)
					s.mu.RUnlock()
				}
			}
		})
		sent.Go(func() {
			r := rand.New(rand.NewPCG(seed, uint64(2*i+1)))
			var pause, pauses int64
			for {
				done := !asking.Load()
				if !done && r.IntN(4) == 0 {
					s.mu.RLock()
					s.periodicProgress(c.st)
					s.mu.RUnlock()
				}
				_ = s.drain(c.st, func(resp *pb.WatchResponse) error {
					c.got = append(c.got, resp)
					c.st.mu.Lock()
					c.most = max(c.most, len(c.st.queue))
					if c.st.behind {
						c.behind++
					}
					c.st.mu.Unlock()
					if now := head(); now >= pause {
						pauses++
						n := r.Int64N(40)
						if pauses%16 == 0 {
							n = 600 + r.Int64N(600)
						}
						reach(now + n)
						pause = now + n + r.Int64N(100)
					}
					if r.IntN(25) == 0 {
						s.mu.RLock()
						s.periodicProgress(c.st)
						s.mu.RUnlock()
					}
					return nil
				})
				if done {
					return
				}
				select {
				case <-c.st.wake:
				case <-time.After(time.Millisecond):
				}
			}
		})
	}

	var log [][]made
	var highest int64
	type version struct {
		rev  int64
		size int
	}
	live := map[string]version{}
	r := rand.New(rand.NewPCG(seed, 100))
	put := func(key string, events *[]made) *pb.RequestOp {
		size := r.IntN(600)
		was, ok := live[key]
		*events = append(*events, made{key: key, prev: was.rev, was: was.size, prevExists: ok, size: size})
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(key), Value: make([]byte, size)}}}
	}
	for range 10000 {
		var events []made
		var rev int64
		switch pick := r.IntN(100); {
		case pick < 80:
			ops := []*pb.RequestOp{put(key(r), &events)}
			if pick >= 70 {
				if other := key(r); other != events[0].key {
					ops = append(ops, put(other, &events))
				}
			}
			resp, err := k.Txn(ctx, &pb.TxnRequest{Success: ops})
			if err != nil {
				fail("%v", err)
			}
			rev = resp.Header.Revision
		default:
			from, end := key(r), []byte(nil)
			if pick >= 95 {
				from, end = "k0", []byte("k4")
			}
			resp, err := k.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte(from), RangeEnd: end})
			if err != nil {
				fail("%v", err)
			}
			for _, key := range []string{"k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"} {
				if was, ok := live[key]; ok && (key == from || end != nil && key >= from && key < string(end)) {
					events = append(events, made{delete: true, key: key, prev: was.rev, was: was.size, prevExists: true})
				}
			}
			if resp.Deleted != int64(len(events)) {
				fail("a delete of %s took %d keys, want %d", from, resp.Deleted, len(events))
			}
			rev = resp.Header.Revision
		}
		if len(events) == 0 {
			continue
		}
		for i := range events {
			events[i].rev = rev
			if events[i].delete {
				delete(live, events[i].key)
			} else {
				live[events[i].key] = version{rev, events[i].size}
			}
		}
		log = append(log, events)
		if compacting && len(log)%20 == 0 && len(log) <= 8000 {
			to := rev - 100 - r.Int64N(1500)
			if _, err := k.Compact(ctx, &pb.CompactionRequest{Revision: to}); err == nil {
				highest = to
			}
		}
		mu.Lock()
		wrote = rev
		mu.Unlock()
		moved.Broadcast()
		runtime.Gosched()
	}
	mu.Lock()
	writing = false
	mu.Unlock()
	moved.Broadcast()
	asked.Wait()
	asking.Store(false)
	sent.Wait()

	var created, whole, cancels, ended, progress, refused, reused, behind int
	for i, c := range clients {
		active, gone := map[int64]*checked{}, map[int64]bool{}
		creates := c.creates
		at := 0
		wrong := func(format string, args ...any) {
			t.Helper()
			fail("stream %d, answer %d: %s\nafter: %s", i, at, fmt.Sprintf(format, args...), describe(c.got[max(at-6, 0):at+1]))
		}
		for ; at < len(c.got); at++ {
			resp := c.got[at]
			w := active[resp.WatchId]
			switch {
			case resp.Created:
				if len(creates) == 0 {
					wrong("an answer to a create not asked for")
				}
				req := creates[0]
				creates = creates[1:]
				empty := len(req.RangeEnd) > 0 && string(req.RangeEnd) != "\x00" && string(req.Key) >= string(req.RangeEnd)
				if resp.Canceled {
					if resp.WatchId != -1 || empty && resp.CancelReason != emptyRange || !empty && (req.WatchId == 0 || active[req.WatchId] == nil || resp.CancelReason != duplicateID) {
						wrong("a create of the id %d from %s to %s refused as %d: %q", req.WatchId, req.Key, req.RangeEnd, resp.WatchId, resp.CancelReason)
					}
					refused++
					continue
				}
				if empty || w != nil || req.WatchId != 0 && resp.WatchId != req.WatchId {
					wrong("a watch from %s to %s made under the id %d, asked for %d, which is taken: %v", req.Key, req.RangeEnd, resp.WatchId, req.WatchId, w != nil)
				}
				if req.WatchId != 0 && gone[req.WatchId] {
					reused++
				}
				created++
				w = &checked{req: req, start: req.StartRevision}
				if w.start == 0 {
					w.start = resp.Header.Revision + 1
				}
				active[resp.WatchId] = w
			case w == nil && resp.WatchId != -1:
				wrong("an answer to a watch that is not there")
			case resp.Canceled && resp.CompactRevision != 0:
				if !compacting && resp.CompactRevision > 0 || resp.CancelReason != "" || resp.Header.Revision != 0 {
					wrong("a watch ended compacted at %d: %q", resp.CompactRevision, resp.CancelReason)
				}
				if resp.CompactRevision < max(w.start, w.reached+1) || resp.CompactRevision > highest {
					wrong("a watch from %d that reached %d ended compacted at %d, with %d compacted", w.start, w.reached, resp.CompactRevision, highest)
				}
				delete(active, resp.WatchId)
				gone[resp.WatchId] = true
				ended++
			case resp.Canceled:
				delete(active, resp.WatchId)
				gone[resp.WatchId] = true
				cancels++
			case len(resp.Events) == 0:
				progress++
				for id, w := range active {
					if resp.WatchId != -1 && resp.WatchId != id {
						continue
					}
					if resp.WatchId != -1 && !w.req.ProgressNotify {
						wrong("a periodic progress to watch %d, which did not ask for it", id)
					}
					if next := w.next(log); len(next) > 0 && next[0].rev <= resp.Header.Revision || resp.Header.Revision < w.req.StartRevision {
						wrong("a progress at %d to watch %d from %d, which still has the events of %v to get", resp.Header.Revision, id, w.req.StartRevision, next)
					}
					w.reached = max(w.reached, resp.Header.Revision)
				}
			default:
				want := w.next(log)
				if len(want) != len(resp.Events) {
					wrong("watch %d got %d events at %d, want %+v", resp.WatchId, len(resp.Events), resp.Events[0].Kv.ModRevision, want)
				}
				for j, ev := range resp.Events {
					if string(ev.Kv.Key) != want[j].key || ev.Kv.ModRevision != want[j].rev || (ev.Type == mvccpb.DELETE) != want[j].delete || len(ev.Kv.Value) != want[j].size {
						wrong("watch %d got %v of %s at %d of %d bytes, want %+v", resp.WatchId, ev.Type, ev.Kv.Key, ev.Kv.ModRevision, len(ev.Kv.Value), want[j])
					}
					switch p := ev.PrevKv; {
					case !w.req.PrevKv || !want[j].prevExists:
						if p != nil {
							wrong("watch %d (prev_kv %v) got the version of %s at %d before the event at %d", resp.WatchId, w.req.PrevKv, p.Key, p.ModRevision, ev.Kv.ModRevision)
						}
					case p == nil || p.ModRevision != want[j].prev || len(p.Value) != want[j].was:
						wrong("watch %d got the event at %d with the version before it %v, want the one at %d of %d bytes", resp.WatchId, ev.Kv.ModRevision, p, want[j].prev, want[j].was)
					}
				}
				w.reached = want[0].rev
				w.pos++
			}
		}
		for id, w := range active {
			if next := w.next(log); next != nil {
				fail("stream %d: watch %d from %d never got the events at %d", i, id, w.start, next[0].rev)
			}
			whole++
		}
		c.st.mu.Lock()
		if c.st.weight != 0 || c.st.asked != 0 || len(c.st.queue) != 0 || c.st.behind {
			fail("stream %d read to its end holds %d answers, %d of them to requests, that weigh %d, behind: %v", i, len(c.st.queue), c.st.asked, c.st.weight, c.st.behind)
		}
		c.st.mu.Unlock()
		if limit := small.answers + 2*most + small.asked + 1; c.most > limit {
			fail("stream %d held %d answers, want %d at most", i, c.most, limit)
		}
		behind += c.behind
	}
	t.Logf("seed %d: %d revisions; %d watches, %d read to the head, %d cancelled by their clients, %d ended compacted; %d creates refused, %d ids used again; %d progress; behind at %d answers", seed, len(log), created, whole, cancels, ended, refused, reused, progress, behind)
	if created < 1000 || whole < 20 || cancels < 700 || refused == 0 || reused < 35 || progress < 300 || behind < 40000 || compacting && ended < 250 {
		fail("the run did not exercise what it is for")
	}
}
