package server

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.kitva.io/kitva/internal/mvcc"
)

type watchServer struct {
	pb.UnimplementedWatchServer
	*Server
}

type watcher struct {
	id               int64
	key, end         []byte
	prevKV, progress bool
	noPut, noDelete  bool
	// start is the revision the watch asked for, 0 for none: no progress goes to it while the visible revision is below
	// it, since a client resumes a watch after the revision of any response but its creation.
	start int64
	// next is the first revision the watch has not been given: past the visible revision for a watch that is up to
	// date, and at or below it for one that is behind, for which its stream reads on from the history.
	next int64
}

// bounds are what a stream's queue holds.
type bounds struct {
	// answers and weight bound what the queue takes events up to: so many answers, and what the versions in its events
	// weigh, each answer's counted. Periodic progress joins it while it holds fewer answers.
	answers int
	weight  int64
	// revisions is how many revisions of the history the stream looks at under the server's lock at a time.
	revisions int
	// asked is how many answers to its requests the queue holds before the stream reads no further request.
	asked int
}

// The weight is two of the largest segments with the values they replace, which a healthy watch may still be
// receiving when a client compacts at the head.
var streamBounds = bounds{answers: 1 << 10, weight: 32 << 20, revisions: 1 << 10, asked: 128}

// The reasons etcd's watch stream gives for a create it refuses, from server/storage/mvcc/watcher.go of etcd v3.7.5.
const (
	emptyRange  = "mvcc: watcher range is empty"
	duplicateID = "mvcc: duplicate watch ID provided on the WatchStream"
)

type unsent struct {
	*pb.WatchResponse
	weight int64
	asked  bool
}

// A stream's queue is filled in the order of the log for each watch, and nothing else sends on the stream: a commit
// fills it, under the server's lock, for the watches that are up to date while it has room, and the stream itself, once
// it has sent it, for those that are behind, from the history. Progress goes only to a watch that is up to date, so a
// response that names a revision always follows every event of its watch up to that revision.
type stream struct {
	wake, room chan struct{}
	bounds     bounds

	// mu guards what follows, and is taken after the server's lock.
	mu       sync.Mutex
	watchers map[int64]*watcher
	nextID   int64
	queue    []unsent
	// weight is what the versions in the queue's events weigh, each answer's counted, and asked how many of its
	// answers answer the stream's requests.
	weight int64
	asked  int
	// behind says that a watch of the stream may be behind.
	behind bool
}

func newStream() *stream {
	return &stream{wake: make(chan struct{}, 1), room: make(chan struct{}, 1), bounds: streamBounds, watchers: map[int64]*watcher{}}
}

func (st *stream) put(r *pb.WatchResponse, asked bool) {
	q := unsent{WatchResponse: r, asked: asked}
	for _, ev := range r.Events {
		q.weight += mvcc.Weight(ev.Kv) + mvcc.Weight(ev.PrevKv)
	}
	st.queue = append(st.queue, q)
	st.weight += q.weight
	if asked {
		st.asked++
	}
	select {
	case st.wake <- struct{}{}:
	default:
	}
}

// take returns the next response of the queue, or none and whether a watch may be behind.
func (st *stream) take() (*pb.WatchResponse, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.queue) == 0 {
		return nil, st.behind
	}
	q := st.queue[0]
	st.queue[0], st.queue = unsent{}, st.queue[1:]
	st.weight -= q.weight
	if q.asked {
		st.asked--
		select {
		case st.room <- struct{}{}:
		default:
		}
	}
	return q.WatchResponse, false
}

func (st *stream) full() bool {
	return len(st.queue) >= st.bounds.answers || st.weight >= st.bounds.weight
}

// reads waits until the queue holds fewer answers to the stream's requests than its bound, as etcd's stream waits on
// its control channel, so that a client that asks and reads nothing is held by gRPC's flow control; false once ctx ends.
func (st *stream) reads(ctx context.Context) bool {
	for {
		st.mu.Lock()
		waits := st.asked >= st.bounds.asked
		st.mu.Unlock()
		if !waits {
			return true
		}
		select {
		case <-st.room:
		case <-ctx.Done():
			return false
		}
	}
}

func (w *watcher) wants(ev *mvccpb.Event) bool {
	if ev.Type == mvccpb.Event_PUT && w.noPut || ev.Type == mvccpb.Event_DELETE && w.noDelete {
		return false
	}
	k := ev.Kv.Key
	switch {
	case len(w.end) == 0:
		return bytes.Equal(k, w.key)
	case len(w.end) == 1 && w.end[0] == 0:
		return bytes.Compare(k, w.key) >= 0
	}
	return bytes.Compare(k, w.key) >= 0 && bytes.Compare(k, w.end) < 0
}

func (w *watcher) response(e entry, header *pb.ResponseHeader) *pb.WatchResponse {
	var events []*mvccpb.Event
	for _, ev := range e.events {
		if !w.wants(ev) {
			continue
		}
		if !w.prevKV && ev.PrevKv != nil {
			ev = &mvccpb.Event{Type: ev.Type, Kv: ev.Kv}
		}
		events = append(events, ev)
	}
	if events == nil {
		return nil
	}
	return &pb.WatchResponse{Header: header, WatchId: w.id, Events: events}
}

// deliver runs under the server's lock, once for each revision the bucket has taken, and gives the revision to each
// watch that is up to date while the queue has room: once it is full, a watch with an event in the revision stays at
// it, behind.
func (st *stream) deliver(e entry, visible int64) {
	st.mu.Lock()
	defer st.mu.Unlock()
	header := &pb.ResponseHeader{ClusterId: clusterID, MemberId: memberID, Revision: visible}
	full := st.full()
	for _, w := range st.watchers {
		if w.next != e.rev {
			continue
		}
		if r := w.response(e, header); r != nil {
			if full {
				st.behind = true
				continue
			}
			st.put(r, false)
		}
		w.next++
	}
}

// fill gives the watches that are behind what the history holds for them, while the queue has room, looking at so
// many revisions at most. A watch whose next revision is at or below the oldest revision held is canceled as etcd
// cancels a watch that a compaction overtook, with that revision, no reason and a header at revision 0; the stream sent
// every event the watch was given before it reads on.
func (s *Server) fill(st *stream) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st.mu.Lock()
	defer st.mu.Unlock()
	st.behind = false
	header, oldest, budget := s.header(), s.kv.Oldest(), st.bounds.revisions
	for id, w := range st.watchers {
		if w.next > s.visible {
			continue
		}
		if w.next <= oldest {
			delete(st.watchers, id)
			st.put(&pb.WatchResponse{Header: &pb.ResponseHeader{ClusterId: clusterID, MemberId: memberID, RaftTerm: header.RaftTerm}, WatchId: id, Canceled: true, CompactRevision: oldest}, false)
			continue
		}
		i, _ := slices.BinarySearchFunc(s.history, w.next, func(e entry, rev int64) int { return cmp.Compare(e.rev, rev) })
		for ; i < len(s.history) && budget > 0 && !st.full(); i, budget = i+1, budget-1 {
			if r := w.response(s.history[i], header); r != nil {
				st.put(r, false)
			}
			w.next = s.history[i].rev + 1
		}
		st.behind = st.behind || w.next <= s.visible
	}
}

// periodicProgress runs under the server's lock, at each tick of the stream's timer.
func (s *Server) periodicProgress(st *stream) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for _, w := range st.watchers {
		if w.progress && s.visible >= w.start && w.next > s.visible && len(st.queue) < st.bounds.answers {
			st.put(&pb.WatchResponse{Header: s.header(), WatchId: w.id}, false)
		}
	}
}

// requestedProgress runs under the server's lock and answers a progress request, which is for the whole stream, unless
// a watch of the stream is behind or the visible revision is below its start: the request is then dropped for good,
// as etcd does.
func (s *Server) requestedProgress(st *stream) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for _, w := range st.watchers {
		if s.visible < w.start || w.next <= s.visible {
			return
		}
	}
	st.put(&pb.WatchResponse{Header: s.header(), WatchId: -1}, true)
}

// create makes a watch; one from a revision already visible is behind, and its stream reads on for it. A create etcd
// refuses is answered under the id -1, with etcd's reason, in etcd's order of checks.
func (s *Server) create(st *stream, c *pb.WatchCreateRequest) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st.mu.Lock()
	defer st.mu.Unlock()
	var refused string
	switch end := c.RangeEnd; {
	case c.StartRevision < 0:
		refused = rpctypes.ErrCompacted.Error()
	case len(end) != 0 && (len(end) != 1 || end[0] != 0) && bytes.Compare(c.Key, end) >= 0:
		refused = emptyRange
	case c.WatchId != 0 && st.watchers[c.WatchId] != nil:
		refused = duplicateID
	}
	if refused != "" {
		st.put(&pb.WatchResponse{Header: s.header(), WatchId: -1, Created: true, Canceled: true, CancelReason: refused}, true)
		return
	}
	id := c.WatchId
	if id == 0 {
		for st.watchers[st.nextID] != nil {
			st.nextID++
		}
		id = st.nextID
		st.nextID++
	}
	start := c.StartRevision
	if start == 0 {
		start = s.visible + 1
	}
	w := &watcher{id: id, key: c.Key, end: c.RangeEnd, start: c.StartRevision, next: start, prevKV: c.PrevKv, progress: c.ProgressNotify}
	for _, f := range c.Filters {
		w.noPut = w.noPut || f == pb.WatchCreateRequest_NOPUT
		w.noDelete = w.noDelete || f == pb.WatchCreateRequest_NODELETE
	}
	st.watchers[id] = w
	st.behind = st.behind || start <= s.visible
	st.put(&pb.WatchResponse{Header: s.header(), WatchId: id, Created: true}, true)
}

// cancel answers a client's cancel of a watch it has, and nothing else, as etcd does.
func (s *Server) cancel(st *stream, id int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.watchers[id] != nil {
		delete(st.watchers, id)
		st.put(&pb.WatchResponse{Header: s.header(), WatchId: id, Canceled: true}, true)
	}
}

// drain sends the queue one response at a time, and reads on from the history each time it is empty and a watch may
// be behind, while the server may still answer reads.
func (s *Server) drain(st *stream, send func(*pb.WatchResponse) error) error {
	for {
		r, behind := st.take()
		switch {
		case r != nil:
			if err := send(r); err != nil {
				return err
			}
		case !behind:
			return nil
		default:
			if err := s.serving(); err != nil {
				return err
			}
			s.fill(st)
		}
	}
}

func (w *watchServer) Watch(g pb.Watch_WatchServer) error {
	s := w.Server
	if err := s.serving(); err != nil {
		return err
	}
	st := newStream()
	s.mu.Lock()
	s.streams[st] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.streams, st)
		s.mu.Unlock()
	}()

	failed := make(chan error, 1)
	go func() {
		for st.reads(g.Context()) {
			r, err := g.Recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				failed <- err
				return
			}
			switch u := r.RequestUnion.(type) {
			case *pb.WatchRequest_CreateRequest:
				s.create(st, u.CreateRequest)
			case *pb.WatchRequest_CancelRequest:
				s.cancel(st, u.CancelRequest.WatchId)
			case *pb.WatchRequest_ProgressRequest:
				s.mu.RLock()
				s.requestedProgress(st)
				s.mu.RUnlock()
			}
		}
	}()

	notify := time.NewTicker(10 * time.Second)
	defer notify.Stop()
	for {
		select {
		case err := <-failed:
			if status.Code(err) == codes.Canceled || g.Context().Err() != nil {
				return nil
			}
			return err
		case <-g.Context().Done():
			return nil
		case <-notify.C:
			s.mu.RLock()
			s.periodicProgress(st)
			s.mu.RUnlock()
		case <-st.wake:
		}
		if err := s.serving(); err != nil {
			return err
		}
		if err := s.drain(st, g.Send); err != nil {
			return err
		}
	}
}
