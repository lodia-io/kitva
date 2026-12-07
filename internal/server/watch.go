package server

import (
	"bytes"
	"sync"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// maxQueued is how many responses a stream may hold unsent before it is ended; the client then opens another
// and resumes each watch after the last revision it received.
const maxQueued = 1 << 20

type watchServer struct {
	pb.UnimplementedWatchServer
	*Server
}

type watcher struct {
	id               int64
	key, end         []byte
	prevKV, progress bool
	noPut, noDelete  bool
}

// A stream's queue is filled under the server's lock, in the order of the log, and nothing else sends on the
// stream: so a response that names a revision always follows every event up to that revision.
type stream struct {
	watchers map[int64]*watcher
	nextID   int64

	mu     sync.Mutex
	queue  []*pb.WatchResponse
	wake   chan struct{}
	broken bool
}

func (st *stream) push(r *pb.WatchResponse) {
	st.mu.Lock()
	if len(st.queue) >= maxQueued {
		st.broken = true
	} else {
		st.queue = append(st.queue, r)
	}
	st.mu.Unlock()
	select {
	case st.wake <- struct{}{}:
	default:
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

// deliver runs under the server's lock, once for each revision the bucket has taken.
func (st *stream) deliver(e entry, visible int64) {
	header := &pb.ResponseHeader{ClusterId: clusterID, MemberId: memberID, Revision: visible}
	for _, w := range st.watchers {
		if r := w.response(e, header); r != nil {
			st.push(r)
		}
	}
}

func (s *Server) create(st *stream, c *pb.WatchCreateRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := c.WatchId
	if id == 0 {
		for st.nextID++; st.watchers[st.nextID] != nil; st.nextID++ {
		}
		id = st.nextID
	} else if st.watchers[id] != nil {
		st.push(&pb.WatchResponse{Header: s.header(), WatchId: id, Created: true, Canceled: true, CancelReason: rpctypes.ErrGRPCDuplicateKey.Error()})
		return
	}
	start := c.StartRevision
	if start == 0 {
		start = s.visible + 1
	}
	if start <= s.kv.CompactRev() {
		st.push(&pb.WatchResponse{Header: s.header(), WatchId: id, Created: true})
		st.push(&pb.WatchResponse{Header: s.header(), WatchId: id, Canceled: true, CompactRevision: s.kv.CompactRev(), CancelReason: rpctypes.ErrGRPCCompacted.Error()})
		return
	}
	w := &watcher{id: id, key: c.Key, end: c.RangeEnd, prevKV: c.PrevKv, progress: c.ProgressNotify}
	for _, f := range c.Filters {
		w.noPut = w.noPut || f == pb.WatchCreateRequest_NOPUT
		w.noDelete = w.noDelete || f == pb.WatchCreateRequest_NODELETE
	}
	st.watchers[id] = w
	st.push(&pb.WatchResponse{Header: s.header(), WatchId: id, Created: true})
	for _, e := range s.history {
		if e.rev >= start {
			if r := w.response(e, s.header()); r != nil {
				st.push(r)
			}
		}
	}
}

func (w *watchServer) Watch(g pb.Watch_WatchServer) error {
	s := w.Server
	if err := s.serving(); err != nil {
		return err
	}
	st := &stream{watchers: map[int64]*watcher{}, wake: make(chan struct{}, 1)}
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
		for {
			r, err := g.Recv()
			if err != nil {
				failed <- err
				return
			}
			switch u := r.RequestUnion.(type) {
			case *pb.WatchRequest_CreateRequest:
				s.create(st, u.CreateRequest)
			case *pb.WatchRequest_CancelRequest:
				s.mu.Lock()
				if st.watchers[u.CancelRequest.WatchId] != nil {
					delete(st.watchers, u.CancelRequest.WatchId)
					st.push(&pb.WatchResponse{Header: s.header(), WatchId: u.CancelRequest.WatchId, Canceled: true})
				}
				s.mu.Unlock()
			case *pb.WatchRequest_ProgressRequest:
				s.mu.RLock()
				st.push(&pb.WatchResponse{Header: s.header(), WatchId: -1})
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
			for _, w := range st.watchers {
				if w.progress {
					st.push(&pb.WatchResponse{Header: s.header(), WatchId: w.id})
				}
			}
			s.mu.RUnlock()
		case <-st.wake:
		}
		if err := s.serving(); err != nil {
			return err
		}
		for {
			st.mu.Lock()
			queue, broken := st.queue, st.broken
			st.queue = nil
			st.mu.Unlock()
			if broken {
				return status.Error(codes.ResourceExhausted, "kitva: the watch stream fell too far behind")
			}
			if len(queue) == 0 {
				break
			}
			for _, r := range queue {
				if err := g.Send(r); err != nil {
					return err
				}
			}
		}
	}
}
