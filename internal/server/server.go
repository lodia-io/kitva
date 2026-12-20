// Package server answers etcd's v3 API from memory and makes every write durable through a ledger before it
// acknowledges it.
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	grpcprom "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/internal/mvcc"
)

const (
	clusterID = 0x10d1a
	memberID  = 0x57012e
	// Version is the etcd release whose API this speaks; kube-apiserver reads it to decide what it may ask.
	Version = "3.7.0"

	maxBatch = 512
	// maxSegmentBytes closes a segment once its records hold as much, counted as they are evaluated: with one more
	// request it stays under the 8 MiB that the journals' kit proves.
	maxSegmentBytes = 6 << 20

	// maxTxnOps is etcd's default --max-txn-ops, and maxRequestBytes its default --max-request-bytes, beside which gRPC
	// takes grpcOverheadBytes more, as etcd's does.
	maxTxnOps         = 128
	maxRequestBytes   = 1536 << 10
	grpcOverheadBytes = 512 << 10

	storedPerSegment = 4 << 10
	mostSegments     = 20_000
	checkpointBytes  = 64 << 20
)

var (
	errSuperseded = status.Error(codes.Unavailable, "kitva: another writer has taken the log")
	errStopped    = status.Error(codes.Unavailable, "kitva: stopped")
)

const giveBackAfter = 1 << 20

// leastHistory is the most the history's least size is: the weight of the versions that no longer live that is
// never compacted unasked.
const leastHistory = 256 << 20

var freeOSMemory = debug.FreeOSMemory

type Config struct {
	// Ledger is nil for a server that keeps nothing.
	Ledger *ledger.Ledger
	Log    *slog.Logger
	// QuotaBytes, when not zero, is what the versions and leases that live may weigh before what grows the state is
	// refused.
	QuotaBytes int64
	// Memory is the limit on the memory of the process's container, 0 when nothing limits it.
	Memory int64
	// CheckpointSegments is the fewest segments after which a checkpoint is written.
	CheckpointSegments int
	// TLS, when not nil, is how the etcd API is served; nil serves it in plain text.
	TLS *tls.Config
	// GRPCMetrics, when not nil, counts every call the node serves.
	GRPCMetrics *grpcprom.ServerMetrics
}

type entry struct {
	rev    int64
	events []*mvccpb.Event
}

type Server struct {
	Config
	pb.UnimplementedMaintenanceServer
	pb.UnimplementedClusterServer

	// mu guards everything below it. Readers see the state as of visible; versions past it are writes the
	// bucket does not hold yet.
	mu      sync.RWMutex
	kv      *mvcc.Store
	visible int64
	history []entry
	streams map[*stream]struct{}
	expiry  map[int64]time.Time
	// compacting is the revision of the last Compact accepted in the segment being written, which takes effect once
	// the segment is durable, as a write does; 0 for none.
	compacting int64
	// dropped is the bytes of keys and values compactions dropped since memory was last given back.
	dropped int64

	// inFlight is the bytes of the writes that are being read or wait for their answers.
	inFlight      *semaphore.Weighted
	proposals     chan *proposal
	stopped       chan struct{}
	checkpointNow chan chan<- error
	checkpointing atomic.Bool
	overQuota     atomic.Bool
	Checkpoints   atomic.Int64
}

type proposal struct {
	// eval runs under mu and returns what goes to the log, and the events of the revision it made, if any.
	eval   func() ([]*kitvapb.Record, []*mvccpb.Event, error)
	rev    int64
	events []*mvccpb.Event
	err    error
	done   chan struct{}
}

func New(cfg Config) *Server {
	kv := mvcc.New()
	s := &Server{
		Config:        cfg,
		kv:            kv,
		visible:       kv.Rev(),
		streams:       map[*stream]struct{}{},
		expiry:        map[int64]time.Time{},
		proposals:     make(chan *proposal, maxBatch),
		stopped:       make(chan struct{}),
		checkpointNow: make(chan chan<- error),
	}
	// Two at least, since one write that waits for its answer would hold up every other.
	s.inFlight = semaphore.NewWeighted(max(s.least(), 2*largestRequest))
	return s
}

func (s *Server) Register(g *grpc.Server) {
	g.RegisterService(s.kvService(), &kvServer{Server: s})
	pb.RegisterWatchServer(g, &watchServer{Server: s})
	pb.RegisterLeaseServer(g, &leaseServer{Server: s})
	pb.RegisterMaintenanceServer(g, s)
	pb.RegisterClusterServer(g, s)
}

// Restore implements ledger.State.
func (s *Server) Restore(header *kitvapb.CheckpointHeader, leases []*kitvapb.LeaseGrant, kvs []*mvccpb.KeyValue) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kv = mvcc.New()
	for _, l := range leases {
		_ = s.kv.GrantLease(l.Id, l.Ttl)
	}
	for _, kv := range kvs {
		s.kv.Restore(kv)
	}
	s.kv.Restored(header.Revision, header.CompactRevision)
	s.visible, s.history = header.Revision, nil
}

// Replay implements ledger.State.
func (s *Server) Replay(segment *kitvapb.Segment) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range segment.Records {
		switch k := r.Kind.(type) {
		case *kitvapb.Record_Txn:
			s.kv.Apply(k.Txn.Revision, k.Txn.Events)
			s.history = append(s.history, entry{k.Txn.Revision, k.Txn.Events})
		case *kitvapb.Record_LeaseGrant:
			_ = s.kv.GrantLease(k.LeaseGrant.Id, k.LeaseGrant.Ttl)
		case *kitvapb.Record_LeaseRevoke:
			s.kv.DropLease(k.LeaseRevoke.Id)
		case *kitvapb.Record_Compaction:
			s.compact(k.Compaction.Revision)
		}
	}
	s.visible = s.kv.Rev()
}

// Contents implements ledger.ForkState: it gives the state as of the last revision the journal holds.
func (s *Server) Contents() (header *kitvapb.CheckpointHeader, leases []*kitvapb.LeaseGrant, kvs []*mvccpb.KeyValue) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, l := range s.kv.Leases() {
		leases = append(leases, &kitvapb.LeaseGrant{Id: l.ID, Ttl: l.TTL})
	}
	return &kitvapb.CheckpointHeader{Revision: s.visible, CompactRevision: s.kv.CompactRev()}, leases, s.kv.Snapshot(s.visible)
}

// compact applies a durable compaction to the state and to the watch history; one at or below the compacted
// revision changes nothing. Once giveBackAfter bytes were dropped, memory is given back: after the history, which holds
// what was dropped, is trimmed, and from a goroutine of its own, since collecting a large state would hold the committer.
func (s *Server) compact(rev int64) {
	s.dropped += s.kv.Compact(rev)
	keep := 0
	for keep < len(s.history) && s.history[keep].rev <= rev {
		keep++
	}
	s.history = append([]entry(nil), s.history[keep:]...)
	if s.dropped >= giveBackAfter {
		s.dropped = 0
		go freeOSMemory()
	}
}

func (s *Server) header() *pb.ResponseHeader {
	h := &pb.ResponseHeader{ClusterId: clusterID, MemberId: memberID, Revision: s.visible}
	if s.Ledger != nil {
		h.RaftTerm = s.Ledger.Term()
	}
	return h
}

// ended refuses a request to a server that has been replaced or has stopped.
func (s *Server) ended() error {
	select {
	case <-s.stopped:
		return errStopped
	default:
		return nil
	}
}

// lapsed refuses an answer that only a valid lock makes good, one that no append of this server fences.
func (s *Server) lapsed() error {
	if s.Ledger != nil && !s.Ledger.Valid() {
		return rpctypes.ErrGRPCNoLeader
	}
	return nil
}

// serving refuses a request this server may not answer: it has been replaced, or its lock has run out.
func (s *Server) serving() error {
	if err := s.ended(); err != nil {
		return err
	}
	return s.lapsed()
}

// writable refuses a write this server would not land: it has been replaced or has stopped, or it is stuck behind an
// append. It asks nothing of the lock, since a write is fenced by its append.
func (s *Server) writable() error {
	if err := s.ended(); err != nil {
		return err
	}
	if s.Ledger != nil && s.Ledger.Stuck() {
		return rpctypes.ErrGRPCNoLeader
	}
	return nil
}

// Leads says whether this server answers reads and takes writes now.
func (s *Server) Leads() bool { return s.writable() == nil && s.lapsed() == nil }

// propose has eval evaluated in a batch and returns once its segment may be answered; commit asks the lock for a
// segment that appends nothing.
func (s *Server) propose(ctx context.Context, eval func() ([]*kitvapb.Record, []*mvccpb.Event, error)) error {
	if err := s.writable(); err != nil {
		return err
	}
	p := &proposal{eval: eval, done: make(chan struct{})}
	select {
	case s.proposals <- p:
	case <-s.stopped:
		return errStopped
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
	select {
	case <-p.done:
		return p.err
	case <-s.stopped:
		// Run closes stopped only after its last batch was answered, so this proposal was never evaluated.
		select {
		case <-p.done:
			return p.err
		default:
			return errStopped
		}
	}
}

// Run commits proposals until ctx ends or the ledger is lost. Leases start a full time to live from now, since nobody
// kept time between the writer before this one and it.
func (s *Server) Run(ctx context.Context) error {
	defer close(s.stopped)
	s.mu.Lock()
	for _, l := range s.kv.Leases() {
		s.expiry[l.ID] = time.Now().Add(time.Duration(l.TTL) * time.Second)
	}
	s.mu.Unlock()
	var lost <-chan struct{}
	if s.Ledger != nil {
		lost = s.Ledger.Lost()
	}
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		var batch []*proposal
		select {
		case <-ctx.Done():
			return nil
		case done := <-s.checkpointNow:
			s.checkpoint(ctx, done)
			continue
		case <-lost:
			return ledger.ErrFenced
		case <-tick.C:
			batch = s.expired()
			if len(batch) == 0 {
				continue
			}
		case p := <-s.proposals:
			batch = []*proposal{p}
		}
	fill:
		for len(batch) < maxBatch {
			select {
			case p := <-s.proposals:
				batch = append(batch, p)
			default:
				break fill
			}
		}
		rest, err := s.commit(ctx, batch)
		if err == nil {
			if p := s.overgrown(); p != nil {
				rest, err = s.commit(ctx, []*proposal{p})
			}
		}
		if err != nil {
			if ledger.Canceled(ctx, err) {
				for _, p := range rest {
					p.err = errStopped
					close(p.done)
				}
				return nil
			}
			s.fail(rest)
			return err
		}
		s.checkpoint(ctx, nil)
	}
}

// commit evaluates a batch one segment at a time: it evaluates proposals until their records hold maxSegmentBytes,
// appends them and answers them, and only then evaluates the rest. An append proves that no other writer had written
// before it, so everything evaluated beside it holds; a segment that appends nothing, which only the last of a batch
// can be, its answers all reads, an error among them, is answered only if the lock is still valid once it was
// evaluated. When an append fails it returns what it has not answered, which nobody may read as written.
func (s *Server) commit(ctx context.Context, batch []*proposal) ([]*proposal, error) {
	for len(batch) > 0 {
		var records []*kitvapb.Record
		n, size := 0, 0
		s.mu.Lock()
		for ; n < len(batch) && size < maxSegmentBytes; n++ {
			p := batch[n]
			var recs []*kitvapb.Record
			recs, p.events, p.err = p.eval()
			p.rev = s.kv.Rev()
			for _, r := range recs {
				size += proto.Size(r)
			}
			records = append(records, recs...)
		}
		last := s.kv.Rev()
		s.mu.Unlock()
		segment := batch[:n]
		if len(records) == 0 {
			if err := s.lapsed(); err != nil {
				for _, p := range segment {
					p.err = err
				}
			}
		} else if s.Ledger != nil {
			if err := s.Ledger.Append(ctx, records); err != nil {
				return batch, err
			}
		}
		s.mu.Lock()
		s.visible = last
		for _, p := range segment {
			if len(p.events) > 0 {
				e := entry{p.rev, p.events}
				s.history = append(s.history, e)
				for st := range s.streams {
					st.deliver(e, last)
				}
			}
		}
		if s.compacting != 0 {
			s.compact(s.compacting)
			s.compacting = 0
		}
		s.mu.Unlock()
		for _, p := range segment {
			close(p.done)
		}
		batch = batch[n:]
	}
	return nil, nil
}

// fail answers the proposals of a batch that a server which lost its ledger evaluated and did not write as superseded:
// none of them may be answered as written.
func (s *Server) fail(batch []*proposal) {
	for _, p := range batch {
		p.err = errSuperseded
		close(p.done)
	}
}

func txnRecord(rev int64, events []*mvccpb.Event) *kitvapb.Record {
	bare := make([]*mvccpb.Event, len(events))
	for i, ev := range events {
		bare[i] = &mvccpb.Event{Type: ev.Type, Kv: ev.Kv}
	}
	return &kitvapb.Record{Kind: &kitvapb.Record_Txn{Txn: &kitvapb.Txn{Revision: rev, Events: bare}}}
}

// room refuses what would grow the state past the quota: a transaction that adds a key once it would pass it, and
// one that only updates, or a grant, once it would pass it and a sixteenth, so that a node's heartbeat and the API
// server's compact_rev_key, which change by a byte or two, go on there. What does not grow the state is never refused.
// It runs under mu.
func (s *Server) room(growth int64, adds bool) error {
	if s.QuotaBytes <= 0 || growth <= 0 {
		return nil
	}
	limit := s.QuotaBytes
	if !adds {
		limit += s.QuotaBytes / 16
	}
	if s.kv.InUse()+growth > limit {
		return rpctypes.ErrGRPCNoSpace
	}
	return nil
}

// holdsPastTheQuota warns, once, that the node holds more than its quota.
func (s *Server) holdsPastTheQuota(ctx context.Context) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.QuotaBytes > 0 && s.kv.InUse() > s.QuotaBytes && s.overQuota.CompareAndSwap(false, true) {
		s.Log.WarnContext(ctx, "the state weighs more than the quota", "weight", s.kv.InUse(), "quota", s.QuotaBytes)
	}
}

// least is the history's least size, and what the writes in flight may take: an eighth of the container's memory,
// leastHistory at most.
func (s *Server) least() int64 {
	if s.Memory > 0 {
		return min(leastHistory, s.Memory/8)
	}
	return leastHistory
}

// overgrown proposes a compaction once the history weighs more than its least size and half of what lives: at the
// revision by which its oldest half was replaced, which the watch history, holding each version that a compaction drops,
// tells.
func (s *Server) overgrown() *proposal {
	s.mu.RLock()
	defer s.mu.RUnlock()
	live, history := s.kv.Weights()
	if history <= max(s.least(), live/2) {
		return nil
	}
	var rev, drop int64
	for _, e := range s.history {
		rev = e.rev
		for _, ev := range e.events {
			drop += mvcc.Weight(ev.PrevKv)
			if ev.Type == mvccpb.DELETE {
				drop += mvcc.Weight(ev.Kv)
			}
		}
		if drop >= history/2 {
			break
		}
	}
	s.Log.Info("the history outweighs its bound and is compacted", "weight", history, "revision", rev)
	return &proposal{eval: s.compaction(rev, &pb.CompactionResponse{}), done: make(chan struct{})}
}

// compaction is a Compact's evaluation: a record of the log, at its place in its segment, which takes effect once its
// segment is durable, as a write does.
func (s *Server) compaction(rev int64, out *pb.CompactionResponse) func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
	return func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
		if rev > s.kv.Rev() {
			return nil, nil, rpctypes.ErrGRPCFutureRev
		}
		if rev <= max(s.kv.CompactRev(), s.compacting) {
			return nil, nil, rpctypes.ErrGRPCCompacted
		}
		s.compacting = rev
		out.Header = s.header()
		out.Header.Revision = s.kv.Rev()
		return []*kitvapb.Record{{Kind: &kitvapb.Record_Compaction{Compaction: &kitvapb.Compaction{Revision: rev}}}}, nil, nil
	}
}

func (s *Server) revoke(id int64) func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
	return func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
		events, err := s.kv.RevokeLease(id)
		if err != nil {
			return nil, nil, err
		}
		delete(s.expiry, id)
		var records []*kitvapb.Record
		if len(events) > 0 {
			records = append(records, txnRecord(s.kv.Rev(), events))
		}
		return append(records, &kitvapb.Record{Kind: &kitvapb.Record_LeaseRevoke{LeaseRevoke: &kitvapb.LeaseRevoke{Id: id}}}), events, nil
	}
}

// expired proposes a revoke of each lease whose time has run out. Its end is judged again as the revoke is evaluated:
// a keepalive may renew it while its batch waits for a segment before it.
func (s *Server) expired() []*proposal {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var batch []*proposal
	now := time.Now()
	for id, at := range s.expiry {
		if now.After(at) {
			revoke := s.revoke(id)
			batch = append(batch, &proposal{eval: func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
				if at, ok := s.expiry[id]; !ok || !time.Now().After(at) {
					return nil, nil, nil
				}
				return revoke()
			}, done: make(chan struct{})})
		}
	}
	return batch
}

// Checkpoint writes a checkpoint now and then collects what it lets go; it returns once a collection that listed the
// checkpoint is over, and its error may be the collection's, with the checkpoint written.
func (s *Server) Checkpoint(ctx context.Context) error {
	if s.Ledger == nil {
		return errors.New("kitva: nothing is kept, so there is nothing to checkpoint")
	}
	done := make(chan error, 1)
	select {
	case s.checkpointNow <- done:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// due says whether the log since the last checkpoint has grown as much as a checkpoint costs, which is as much as the
// state is large: a segment more for each storedPerSegment bytes the last one stored, mostSegments at most, or as many
// bytes as it held before compression.
func (s *Server) due(segments, size, stored, raw int) bool {
	every := s.CheckpointSegments
	return segments >= max(every, min(mostSegments, every+stored/storedPerSegment)) || size >= max(checkpointBytes, raw)
}

// checkpoint writes a checkpoint once the log after the last one is long enough, or when done is given, and then asks
// for a collection, which only done waits for. The committer calls it between two batches, where the state and the
// log's end agree; the upload runs beside it.
func (s *Server) checkpoint(ctx context.Context, done chan<- error) {
	if s.Ledger == nil {
		return
	}
	if done == nil && !s.due(s.Ledger.SinceCheckpoint()) {
		return
	}
	if !s.checkpointing.CompareAndSwap(false, true) {
		if done != nil {
			done <- errors.New("kitva: a checkpoint is being written")
		}
		return
	}
	header, leases, kvs := s.Contents()
	at := s.Ledger.Cut()
	go func() {
		err := s.Ledger.Checkpoint(ctx, at, header, leases, kvs)
		switch {
		case err == nil:
			s.Checkpoints.Add(1)
		case ledger.Canceled(ctx, err):
			s.Log.InfoContext(ctx, "checkpoint not written: the node stops")
		default:
			s.Log.WarnContext(ctx, "checkpoint failed", "err", err)
		}
		s.checkpointing.Store(false)
		if done == nil {
			if err == nil {
				s.Ledger.CollectSoon(ctx)
			}
			return
		}
		if err == nil {
			err = s.Ledger.Collect(ctx)
		}
		done <- err
	}()
}

// Stats is what the metrics page shows.
func (s *Server) Stats() (rev int64, keys int, live int64, leases int, history int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, history = s.kv.Weights()
	return s.visible, s.kv.Keys(), s.kv.InUse(), len(s.kv.Leases()), history
}

func (s *Server) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	if err := s.serving(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := &pb.StatusResponse{Header: s.header(), Version: Version, DbSize: s.kv.InUse(), DbSizeInUse: s.kv.InUse(), DbSizeQuota: s.QuotaBytes, Leader: memberID}
	if s.Ledger != nil {
		out.RaftIndex, out.RaftAppliedIndex, out.RaftTerm = s.Ledger.Loaded(), s.Ledger.Loaded(), s.Ledger.Term()
	}
	return out, nil
}

func (s *Server) Alarm(context.Context, *pb.AlarmRequest) (*pb.AlarmResponse, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return &pb.AlarmResponse{Header: s.header()}, nil
}

func (s *Server) Defragment(context.Context, *pb.DefragmentRequest) (*pb.DefragmentResponse, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return &pb.DefragmentResponse{Header: s.header()}, nil
}

func (s *Server) MemberList(context.Context, *pb.MemberListRequest) (*pb.MemberListResponse, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return &pb.MemberListResponse{Header: s.header(), Members: []*pb.Member{{ID: memberID, Name: "kitva"}}}, nil
}
