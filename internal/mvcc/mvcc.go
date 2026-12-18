// Package mvcc is Kitva's state: every key with its versions back to the oldest revision held, held in memory.
// It is not safe for concurrent use; the server guards it.
package mvcc

import (
	"bytes"
	"errors"
	"slices"

	"github.com/google/btree"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errNested = status.Error(codes.Unimplemented, "kitva: a transaction inside a transaction is not supported")

// A deleted key's version has Version 0, as in etcd.
type item struct {
	key  []byte
	vers []*mvccpb.KeyValue
}

type Lease struct {
	ID, TTL int64
	keys    map[string]struct{}
}

type Store struct {
	tree       *btree.BTreeG[*item]
	rev        int64
	compactRev int64
	leases     map[int64]*Lease
	liveBytes  int64
	// weight is what every version held weighs, and liveWeight what those that live weigh.
	weight, liveWeight int64
	liveKeys           int
	// restored is the revision of the checkpoint the store was restored from: nothing older is held, whatever was
	// compacted.
	restored int64
}

// New returns an empty store at revision 1, where etcd's begins: kube-apiserver refuses a store at revision 0.
func New() *Store {
	return &Store{
		rev:    1,
		tree:   btree.NewG(32, func(a, b *item) bool { return bytes.Compare(a.key, b.key) < 0 }),
		leases: map[int64]*Lease{},
	}
}

func (s *Store) Rev() int64        { return s.rev }
func (s *Store) CompactRev() int64 { return s.compactRev }
func (s *Store) LiveBytes() int64  { return s.liveBytes }
func (s *Store) Keys() int         { return s.liveKeys }

// Oldest is the oldest revision the store can read: the compacted revision, or the restored one if that is later.
func (s *Store) Oldest() int64 { return max(s.compactRev, s.restored) }

func (it *item) at(rev int64) *mvccpb.KeyValue {
	for _, v := range slices.Backward(it.vers) {
		if v.ModRevision <= rev {
			if v.Version == 0 {
				return nil
			}
			return v
		}
	}
	return nil
}

func (s *Store) get(key []byte, rev int64) *mvccpb.KeyValue {
	if it, ok := s.tree.Get(&item{key: key}); ok {
		return it.at(rev)
	}
	return nil
}

func (s *Store) ascend(key, end []byte, visit func(*item) bool) {
	switch {
	case len(end) == 0:
		if it, ok := s.tree.Get(&item{key: key}); ok {
			visit(it)
		}
	case len(end) == 1 && end[0] == 0:
		s.tree.AscendGreaterOrEqual(&item{key: key}, visit)
	default:
		s.tree.AscendRange(&item{key: key}, &item{key: end}, visit)
	}
}

// within says whether a delete from from to end before a put of key in its branch takes the key. Only a delete to the
// end of the keys can: etcd's check of keys written twice refuses a put inside any other delete of its branch before
// Txn runs.
func within(key, from, end []byte) bool {
	return len(end) == 1 && end[0] == 0 && bytes.Compare(key, from) >= 0
}

// Range answers r as of revision at, which the caller has checked to be one the store can serve.
func (s *Store) Range(r *pb.RangeRequest, at int64) *pb.RangeResponse {
	out := &pb.RangeResponse{}
	s.ascend(r.Key, r.RangeEnd, func(it *item) bool {
		kv := it.at(at)
		if kv == nil ||
			r.MinModRevision != 0 && kv.ModRevision < r.MinModRevision || r.MaxModRevision != 0 && kv.ModRevision > r.MaxModRevision ||
			r.MinCreateRevision != 0 && kv.CreateRevision < r.MinCreateRevision || r.MaxCreateRevision != 0 && kv.CreateRevision > r.MaxCreateRevision {
			return true
		}
		out.Count++
		switch {
		case r.CountOnly:
		case r.Limit > 0 && int64(len(out.Kvs)) >= r.Limit:
			out.More = true
		case r.KeysOnly:
			out.Kvs = append(out.Kvs, &mvccpb.KeyValue{Key: kv.Key, CreateRevision: kv.CreateRevision, ModRevision: kv.ModRevision, Version: kv.Version})
		default:
			out.Kvs = append(out.Kvs, kv)
		}
		return true
	})
	return out
}

// CheckRev says whether a read at rev can be served when visible is the newest revision readers may see.
func (s *Store) CheckRev(rev, visible int64) error {
	if rev > visible {
		return rpctypes.ErrGRPCFutureRev
	}
	if rev != 0 && rev < s.Oldest() {
		return rpctypes.ErrGRPCCompacted
	}
	return nil
}

func size(kv *mvccpb.KeyValue) int64 {
	if kv == nil {
		return 0
	}
	return int64(len(kv.Key) + len(kv.Value))
}

// overhead is what a version costs in memory beside its key and value.
const overhead = 256

// Weight is what a version costs in memory.
func Weight(kv *mvccpb.KeyValue) int64 {
	if kv == nil {
		return 0
	}
	return size(kv) + overhead
}

// Weights returns what the versions that live weigh, and what the history, the versions that no longer live, weighs.
func (s *Store) Weights() (live, history int64) { return s.liveWeight, s.weight - s.liveWeight }

// LeaseWeight is what a lease that lives weighs.
const LeaseWeight = 256

// InUse is what the quota counts: what the versions and the leases that live weigh.
func (s *Store) InUse() int64 { return s.liveWeight + int64(len(s.leases))*LeaseWeight }

func (s *Store) attach(kv *mvccpb.KeyValue, on bool) {
	if kv == nil || kv.Lease == 0 {
		return
	}
	if l := s.leases[kv.Lease]; l != nil {
		if on {
			l.keys[string(kv.Key)] = struct{}{}
		} else {
			delete(l.keys, string(kv.Key))
		}
	}
}

// write appends one version of a key and returns the version it replaces, if that one lives.
func (s *Store) write(kv *mvccpb.KeyValue) *mvccpb.KeyValue {
	it, ok := s.tree.Get(&item{key: kv.Key})
	if !ok {
		it = &item{key: kv.Key}
		s.tree.ReplaceOrInsert(it)
	}
	var prev *mvccpb.KeyValue
	if n := len(it.vers); n > 0 && it.vers[n-1].Version != 0 {
		prev = it.vers[n-1]
	}
	it.vers = append(it.vers, kv)
	if prev != nil {
		s.liveKeys--
	}
	s.attach(prev, false)
	s.liveBytes -= size(prev)
	s.liveWeight -= Weight(prev)
	s.weight += Weight(kv)
	if kv.Version != 0 {
		s.liveKeys++
		s.attach(kv, true)
		s.liveBytes += size(kv)
		s.liveWeight += Weight(kv)
	}
	return prev
}

func (s *Store) put(p *pb.PutRequest, rev int64) (*mvccpb.Event, error) {
	if len(p.Key) == 0 {
		return nil, rpctypes.ErrGRPCEmptyKey
	}
	prev := s.get(p.Key, rev)
	if prev == nil && (p.IgnoreValue || p.IgnoreLease) {
		return nil, rpctypes.ErrGRPCKeyNotFound
	}
	kv := &mvccpb.KeyValue{Key: p.Key, Value: p.Value, CreateRevision: rev, ModRevision: rev, Version: 1, Lease: p.Lease}
	if prev != nil {
		kv.CreateRevision, kv.Version = prev.CreateRevision, prev.Version+1
		if p.IgnoreValue {
			kv.Value = prev.Value
		}
		if p.IgnoreLease {
			kv.Lease = prev.Lease
		}
	}
	if kv.Lease != 0 && s.leases[kv.Lease] == nil {
		return nil, rpctypes.ErrGRPCLeaseNotFound
	}
	s.write(kv)
	return &mvccpb.Event{Type: mvccpb.Event_PUT, Kv: kv, PrevKv: prev}, nil
}

func (s *Store) deleteRange(key, end []byte, rev int64) []*mvccpb.Event {
	var live []*mvccpb.KeyValue
	s.ascend(key, end, func(it *item) bool {
		if kv := it.at(rev); kv != nil {
			live = append(live, kv)
		}
		return true
	})
	events := make([]*mvccpb.Event, 0, len(live))
	for _, prev := range live {
		tomb := &mvccpb.KeyValue{Key: prev.Key, ModRevision: rev}
		s.write(tomb)
		events = append(events, &mvccpb.Event{Type: mvccpb.Event_DELETE, Kv: tomb, PrevKv: prev})
	}
	return events
}

func compare(c *pb.Compare, kv *mvccpb.KeyValue) bool {
	var d int
	three := func(a, b int64) int {
		switch {
		case a < b:
			return -1
		case a > b:
			return 1
		}
		return 0
	}
	if kv == nil {
		kv = &mvccpb.KeyValue{}
		if c.Target == pb.Compare_VALUE {
			return false
		}
	}
	switch c.Target {
	case pb.Compare_VERSION:
		d = three(kv.Version, c.GetVersion())
	case pb.Compare_CREATE:
		d = three(kv.CreateRevision, c.GetCreateRevision())
	case pb.Compare_MOD:
		d = three(kv.ModRevision, c.GetModRevision())
	case pb.Compare_VALUE:
		d = bytes.Compare(kv.Value, c.GetValue())
	case pb.Compare_LEASE:
		d = three(kv.Lease, c.GetLease())
	}
	switch c.Result {
	case pb.Compare_EQUAL:
		return d == 0
	case pb.Compare_GREATER:
		return d > 0
	case pb.Compare_LESS:
		return d < 0
	default:
		return d != 0
	}
}

// Txn runs a transaction against the newest state. A transaction that changes something takes the next
// revision; the events it returns carry prev_kv. An error leaves the state as it was. room, when not nil, is asked
// before anything changes with what the puts of the branch that runs add to the weight of what lives over what they
// replace as it lives before the transaction, and whether one of them adds a key; its error refuses the transaction. A
// put that keeps the value or the lease of a key a delete before it in its branch took passes etcd's checks and panics
// its apply: it is refused with "key not found" after the other checks of its branch, whose refusals etcd gives.
func (s *Store) Txn(r *pb.TxnRequest, room func(growth int64, adds bool) error) (*pb.TxnResponse, []*mvccpb.Event, error) {
	ok := true
	for _, c := range r.Compare {
		if len(c.RangeEnd) != 0 {
			return nil, nil, status.Error(codes.Unimplemented, "kitva: a compare over a range is not supported")
		}
		if !compare(c, s.get(c.Key, s.rev)) {
			ok = false
			break
		}
	}
	ops := r.Failure
	if ok {
		ops = r.Success
	}
	var growth int64
	adds, taken := false, false
	var deletes []*pb.DeleteRangeRequest
	for _, op := range ops {
		switch o := op.Request.(type) {
		case *pb.RequestOp_RequestTxn:
			return nil, nil, errNested
		case *pb.RequestOp_RequestDeleteRange:
			deletes = append(deletes, o.RequestDeleteRange)
		case *pb.RequestOp_RequestPut:
			p := o.RequestPut
			if p.Lease != 0 && s.leases[p.Lease] == nil {
				return nil, nil, rpctypes.ErrGRPCLeaseNotFound
			}
			prev := s.get(p.Key, s.rev)
			keeps := p.IgnoreValue || p.IgnoreLease
			if keeps && prev == nil {
				return nil, nil, rpctypes.ErrGRPCKeyNotFound
			}
			taken = taken || keeps && slices.ContainsFunc(deletes, func(d *pb.DeleteRangeRequest) bool { return within(p.Key, d.Key, d.RangeEnd) })
			value := p.Value
			if p.IgnoreValue {
				value = prev.Value
			}
			growth += int64(len(p.Key)+len(value)) + overhead - Weight(prev)
			adds = adds || prev == nil
		case *pb.RequestOp_RequestRange:
			if err := s.CheckRev(o.RequestRange.Revision, s.rev); err != nil {
				return nil, nil, err
			}
		}
	}
	if taken {
		return nil, nil, rpctypes.ErrGRPCKeyNotFound
	}
	if room != nil {
		if err := room(growth, adds); err != nil {
			return nil, nil, err
		}
	}
	rev := s.rev + 1
	out := &pb.TxnResponse{Succeeded: ok, Header: &pb.ResponseHeader{}}
	var events []*mvccpb.Event
	for _, op := range ops {
		switch o := op.Request.(type) {
		case *pb.RequestOp_RequestRange:
			at := o.RequestRange.Revision
			if at == 0 {
				at = rev
			}
			got := s.Range(o.RequestRange, at)
			got.Header = out.Header
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{ResponseRange: got}})
		case *pb.RequestOp_RequestPut:
			ev, err := s.put(o.RequestPut, rev)
			if err != nil {
				return nil, nil, errors.Join(errors.New("kitva: a put failed after its checks passed"), err)
			}
			events = append(events, ev)
			put := &pb.PutResponse{Header: out.Header}
			if o.RequestPut.PrevKv {
				put.PrevKv = ev.PrevKv
			}
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponsePut{ResponsePut: put}})
		case *pb.RequestOp_RequestDeleteRange:
			evs := s.deleteRange(o.RequestDeleteRange.Key, o.RequestDeleteRange.RangeEnd, rev)
			events = append(events, evs...)
			del := &pb.DeleteRangeResponse{Header: out.Header, Deleted: int64(len(evs))}
			if o.RequestDeleteRange.PrevKv {
				for _, ev := range evs {
					del.PrevKvs = append(del.PrevKvs, ev.PrevKv)
				}
			}
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: del}})
		}
	}
	if len(events) != 0 {
		s.rev = rev
	}
	out.Header.Revision = s.rev
	return out, events, nil
}

// Apply replays what a transaction did at rev and fills each event's prev_kv from the state.
func (s *Store) Apply(rev int64, events []*mvccpb.Event) {
	for _, ev := range events {
		ev.PrevKv = s.write(ev.Kv)
	}
	s.rev = rev
}

func (s *Store) Lease(id int64) *Lease { return s.leases[id] }

func (s *Store) Leases() []*Lease {
	out := make([]*Lease, 0, len(s.leases))
	for _, l := range s.leases {
		out = append(out, l)
	}
	return out
}

// Keys returns the keys attached to the lease, sorted: a revocation deletes them in this order, as etcd's does.
func (l *Lease) Keys() [][]byte {
	out := make([][]byte, 0, len(l.keys))
	for k := range l.keys {
		out = append(out, []byte(k))
	}
	slices.SortFunc(out, bytes.Compare)
	return out
}

func (s *Store) GrantLease(id, ttl int64) error {
	if s.leases[id] != nil {
		return rpctypes.ErrGRPCLeaseExist
	}
	s.leases[id] = &Lease{ID: id, TTL: ttl, keys: map[string]struct{}{}}
	return nil
}

// RevokeLease removes a lease and deletes the keys attached to it, in one revision.
func (s *Store) RevokeLease(id int64) ([]*mvccpb.Event, error) {
	l := s.leases[id]
	if l == nil {
		return nil, rpctypes.ErrGRPCLeaseNotFound
	}
	rev := s.rev + 1
	var events []*mvccpb.Event
	for _, key := range l.Keys() {
		events = append(events, s.deleteRange(key, nil, rev)...)
	}
	delete(s.leases, id)
	if len(events) != 0 {
		s.rev = rev
	}
	return events, nil
}

// DropLease removes a lease whose keys a replayed transaction has already deleted.
func (s *Store) DropLease(id int64) { delete(s.leases, id) }

// Compact forgets every version a read at rev or later cannot see and returns the bytes of the keys and values it
// dropped.
func (s *Store) Compact(rev int64) (dropped int64) {
	if rev <= s.compactRev {
		return 0
	}
	s.compactRev = rev
	var empty []*item
	s.tree.Ascend(func(it *item) bool {
		keep := 0
		for i, v := range slices.Backward(it.vers) {
			if v.ModRevision <= rev {
				keep = i
				if v.Version == 0 {
					keep = i + 1
				}
				break
			}
		}
		if keep > 0 {
			for _, v := range it.vers[:keep] {
				dropped += size(v)
				s.weight -= Weight(v)
			}
			it.vers = append([]*mvccpb.KeyValue(nil), it.vers[keep:]...)
		}
		if len(it.vers) == 0 {
			empty = append(empty, it)
		}
		return true
	})
	for _, it := range empty {
		s.tree.Delete(it)
	}
	return dropped
}

// Snapshot returns every key that lives at rev.
func (s *Store) Snapshot(rev int64) []*mvccpb.KeyValue {
	out := make([]*mvccpb.KeyValue, 0, s.tree.Len())
	s.tree.Ascend(func(it *item) bool {
		if kv := it.at(rev); kv != nil {
			out = append(out, kv)
		}
		return true
	})
	return out
}

// Restore loads one key of a checkpoint taken at rev into an empty store.
func (s *Store) Restore(kv *mvccpb.KeyValue) { s.write(kv) }

// Restored ends a restore: the state is the one at rev, compacted at compacted, and nothing older than rev can be
// read.
func (s *Store) Restored(rev, compacted int64) { s.rev, s.restored, s.compactRev = rev, rev, compacted }
