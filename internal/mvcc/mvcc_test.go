package mvcc

import (
	"errors"
	"fmt"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func write(t *testing.T, s *Store, op *pb.RequestOp) {
	t.Helper()
	if _, _, err := s.Txn(&pb.TxnRequest{Success: []*pb.RequestOp{op}}, func(int64, bool) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func put(t *testing.T, s *Store, key, value string) {
	t.Helper()
	write(t, s, &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(key), Value: []byte(value)}}})
}

func remove(t *testing.T, s *Store, key string) {
	t.Helper()
	write(t, s, &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte(key)}}})
}

func compact(t *testing.T, s *Store, rev, want int64) {
	t.Helper()
	if got := s.Compact(rev); got != want {
		t.Errorf("Compact(%d) dropped %d bytes, want %d", rev, got, want)
	}
}

func TestACompactionReturnsTheBytesOfTheKeysAndValuesItDropsOfALiveKey(t *testing.T) {
	s := New()
	put(t, s, "k", "aa")
	put(t, s, "k", "bbb")
	put(t, s, "k", "cccc")
	compact(t, s, 3, 3)
	compact(t, s, 4, 4)
	if s.Keys() != 1 {
		t.Errorf("%d keys live, want 1", s.Keys())
	}
}

func TestACompactionReturnsAllTheBytesOfADeletedKey(t *testing.T) {
	s := New()
	put(t, s, "gone", "xx")
	remove(t, s, "gone")
	put(t, s, "back", "1")
	remove(t, s, "back")
	put(t, s, "back", "22")
	put(t, s, "live", "v")
	compact(t, s, s.Rev(), (6+4)+(5+4))
	if s.Keys() != 2 {
		t.Errorf("%d keys held, want 2", s.Keys())
	}
}

func TestACompactionAtOrBelowTheLastReturnsNothing(t *testing.T) {
	s := New()
	put(t, s, "k", "aa")
	put(t, s, "k", "bbb")
	put(t, s, "k", "cccc")
	compact(t, s, 3, 3)
	compact(t, s, 3, 0)
	compact(t, s, 2, 0)
	if s.CompactRev() != 3 {
		t.Errorf("the compacted revision is %d, want 3", s.CompactRev())
	}
}

func weights(t *testing.T, s *Store, what string, live, history int64) {
	t.Helper()
	if l, h := s.Weights(); l != live || h != history {
		t.Errorf("%s: what lives weighs %d and the history %d, want %d and %d", what, l, h, live, history)
	}
}

func TestEachVersionWeighsItsKeyItsValueAnd256Bytes(t *testing.T) {
	s := New()
	put(t, s, "k", "aa")
	weights(t, s, "a put", 1+2+256, 0)
	put(t, s, "k", "bbb")
	weights(t, s, "a rewrite", 1+3+256, 1+2+256)
	put(t, s, "j", "c")
	remove(t, s, "k")
	weights(t, s, "a delete", 1+1+256, (1+2+256)+(1+3+256)+(1+256))
	compact(t, s, 3, 3)
	weights(t, s, "a compaction past the rewrite", 1+1+256, (1+3+256)+(1+256))
	compact(t, s, s.Rev(), 1+3+1)
	weights(t, s, "a compaction past the delete", 1+1+256, 0)
}

func state(s *Store) string {
	live, history := s.Weights()
	out := fmt.Sprintf("revision %d, %d keys of %d bytes weighing %d and a history of %d:", s.Rev(), s.Keys(), s.LiveBytes(), live, history)
	for _, kv := range s.Snapshot(s.Rev() + 1) {
		out += fmt.Sprintf(" %s=%s@%d", kv.Key, kv.Value, kv.ModRevision)
	}
	return out
}

func TestARefusedTransactionLeavesTheStateAndTheRevisionAsTheyWere(t *testing.T) {
	s := New()
	put(t, s, "a", "1")
	put(t, s, "k", "2")
	put(t, s, "k", "3")
	if err := s.GrantLease(5, 60); err != nil {
		t.Fatal(err)
	}
	s.Compact(3)
	del := func(key, end string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte(key), RangeEnd: []byte(end)}}}
	}
	write := func(p *pb.PutRequest) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: p}}
	}
	read := func(rev int64) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("k"), Revision: rev}}}
	}
	full := errors.New("no room")
	for _, c := range []struct {
		name string
		r    *pb.TxnRequest
		room error
		want error
	}{
		{"a nested transaction", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", ""), {Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{}}}}}, nil, errNested},
		{"a compare over a range", &pb.TxnRequest{Compare: []*pb.Compare{{Key: []byte("a"), RangeEnd: []byte("z")}}, Success: []*pb.RequestOp{del("a", "")}}, nil, status.Error(codes.Unimplemented, "kitva: a compare over a range is not supported")},
		{"a put that keeps the value of a key a delete to the end took", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", "\x00"), write(&pb.PutRequest{Key: []byte("k"), IgnoreValue: true})}}, nil, rpctypes.ErrGRPCKeyNotFound},
		{"a put that keeps the lease of a key a delete to the end took", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", "\x00"), write(&pb.PutRequest{Key: []byte("k"), IgnoreLease: true})}}, nil, rpctypes.ErrGRPCKeyNotFound},
		{"a put that keeps the value of a key a delete to the end took, past the quota", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", "\x00"), write(&pb.PutRequest{Key: []byte("k"), IgnoreValue: true})}}, full, rpctypes.ErrGRPCKeyNotFound},
		{"a put that keeps the value of the key a delete to the end begins at", &pb.TxnRequest{Success: []*pb.RequestOp{del("k", "\x00"), write(&pb.PutRequest{Key: []byte("k"), IgnoreValue: true})}}, nil, rpctypes.ErrGRPCKeyNotFound},
		{"a put that keeps the value of a key the first of two deletes took", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", "\x00"), del("zz", ""), write(&pb.PutRequest{Key: []byte("k"), IgnoreValue: true})}}, nil, rpctypes.ErrGRPCKeyNotFound},
		{"a put that keeps the value of a key the second of two deletes took", &pb.TxnRequest{Success: []*pb.RequestOp{del("zz", ""), del("a", "\x00"), write(&pb.PutRequest{Key: []byte("k"), IgnoreValue: true})}}, nil, rpctypes.ErrGRPCKeyNotFound},
		{"a put that keeps the value of no key", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", ""), write(&pb.PutRequest{Key: []byte("none"), IgnoreValue: true})}}, nil, rpctypes.ErrGRPCKeyNotFound},
		{"a put that keeps the value of no key under no lease", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", ""), write(&pb.PutRequest{Key: []byte("none"), IgnoreValue: true, Lease: 9})}}, nil, rpctypes.ErrGRPCLeaseNotFound},
		{"a put under no lease", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", ""), write(&pb.PutRequest{Key: []byte("k"), Value: []byte("4"), Lease: 9})}}, nil, rpctypes.ErrGRPCLeaseNotFound},
		{"a range at a revision not reached", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", ""), read(9)}}, nil, rpctypes.ErrGRPCFutureRev},
		{"a range at a compacted revision", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", ""), read(2)}}, nil, rpctypes.ErrGRPCCompacted},
		{"a put past the quota", &pb.TxnRequest{Success: []*pb.RequestOp{del("a", ""), write(&pb.PutRequest{Key: []byte("b"), Value: []byte("5"), Lease: 5})}}, full, full},
	} {
		before := state(s)
		_, _, err := s.Txn(c.r, func(int64, bool) error { return c.room })
		if after := state(s); !errors.Is(err, c.want) || after != before {
			t.Errorf("%s: %v, want %v; the state went from %s to %s", c.name, err, c.want, before, after)
		}
	}
}
