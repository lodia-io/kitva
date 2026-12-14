package mvcc

import (
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
)

func write(t *testing.T, s *Store, op *pb.RequestOp) {
	t.Helper()
	if _, _, err := s.Txn(&pb.TxnRequest{Success: []*pb.RequestOp{op}}); err != nil {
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
