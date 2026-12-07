package server

import (
	"context"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
)

// RangeStream stays unimplemented: kube-apiserver then falls back to paginated Range.
type kvServer struct {
	pb.UnimplementedKVServer
	*Server
}

func (k *kvServer) Range(_ context.Context, r *pb.RangeRequest) (*pb.RangeResponse, error) {
	s := k.Server
	if err := s.serving(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.kv.CheckRev(r.Revision, s.visible); err != nil {
		return nil, err
	}
	at := r.Revision
	if at == 0 {
		at = s.visible
	}
	out := s.kv.Range(r, at)
	out.Header = s.header()
	return out, nil
}

func writes(ops []*pb.RequestOp) bool {
	for _, op := range ops {
		if op.GetRequestPut() != nil {
			return true
		}
	}
	return false
}

func (k *kvServer) Txn(ctx context.Context, r *pb.TxnRequest) (*pb.TxnResponse, error) {
	s := k.Server
	var out *pb.TxnResponse
	err := s.propose(ctx, proto.Size(r), func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
		if s.QuotaBytes > 0 && s.kv.LiveBytes() > s.QuotaBytes && (writes(r.Success) || writes(r.Failure)) {
			return nil, nil, rpctypes.ErrGRPCNoSpace
		}
		resp, events, err := s.kv.Txn(r)
		if err != nil {
			return nil, nil, err
		}
		out = resp
		out.Header.ClusterId, out.Header.MemberId = clusterID, memberID
		if len(events) == 0 {
			return nil, nil, nil
		}
		return []*kitvapb.Record{txnRecord(s.kv.Rev(), events)}, events, nil
	})
	return out, err
}

func (k *kvServer) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	out, err := k.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: r}}}})
	if err != nil {
		return nil, err
	}
	return out.Responses[0].GetResponsePut(), nil
}

func (k *kvServer) DeleteRange(ctx context.Context, r *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	out, err := k.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: r}}}})
	if err != nil {
		return nil, err
	}
	return out.Responses[0].GetResponseDeleteRange(), nil
}

// Compact goes through the committer so that it never runs beside a write. The log does not record it: a
// start from the bucket can read back to its checkpoint, whatever was compacted before.
func (k *kvServer) Compact(ctx context.Context, r *pb.CompactionRequest) (*pb.CompactionResponse, error) {
	s := k.Server
	out := &pb.CompactionResponse{}
	err := s.propose(ctx, 0, func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
		if r.Revision > s.kv.Rev() {
			return nil, nil, rpctypes.ErrGRPCFutureRev
		}
		if r.Revision <= s.kv.CompactRev() {
			return nil, nil, rpctypes.ErrGRPCCompacted
		}
		s.kv.Compact(r.Revision)
		keep := 0
		for keep < len(s.history) && s.history[keep].rev <= r.Revision {
			keep++
		}
		s.history = append([]entry(nil), s.history[keep:]...)
		out.Header = s.header()
		out.Header.Revision = s.kv.Rev()
		return nil, nil, nil
	})
	return out, err
}
