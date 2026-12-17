package server

import (
	"context"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
)

// maxChunkBytes bounds the encoded keys of a RangeStream chunk that holds more than one: etcd's default
// --max-request-bytes, which its chunks are sized towards.
const maxChunkBytes = 1536 << 10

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
	at := max(r.Revision, 0)
	if err := s.kv.CheckRev(at, s.visible); err != nil {
		return nil, err
	}
	if at == 0 {
		at = s.visible
	}
	out := s.kv.Range(r, at)
	out.Header = s.header()
	return out, nil
}

// RangeStream answers from one Range, cut into chunks whose last carries the header, more and count. Unlike etcd's,
// which reads each chunk anew and ends at a compaction, a write or a compaction during the stream changes nothing
// in it: the chunks hold stored KeyValues, which nothing changes once written.
func (k *kvServer) RangeStream(r *pb.RangeRequest, g pb.KV_RangeStreamServer) error {
	if len(r.Key) == 0 {
		return rpctypes.ErrGRPCEmptyKey
	}
	_, order := pb.RangeRequest_SortOrder_name[int32(r.SortOrder)]
	_, target := pb.RangeRequest_SortTarget_name[int32(r.SortTarget)]
	if !order || !target {
		return rpctypes.ErrGRPCInvalidSortOption
	}
	// etcd lets an order of none with another target through and answers it sorted by that target, wrongly past the
	// first chunk; Kitva's Range never sorts.
	if r.SortTarget != pb.RangeRequest_KEY || r.SortOrder == pb.RangeRequest_DESCEND {
		return status.Error(codes.Unimplemented, "RangeStream does not support custom sort orders")
	}
	if r.MinModRevision != 0 || r.MaxModRevision != 0 || r.MinCreateRevision != 0 || r.MaxCreateRevision != 0 {
		return status.Error(codes.Unimplemented, "RangeStream does not support revision filters")
	}
	out, err := k.Range(g.Context(), r)
	if err != nil {
		return err
	}
	start, size := 0, 0
	for i := range out.Kvs {
		add := proto.Size(&pb.RangeResponse{Kvs: out.Kvs[i : i+1]})
		if i > start && size+add > maxChunkBytes {
			if err := g.Send(&pb.RangeStreamResponse{RangeResponse: &pb.RangeResponse{Kvs: out.Kvs[start:i]}}); err != nil {
				return err
			}
			start, size = i, 0
		}
		size += add
	}
	out.Kvs = out.Kvs[start:]
	return g.Send(&pb.RangeStreamResponse{RangeResponse: out})
}

func writes(ops []*pb.RequestOp) bool {
	for _, op := range ops {
		if op.GetRequestPut() != nil {
			return true
		}
	}
	return false
}

// Txn checks a request as etcd does before it proposes one, and refuses one that writes and is larger than etcd's
// limit, which bounds a segment.
func (k *kvServer) Txn(ctx context.Context, r *pb.TxnRequest) (*pb.TxnResponse, error) {
	s := k.Server
	if err := checkTxnRequest(r, maxTxnOps); err != nil {
		return nil, err
	}
	if _, _, err := checkIntervals(r.Success); err != nil {
		return nil, err
	}
	if _, _, err := checkIntervals(r.Failure); err != nil {
		return nil, err
	}
	if !isTxnReadonly(r) && proto.Size(r) > maxRequestBytes {
		return nil, rpctypes.ErrGRPCRequestTooLarge
	}
	var out *pb.TxnResponse
	err := s.propose(ctx, func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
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

// Compact goes through the committer, and the log records it at its place in its segment. It takes effect once its
// segment is durable, as a write does, so by then every revision up to it is visible. It answers by the compacted
// revision, as etcd does, though a start from a checkpoint holds nothing below the checkpoint's revision.
func (k *kvServer) Compact(ctx context.Context, r *pb.CompactionRequest) (*pb.CompactionResponse, error) {
	s := k.Server
	out := &pb.CompactionResponse{}
	err := s.propose(ctx, func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
		if r.Revision > s.kv.Rev() {
			return nil, nil, rpctypes.ErrGRPCFutureRev
		}
		if r.Revision <= max(s.kv.CompactRev(), s.compacting) {
			return nil, nil, rpctypes.ErrGRPCCompacted
		}
		s.compacting = r.Revision
		out.Header = s.header()
		out.Header.Revision = s.kv.Rev()
		return []*kitvapb.Record{{Kind: &kitvapb.Record_Compaction{Compaction: &kitvapb.Compaction{Revision: r.Revision}}}}, nil, nil
	})
	return out, err
}
