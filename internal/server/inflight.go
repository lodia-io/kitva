package server

import (
	"context"
	"slices"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const (
	// largestRequest is what a request may take while it is read: its bytes as they came, and decoded.
	largestRequest = 2 * (maxRequestBytes + grpcOverheadBytes)
	// readWithin is how long a request that is being read keeps that room, so that the writes of clients that went away
	// in the middle of theirs do not hold up everyone's.
	readWithin = time.Second
)

// kvService is etcd's KV whose Put and Txn are read once there is room for them.
func (s *Server) kvService() *grpc.ServiceDesc {
	desc := pb.KV_ServiceDesc
	desc.Methods = slices.Clone(desc.Methods)
	for i, m := range desc.Methods {
		if m.MethodName == "Put" || m.MethodName == "Txn" {
			desc.Methods[i].Handler = s.admit(m.Handler)
		}
	}
	return &desc
}

// admit has call wait for room before it decodes, which is when grpc-go reads the request.
func (s *Server) admit(call grpc.MethodHandler) grpc.MethodHandler {
	return func(srv any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
		if err := s.inFlight.Acquire(ctx, largestRequest); err != nil {
			return nil, err
		}
		held := int64(largestRequest)
		defer func() { s.inFlight.Release(held) }()
		late := time.AfterFunc(readWithin, func() { s.inFlight.Release(largestRequest) })
		return call(srv, ctx, func(in any) error {
			err := decode(in)
			inTime := late.Stop()
			if !inTime {
				held = 0
			}
			if err != nil {
				return err
			}
			size := int64(proto.Size(in.(proto.Message)))
			if inTime {
				s.inFlight.Release(held - size)
			} else if err := s.inFlight.Acquire(ctx, size); err != nil {
				return err
			}
			held = size
			return nil
		}, interceptor)
	}
}
