package server

import (
	"context"
	"slices"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// largestRequest is what a request may take while it is read: its frames as they came, all of them in one piece, and
// decoded.
const largestRequest = 3 * (maxRequestBytes + grpcOverheadBytes)

// kvService is etcd's KV whose Put and Txn are read once there is room for them.
func (s *Server) kvService() *grpc.ServiceDesc {
	desc := pb.KV_ServiceDesc
	desc.Methods = slices.Clone(desc.Methods)
	for i, m := range desc.Methods {
		if m.MethodName == "Put" || m.MethodName == "Txn" {
			desc.Methods[i].Handler = s.admit("/"+desc.ServiceName+"/"+m.MethodName, m.Handler)
		}
	}
	return &desc
}

// admit has call wait for room before it decodes, which is when grpc-go reads the request.
func (s *Server) admit(method string, call grpc.MethodHandler) grpc.MethodHandler {
	return func(srv any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
		err := s.writable()
		if err == nil {
			err = status.FromContextError(s.inFlight.Acquire(ctx, largestRequest)).Err()
		}
		if err != nil {
			if interceptor == nil {
				return nil, err
			}
			return interceptor(ctx, nil, &grpc.UnaryServerInfo{Server: srv, FullMethod: method}, func(context.Context, any) (any, error) { return nil, err })
		}
		held := int64(largestRequest)
		defer func() { s.inFlight.Release(held) }()
		return call(srv, ctx, func(in any) error {
			if err := decode(in); err != nil {
				return err
			}
			size := int64(proto.Size(in.(proto.Message)))
			s.inFlight.Release(held - size)
			held = size
			return nil
		}, interceptor)
	}
}
