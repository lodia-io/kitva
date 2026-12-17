package server

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/mvcc"
)

// A grant's TTL is bounded as etcd's lessor bounds it: one above maxLeaseTTL is refused, and one below minLeaseTTL,
// etcd's least at its default election timeout, is raised to it.
const (
	maxLeaseTTL = 9_000_000_000
	minLeaseTTL = 2
)

type leaseServer struct {
	pb.UnimplementedLeaseServer
	*Server
}

func (l *leaseServer) LeaseGrant(ctx context.Context, r *pb.LeaseGrantRequest) (*pb.LeaseGrantResponse, error) {
	s := l.Server
	id := r.ID
	if id == 0 {
		var raw [8]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return nil, err
		}
		id = int64(binary.BigEndian.Uint64(raw[:]) >> 1)
	}
	out := &pb.LeaseGrantResponse{ID: id, TTL: max(r.TTL, minLeaseTTL)}
	err := s.propose(ctx, func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
		if err := s.room(mvcc.LeaseWeight, false); err != nil {
			return nil, nil, err
		}
		if r.TTL > maxLeaseTTL {
			return nil, nil, rpctypes.ErrGRPCLeaseTTLTooLarge
		}
		if err := s.kv.GrantLease(id, out.TTL); err != nil {
			return nil, nil, err
		}
		s.expiry[id] = time.Now().Add(time.Duration(out.TTL) * time.Second)
		out.Header = s.header()
		out.Header.Revision = s.kv.Rev()
		return []*kitvapb.Record{{Kind: &kitvapb.Record_LeaseGrant{LeaseGrant: &kitvapb.LeaseGrant{Id: id, Ttl: out.TTL}}}}, nil, nil
	})
	return out, err
}

func (l *leaseServer) LeaseRevoke(ctx context.Context, r *pb.LeaseRevokeRequest) (*pb.LeaseRevokeResponse, error) {
	s := l.Server
	out := &pb.LeaseRevokeResponse{}
	revoke := s.revoke(r.ID)
	err := s.propose(ctx, func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
		records, events, err := revoke()
		if err != nil {
			return nil, nil, err
		}
		out.Header = s.header()
		out.Header.Revision = s.kv.Rev()
		return records, events, nil
	})
	return out, err
}

// LeaseKeepAlive renews in memory only, as etcd does: a start gives every lease its full time again.
func (l *leaseServer) LeaseKeepAlive(stream pb.Lease_LeaseKeepAliveServer) error {
	s := l.Server
	for {
		r, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := s.serving(); err != nil {
			return err
		}
		s.mu.Lock()
		out := &pb.LeaseKeepAliveResponse{Header: s.header(), ID: r.ID}
		if lease := s.kv.Lease(r.ID); lease != nil {
			s.expiry[r.ID] = time.Now().Add(time.Duration(lease.TTL) * time.Second)
			out.TTL = lease.TTL
		}
		s.mu.Unlock()
		if err := stream.Send(out); err != nil {
			return err
		}
	}
}

func (l *leaseServer) LeaseTimeToLive(_ context.Context, r *pb.LeaseTimeToLiveRequest) (*pb.LeaseTimeToLiveResponse, error) {
	s := l.Server
	if err := s.serving(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := &pb.LeaseTimeToLiveResponse{Header: s.header(), ID: r.ID, TTL: -1}
	if lease := s.kv.Lease(r.ID); lease != nil {
		out.GrantedTTL = lease.TTL
		out.TTL = max(0, int64(time.Until(s.expiry[r.ID]).Seconds()))
		if r.Keys {
			out.Keys = lease.Keys()
		}
	}
	return out, nil
}

func (l *leaseServer) LeaseLeases(context.Context, *pb.LeaseLeasesRequest) (*pb.LeaseLeasesResponse, error) {
	s := l.Server
	if err := s.serving(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := &pb.LeaseLeasesResponse{Header: s.header()}
	for _, lease := range s.kv.Leases() {
		out.Leases = append(out.Leases, &pb.LeaseStatus{ID: lease.ID})
	}
	return out, nil
}
