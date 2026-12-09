package remote

import (
	"context"
	"errors"
	"io"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journalpb"
)

// Serve serves kitva.journal.v1 on l until ctx is done, then closes l and every connection, cancels the calls in
// flight, and returns once each has returned.
//
// current is called once for each call, Info's included, and returns the journal the call runs on and the
// identity of its store; a call that names another store is not run and is answered UNAVAILABLE. Info answers
// name, version and that identity.
//
// A journal's ErrRefused crosses as refused only from Create, Replace and Append, and its ErrNotFound as not found
// only from Get and Read; every other error crosses as UNAVAILABLE, whatever status it wraps.
func Serve(ctx context.Context, l net.Listener, name, version string, current func() (journal.Journal, string)) error {
	s := grpc.NewServer(grpc.WaitForHandlers(true))
	journalpb.RegisterJournalServer(s, &service{name: name, version: version, current: current})
	defer context.AfterFunc(ctx, s.Stop)()
	err := s.Serve(l)
	s.Stop()
	if ctx.Err() != nil {
		return nil
	}
	return err
}

type service struct {
	journalpb.UnimplementedJournalServer
	name, version string
	current       func() (journal.Journal, string)
}

func (s *service) journal(store string) (journal.Journal, error) {
	j, id := s.current()
	if store != id {
		return nil, status.Errorf(codes.Unavailable, "remote: the call names the store %q, and the provider serves %q", store, id)
	}
	return j, nil
}

func owned(err, sentinel error, code codes.Code) error {
	if errors.Is(err, sentinel) {
		return status.Error(code, err.Error())
	}
	return unavailable(err)
}

// unavailable builds a status of its own, since gRPC would send the code of a status wrapped anywhere in err.
func unavailable(err error) error {
	if err == nil {
		return nil
	}
	return status.Error(codes.Unavailable, err.Error())
}

func (s *service) Info(context.Context, *journalpb.InfoRequest) (*journalpb.InfoResponse, error) {
	_, store := s.current()
	return &journalpb.InfoResponse{Name: s.name, Version: s.version, Store: store}, nil
}

func (s *service) Get(r *journalpb.GetRequest, stream grpc.ServerStreamingServer[journalpb.GetResponse]) error {
	j, err := s.journal(r.GetStore())
	if err != nil {
		return err
	}
	data, tag, err := j.Get(stream.Context(), r.GetKey())
	if err != nil {
		return owned(err, journal.ErrNotFound, codes.NotFound)
	}
	header := &journalpb.GetHeader{Tag: tag, Length: uint64(len(data))}
	if err := stream.Send(&journalpb.GetResponse{Part: &journalpb.GetResponse_Header{Header: header}}); err != nil {
		return unavailable(err)
	}
	return unavailable(split(data, func(chunk []byte) error {
		return stream.Send(&journalpb.GetResponse{Part: &journalpb.GetResponse_Chunk{Chunk: chunk}})
	}))
}

func (s *service) Create(stream grpc.ClientStreamingServer[journalpb.CreateRequest, journalpb.CreateResponse]) error {
	m, err := stream.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return unavailable(err)
	}
	h := m.GetHeader()
	if h == nil {
		return unavailable(errNoHeader)
	}
	j, err := s.journal(h.GetStore())
	if err != nil {
		return err
	}
	data, err := gather(h.GetLength(), func() ([]byte, bool, error) {
		m, err := stream.Recv()
		return m.GetChunk(), m.GetHeader() != nil, err
	})
	if err != nil {
		return unavailable(err)
	}
	tag, err := j.Create(stream.Context(), h.GetKey(), data)
	if err != nil {
		return owned(err, journal.ErrRefused, codes.AlreadyExists)
	}
	return unavailable(stream.SendAndClose(&journalpb.CreateResponse{Tag: tag}))
}

func (s *service) Replace(stream grpc.ClientStreamingServer[journalpb.ReplaceRequest, journalpb.ReplaceResponse]) error {
	m, err := stream.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return unavailable(err)
	}
	h := m.GetHeader()
	if h == nil {
		return unavailable(errNoHeader)
	}
	j, err := s.journal(h.GetStore())
	if err != nil {
		return err
	}
	data, err := gather(h.GetLength(), func() ([]byte, bool, error) {
		m, err := stream.Recv()
		return m.GetChunk(), m.GetHeader() != nil, err
	})
	if err != nil {
		return unavailable(err)
	}
	tag, err := j.Replace(stream.Context(), h.GetKey(), data, h.GetTag())
	if err != nil {
		return owned(err, journal.ErrRefused, codes.FailedPrecondition)
	}
	return unavailable(stream.SendAndClose(&journalpb.ReplaceResponse{Tag: tag}))
}

func (s *service) List(ctx context.Context, r *journalpb.ListRequest) (*journalpb.ListResponse, error) {
	j, err := s.journal(r.GetStore())
	if err != nil {
		return nil, err
	}
	keys, err := j.List(ctx, r.GetDir())
	if err != nil {
		return nil, unavailable(err)
	}
	return &journalpb.ListResponse{Keys: keys}, nil
}

func (s *service) Delete(ctx context.Context, r *journalpb.DeleteRequest) (*journalpb.DeleteResponse, error) {
	j, err := s.journal(r.GetStore())
	if err != nil {
		return nil, err
	}
	if err := j.Delete(ctx, r.GetKeys()...); err != nil {
		return nil, unavailable(err)
	}
	return &journalpb.DeleteResponse{}, nil
}

func (s *service) Append(stream grpc.ClientStreamingServer[journalpb.AppendRequest, journalpb.AppendResponse]) error {
	m, err := stream.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return unavailable(err)
	}
	h := m.GetHeader()
	if h == nil {
		return unavailable(errNoHeader)
	}
	j, err := s.journal(h.GetStore())
	if err != nil {
		return err
	}
	data, err := gather(h.GetLength(), func() ([]byte, bool, error) {
		m, err := stream.Recv()
		return m.GetChunk(), m.GetHeader() != nil, err
	})
	if err != nil {
		return unavailable(err)
	}
	if err := j.Append(stream.Context(), h.GetLog(), h.GetIndex(), data); err != nil {
		return owned(err, journal.ErrRefused, codes.AlreadyExists)
	}
	return unavailable(stream.SendAndClose(&journalpb.AppendResponse{}))
}

func (s *service) Read(r *journalpb.ReadRequest, stream grpc.ServerStreamingServer[journalpb.ReadResponse]) error {
	j, err := s.journal(r.GetStore())
	if err != nil {
		return err
	}
	data, err := j.Read(stream.Context(), r.GetLog(), r.GetIndex())
	if err != nil {
		return owned(err, journal.ErrNotFound, codes.NotFound)
	}
	header := &journalpb.ReadHeader{Length: uint64(len(data))}
	if err := stream.Send(&journalpb.ReadResponse{Part: &journalpb.ReadResponse_Header{Header: header}}); err != nil {
		return unavailable(err)
	}
	return unavailable(split(data, func(chunk []byte) error {
		return stream.Send(&journalpb.ReadResponse{Part: &journalpb.ReadResponse_Chunk{Chunk: chunk}})
	}))
}

func (s *service) Trim(ctx context.Context, r *journalpb.TrimRequest) (*journalpb.TrimResponse, error) {
	j, err := s.journal(r.GetStore())
	if err != nil {
		return nil, err
	}
	if err := j.Trim(ctx, r.GetLog(), r.GetIndexes()...); err != nil {
		return nil, unavailable(err)
	}
	return &journalpb.TrimResponse{}, nil
}
