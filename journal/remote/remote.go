// Package remote carries a journal over gRPC on a Unix socket, by the service kitva.journal.v1.Journal of
// proto/kitva/journal/v1/journal.proto: Dial calls a provider as a journal.Journal, and Serve serves any Go
// journal as a provider.
package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journalpb"
)

// ErrUnimplemented is in Dial's error when the server on the socket does not serve kitva.journal.v1, and ErrNoStore
// is Dial's error when the provider's Info names no store, which leaves a call nothing to tell its store from another
// by; no wait mends either. Any other error of Dial is not known, a provider that is not up yet among them.
var (
	ErrUnimplemented = errors.New("remote: the server on the socket does not serve kitva.journal.v1")
	ErrNoStore       = errors.New("remote: the provider's Info names no store")
)

const chunkSize = 1 << 20

var (
	errNoHeader    = errors.New("remote: the stream carries no header")
	errHeaderAgain = errors.New("remote: the stream carries a second header")
	errLong        = errors.New("remote: the body runs past its length")
)

// Provider is what a provider's Info answered.
type Provider struct {
	Name    string
	Version string
	// Store is the identity of the store the provider serves, which a Client sends with every call.
	Store string
}

// Client is a journal that a provider serves. Every call names the store Info answered when Dial called it, and a
// provider whose store is another runs none of them.
type Client struct {
	conn     *grpc.ClientConn
	rpc      journalpb.JournalClient
	provider Provider
}

var _ journal.Journal = (*Client)(nil)

// Dial connects to the provider on the Unix socket at the absolute path socket and calls Info, which has 30 seconds
// to answer. While the provider cannot be reached, the connection is tried again at most about a second apart.
func Dial(ctx context.Context, socket string) (*Client, error) {
	b := backoff.DefaultConfig
	b.MaxDelay = time.Second
	conn, err := grpc.NewClient((&url.URL{Scheme: "unix", Path: socket}).String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: b, MinConnectTimeout: 20 * time.Second}),
	)
	if err != nil {
		return nil, fmt.Errorf("remote: %w", err)
	}
	rpc := journalpb.NewJournalClient(conn)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	info, err := rpc.Info(ctx, &journalpb.InfoRequest{})
	if err != nil {
		conn.Close()
		if status.Code(err) == codes.Unimplemented {
			return nil, fmt.Errorf("%w: %w", ErrUnimplemented, err)
		}
		return nil, fmt.Errorf("remote: info: %w", err)
	}
	if info.GetStore() == "" {
		conn.Close()
		return nil, ErrNoStore
	}
	return &Client{conn: conn, rpc: rpc, provider: Provider{Name: info.GetName(), Version: info.GetVersion(), Store: info.GetStore()}}, nil
}

// Provider returns what Info answered when Dial called it.
func (c *Client) Provider() Provider {
	return c.provider
}

// Close closes the connection; calls in flight fail as not known.
func (c *Client) Close() error {
	return c.conn.Close()
}

func (c *Client) Get(ctx context.Context, key string) ([]byte, string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := c.rpc.Get(ctx, &journalpb.GetRequest{Store: c.provider.Store, Key: key})
	if err != nil {
		return nil, "", answer(err, codes.NotFound, journal.ErrNotFound)
	}
	m, err := s.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, "", answer(err, codes.NotFound, journal.ErrNotFound)
	}
	h := m.GetHeader()
	if h == nil {
		return nil, "", errNoHeader
	}
	data, err := gather(h.GetLength(), func() ([]byte, bool, error) {
		m, err := s.Recv()
		return m.GetChunk(), m.GetHeader() != nil, err
	})
	if err != nil {
		return nil, "", unknown(err)
	}
	return data, h.GetTag(), nil
}

func (c *Client) Create(ctx context.Context, key string, data []byte) (string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := c.rpc.Create(ctx)
	if err != nil {
		return "", answer(err, codes.AlreadyExists, journal.ErrRefused)
	}
	header := &journalpb.CreateHeader{Store: c.provider.Store, Key: key, Length: uint64(len(data))}
	r, err := write(s, &journalpb.CreateRequest{Part: &journalpb.CreateRequest_Header{Header: header}}, data, func(chunk []byte) *journalpb.CreateRequest {
		return &journalpb.CreateRequest{Part: &journalpb.CreateRequest_Chunk{Chunk: chunk}}
	})
	if err != nil {
		return "", answer(err, codes.AlreadyExists, journal.ErrRefused)
	}
	return r.GetTag(), nil
}

func (c *Client) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := c.rpc.Replace(ctx)
	if err != nil {
		return "", answer(err, codes.FailedPrecondition, journal.ErrRefused)
	}
	header := &journalpb.ReplaceHeader{Store: c.provider.Store, Key: key, Tag: tag, Length: uint64(len(data))}
	r, err := write(s, &journalpb.ReplaceRequest{Part: &journalpb.ReplaceRequest_Header{Header: header}}, data, func(chunk []byte) *journalpb.ReplaceRequest {
		return &journalpb.ReplaceRequest{Part: &journalpb.ReplaceRequest_Chunk{Chunk: chunk}}
	})
	if err != nil {
		return "", answer(err, codes.FailedPrecondition, journal.ErrRefused)
	}
	return r.GetTag(), nil
}

func (c *Client) List(ctx context.Context, dir string) ([]string, error) {
	r, err := c.rpc.List(ctx, &journalpb.ListRequest{Store: c.provider.Store, Dir: dir})
	if err != nil {
		return nil, unknown(err)
	}
	return r.GetKeys(), nil
}

func (c *Client) Delete(ctx context.Context, keys ...string) error {
	_, err := c.rpc.Delete(ctx, &journalpb.DeleteRequest{Store: c.provider.Store, Keys: keys})
	return unknown(err)
}

func (c *Client) Append(ctx context.Context, log string, index uint64, data []byte) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := c.rpc.Append(ctx)
	if err != nil {
		return answer(err, codes.AlreadyExists, journal.ErrRefused)
	}
	header := &journalpb.AppendHeader{Store: c.provider.Store, Log: log, Index: index, Length: uint64(len(data))}
	_, err = write(s, &journalpb.AppendRequest{Part: &journalpb.AppendRequest_Header{Header: header}}, data, func(chunk []byte) *journalpb.AppendRequest {
		return &journalpb.AppendRequest{Part: &journalpb.AppendRequest_Chunk{Chunk: chunk}}
	})
	return answer(err, codes.AlreadyExists, journal.ErrRefused)
}

func (c *Client) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := c.rpc.Read(ctx, &journalpb.ReadRequest{Store: c.provider.Store, Log: log, Index: index})
	if err != nil {
		return nil, answer(err, codes.NotFound, journal.ErrNotFound)
	}
	m, err := s.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, answer(err, codes.NotFound, journal.ErrNotFound)
	}
	h := m.GetHeader()
	if h == nil {
		return nil, errNoHeader
	}
	data, err := gather(h.GetLength(), func() ([]byte, bool, error) {
		m, err := s.Recv()
		return m.GetChunk(), m.GetHeader() != nil, err
	})
	if err != nil {
		return nil, unknown(err)
	}
	return data, nil
}

func (c *Client) Trim(ctx context.Context, log string, indexes ...uint64) error {
	_, err := c.rpc.Trim(ctx, &journalpb.TrimRequest{Store: c.provider.Store, Log: log, Indexes: indexes})
	return unknown(err)
}

func answer(err error, code codes.Code, sentinel error) error {
	if err != nil && status.Code(err) == code {
		return fmt.Errorf("%w: %s", sentinel, status.Convert(err).Message())
	}
	return unknown(err)
}

func unknown(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("remote: %w", err)
}

func write[Req, Res any](s grpc.ClientStreamingClient[Req, Res], header *Req, data []byte, chunk func([]byte) *Req) (*Res, error) {
	err := s.Send(header)
	if err == nil {
		err = split(data, func(b []byte) error { return s.Send(chunk(b)) })
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return s.CloseAndRecv()
}

func split(data []byte, send func([]byte) error) error {
	for len(data) > 0 {
		n := min(len(data), chunkSize)
		if err := send(data[:n]); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func gather(length uint64, next func() (chunk []byte, header bool, err error)) ([]byte, error) {
	var data []byte
	for {
		chunk, header, err := next()
		switch {
		case errors.Is(err, io.EOF):
			if uint64(len(data)) != length {
				return nil, fmt.Errorf("remote: the body ends at %d of its %d bytes", len(data), length)
			}
			return data, nil
		case err != nil:
			return nil, err
		case header:
			return nil, errHeaderAgain
		case uint64(len(data))+uint64(len(chunk)) > length:
			return nil, errLong
		}
		data = append(data, chunk...)
	}
}
