package remote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journalpb"
	"go.kitva.io/kitva/journal/journaltest"
)

func socketPath(t *testing.T) string {
	dir, err := os.MkdirTemp("/tmp", "kitva")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "j.sock")
}

func serving(j journal.Journal, store string) func() (journal.Journal, string) {
	return func() (journal.Journal, string) { return j, store }
}

func start(t *testing.T, socket string, current func() (journal.Journal, string)) (stop func()) {
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, l, "test", "v0", current) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("serve: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func startGRPC(t *testing.T, socket string, register func(*grpc.Server), opts ...grpc.ServerOption) {
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer(opts...)
	register(g)
	done := make(chan error, 1)
	go func() { done <- g.Serve(l) }()
	t.Cleanup(func() {
		g.Stop()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
}

func startService(t *testing.T, socket string, current func() (journal.Journal, string), opts ...grpc.ServerOption) {
	startGRPC(t, socket, func(g *grpc.Server) {
		journalpb.RegisterJournalServer(g, &service{name: "test", version: "v0", current: current})
	}, opts...)
}

func dial(t *testing.T, socket string) *Client {
	c, err := Dial(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func raw(t *testing.T, socket string) journalpb.JournalClient {
	conn, err := grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return journalpb.NewJournalClient(conn)
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "nil"
	case errors.Is(err, journal.ErrRefused):
		return "refused"
	case errors.Is(err, journal.ErrNotFound):
		return "not found"
	default:
		return "not known"
	}
}

type call struct {
	name string
	do   func(context.Context, journal.Journal) error
}

func calls(tag string) []call {
	return []call{
		{"Get", func(ctx context.Context, j journal.Journal) error { _, _, err := j.Get(ctx, "k"); return err }},
		{"Create", func(ctx context.Context, j journal.Journal) error {
			_, err := j.Create(ctx, "created", []byte("created"))
			return err
		}},
		{"Replace", func(ctx context.Context, j journal.Journal) error {
			_, err := j.Replace(ctx, "k", []byte("replaced"), tag)
			return err
		}},
		{"List", func(ctx context.Context, j journal.Journal) error { _, err := j.List(ctx, ""); return err }},
		{"Delete", func(ctx context.Context, j journal.Journal) error { return j.Delete(ctx, "k") }},
		{"Append", func(ctx context.Context, j journal.Journal) error { return j.Append(ctx, "l/", 2, []byte("appended")) }},
		{"Read", func(ctx context.Context, j journal.Journal) error { _, err := j.Read(ctx, "l/", 1); return err }},
		{"Trim", func(ctx context.Context, j journal.Journal) error { return j.Trim(ctx, "l/", 1) }},
	}
}

func TestTheKitPassesOverASocketWithTwoClientsOfOneStore(t *testing.T) {
	socket := socketPath(t)
	start(t, socket, serving(mem.New(), "mem"))
	journaltest.Run(t, func() journal.Journal { return dial(t, socket) })
}

func TestDialAnswersWhatInfoNamed(t *testing.T) {
	socket := socketPath(t)
	start(t, socket, serving(mem.New(), "mem:1"))
	if got, want := dial(t, socket).Provider(), (Provider{Name: "test", Version: "v0", Store: "mem:1"}); got != want {
		t.Fatalf("Provider() = %+v, want %+v", got, want)
	}
}

func TestAJournalsErrorCrossesAsASentinelOnlyFromTheCallThatOwnsIt(t *testing.T) {
	owners := map[error][]string{journal.ErrNotFound: {"Get", "Read"}, journal.ErrRefused: {"Create", "Replace", "Append"}}
	for _, e := range []struct {
		name     string
		err      error
		sentinel error
	}{
		{"a wrapped NOT_FOUND", fmt.Errorf("backend: %w", status.Error(codes.NotFound, "gone")), nil},
		{"a wrapped ALREADY_EXISTS", fmt.Errorf("backend: %w", status.Error(codes.AlreadyExists, "there")), nil},
		{"a wrapped FAILED_PRECONDITION", fmt.Errorf("backend: %w", status.Error(codes.FailedPrecondition, "moved")), nil},
		{"a wrapped not found", fmt.Errorf("backend: %w", journal.ErrNotFound), journal.ErrNotFound},
		{"a wrapped refusal", fmt.Errorf("backend: %w", journal.ErrRefused), journal.ErrRefused},
	} {
		m := mem.New()
		socket := socketPath(t)
		start(t, socket, serving(m, "s"))
		c := dial(t, socket)
		m.Before = func(mem.Call) error { return e.err }
		for _, call := range calls("tag") {
			t.Run(e.name+"/"+call.name, func(t *testing.T) {
				err := call.do(t.Context(), c)
				want := "not known"
				if e.sentinel != nil && slices.Contains(owners[e.sentinel], call.name) {
					want = outcome(e.sentinel)
				}
				if got := outcome(err); got != want {
					t.Fatalf("%s answered %s (%v), want %s", call.name, got, err, want)
				}
				if want != "not known" {
					return
				}
				if code := status.Code(err); code != codes.Unavailable {
					t.Errorf("%s crossed with %s, want Unavailable", call.name, code)
				}
				if !strings.Contains(err.Error(), "backend: ") {
					t.Errorf("%s answered %q, which drops the journal's text", call.name, err)
				}
			})
		}
	}
}

type coded struct {
	journalpb.UnimplementedJournalServer
	code codes.Code
}

func (c coded) err() error { return status.Error(c.code, "coded") }

func (coded) Info(context.Context, *journalpb.InfoRequest) (*journalpb.InfoResponse, error) {
	return &journalpb.InfoResponse{Store: "s"}, nil
}

func (c coded) Get(*journalpb.GetRequest, grpc.ServerStreamingServer[journalpb.GetResponse]) error {
	return c.err()
}

func (c coded) Create(grpc.ClientStreamingServer[journalpb.CreateRequest, journalpb.CreateResponse]) error {
	return c.err()
}

func (c coded) Replace(grpc.ClientStreamingServer[journalpb.ReplaceRequest, journalpb.ReplaceResponse]) error {
	return c.err()
}

func (c coded) List(context.Context, *journalpb.ListRequest) (*journalpb.ListResponse, error) {
	return nil, c.err()
}

func (c coded) Delete(context.Context, *journalpb.DeleteRequest) (*journalpb.DeleteResponse, error) {
	return nil, c.err()
}

func (c coded) Append(grpc.ClientStreamingServer[journalpb.AppendRequest, journalpb.AppendResponse]) error {
	return c.err()
}

func (c coded) Read(*journalpb.ReadRequest, grpc.ServerStreamingServer[journalpb.ReadResponse]) error {
	return c.err()
}

func (c coded) Trim(context.Context, *journalpb.TrimRequest) (*journalpb.TrimResponse, error) {
	return nil, c.err()
}

func TestTheClientTakesACodeOnlyFromTheCallThatOwnsIt(t *testing.T) {
	owners := map[codes.Code]map[string]string{
		codes.NotFound:           {"Get": "not found", "Read": "not found"},
		codes.AlreadyExists:      {"Create": "refused", "Append": "refused"},
		codes.FailedPrecondition: {"Replace": "refused"},
	}
	for _, code := range []codes.Code{codes.NotFound, codes.AlreadyExists, codes.FailedPrecondition, codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.Unknown} {
		socket := socketPath(t)
		startGRPC(t, socket, func(g *grpc.Server) { journalpb.RegisterJournalServer(g, coded{code: code}) })
		c := dial(t, socket)
		for _, call := range calls("tag") {
			t.Run(code.String()+"/"+call.name, func(t *testing.T) {
				want, ok := owners[code][call.name]
				if !ok {
					want = "not known"
				}
				if err := call.do(t.Context(), c); outcome(err) != want {
					t.Fatalf("%s answered %s (%v), want %s", call.name, outcome(err), err, want)
				}
			})
		}
	}
}

func TestACallPastItsDeadlineIsNotKnown(t *testing.T) {
	m := mem.New()
	socket := socketPath(t)
	start(t, socket, serving(m, "s"))
	c := dial(t, socket)
	m.Before = func(mem.Call) error {
		time.Sleep(300 * time.Millisecond)
		return nil
	}
	for _, call := range calls("tag") {
		t.Run(call.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			err := call.do(ctx, c)
			if outcome(err) != "not known" || status.Code(err) != codes.DeadlineExceeded {
				t.Fatalf("%s past its deadline answered %s (%v), want not known with DeadlineExceeded", call.name, outcome(err), err)
			}
		})
	}
}

type state struct {
	keys    []string
	k       []byte
	tag     string
	indexes []uint64
}

func stateOf(t *testing.T, m *mem.Journal) state {
	keys, err := m.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(keys)
	k, tag, _ := m.Get(t.Context(), "k")
	return state{keys: keys, k: k, tag: tag, indexes: m.Indexes("l/")}
}

func (s state) String() string {
	return fmt.Sprintf("keys %q, k %q under %s, entries %v of l/", s.keys, s.k, s.tag, s.indexes)
}

func TestEachCallNamingAnotherStoreIsNotRunAndIsNotKnown(t *testing.T) {
	m := mem.New()
	tag, err := m.Create(t.Context(), "k", []byte("kept"))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Append(t.Context(), "l/", 1, []byte("entry")); err != nil {
		t.Fatal(err)
	}
	want := stateOf(t, m).String()
	var ran atomic.Int64
	m.Before = func(mem.Call) error {
		ran.Add(1)
		return nil
	}
	socket := socketPath(t)
	start(t, socket, serving(m, "ours"))
	c := dial(t, socket)
	c.provider.Store = "theirs"
	for _, call := range calls(tag) {
		t.Run(call.name, func(t *testing.T) {
			err := call.do(t.Context(), c)
			if outcome(err) != "not known" || status.Code(err) != codes.Unavailable {
				t.Errorf("%s naming another store answered %s (%v), want not known with Unavailable", call.name, outcome(err), err)
			}
			if n := ran.Load(); n > 0 {
				t.Errorf("%d calls reached the journal", n)
			}
			if got := stateOf(t, m).String(); got != want {
				t.Errorf("the journal holds %s, want %s", got, want)
			}
			ran.Store(0)
		})
	}
}

type scripted struct {
	journalpb.UnimplementedJournalServer
	parts []any
}

func (scripted) Info(context.Context, *journalpb.InfoRequest) (*journalpb.InfoResponse, error) {
	return &journalpb.InfoResponse{Store: "s"}, nil
}

func (s scripted) Get(_ *journalpb.GetRequest, stream grpc.ServerStreamingServer[journalpb.GetResponse]) error {
	for _, p := range s.parts {
		m := &journalpb.GetResponse{Part: &journalpb.GetResponse_Header{Header: &journalpb.GetHeader{Tag: "t"}}}
		switch p := p.(type) {
		case uint64:
			m.GetHeader().Length = p
		case []byte:
			m.Part = &journalpb.GetResponse_Chunk{Chunk: p}
		case error:
			return p
		}
		if err := stream.Send(m); err != nil {
			return err
		}
	}
	return nil
}

func (s scripted) Read(_ *journalpb.ReadRequest, stream grpc.ServerStreamingServer[journalpb.ReadResponse]) error {
	for _, p := range s.parts {
		m := &journalpb.ReadResponse{Part: &journalpb.ReadResponse_Header{Header: &journalpb.ReadHeader{}}}
		switch p := p.(type) {
		case uint64:
			m.GetHeader().Length = p
		case []byte:
			m.Part = &journalpb.ReadResponse_Chunk{Chunk: p}
		case error:
			return p
		}
		if err := stream.Send(m); err != nil {
			return err
		}
	}
	return nil
}

func TestAReadWhoseBodyIsNotWholeIsNotKnown(t *testing.T) {
	ten := []byte("0123456789")
	for _, s := range []struct {
		name  string
		parts []any
		want  string
	}{
		{"whole", []any{uint64(10), ten[:4], ten[4:]}, "nil"},
		{"short", []any{uint64(10), ten[:4], ten[4:9]}, "not known"},
		{"long", []any{uint64(10), ten[:4], ten[4:], []byte("!")}, "not known"},
		{"without a header", nil, "not known"},
		{"a chunk before the header", []any{ten, uint64(10)}, "not known"},
		{"a second header", []any{uint64(10), ten, uint64(0)}, "not known"},
		{"a header and then not found", []any{uint64(10), status.Error(codes.NotFound, "gone")}, "not known"},
		{"a body cut short by not found", []any{uint64(10), ten[:4], status.Error(codes.NotFound, "gone")}, "not known"},
	} {
		socket := socketPath(t)
		startGRPC(t, socket, func(g *grpc.Server) { journalpb.RegisterJournalServer(g, scripted{parts: s.parts}) })
		c := dial(t, socket)
		t.Run("Get/"+s.name, func(t *testing.T) {
			data, _, err := c.Get(t.Context(), "k")
			if outcome(err) != s.want || err == nil && !bytes.Equal(data, ten) {
				t.Fatalf("Get answered %q, %s (%v), want %s", data, outcome(err), err, s.want)
			}
		})
		t.Run("Read/"+s.name, func(t *testing.T) {
			data, err := c.Read(t.Context(), "l/", 1)
			if outcome(err) != s.want || err == nil && !bytes.Equal(data, ten) {
				t.Fatalf("Read answered %q, %s (%v), want %s", data, outcome(err), err, s.want)
			}
		})
	}
}

func TestAWriteWhoseBodyIsNotWholeIsNotRun(t *testing.T) {
	m := mem.New()
	tag, err := m.Create(t.Context(), "k", []byte("kept"))
	if err != nil {
		t.Fatal(err)
	}
	want := stateOf(t, m).String()
	socket := socketPath(t)
	start(t, socket, serving(m, "s"))
	rpc := raw(t, socket)
	for _, b := range []struct {
		name   string
		chunks [][]byte
	}{
		{"short", [][]byte{[]byte("0123"), []byte("45678")}},
		{"long", [][]byte{[]byte("0123"), []byte("456789"), []byte("!")}},
		{"empty", nil},
	} {
		t.Run("Create/"+b.name, func(t *testing.T) {
			s, err := rpc.Create(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			msgs := []*journalpb.CreateRequest{{Part: &journalpb.CreateRequest_Header{Header: &journalpb.CreateHeader{Store: "s", Key: "created", Length: 10}}}}
			for _, c := range b.chunks {
				msgs = append(msgs, &journalpb.CreateRequest{Part: &journalpb.CreateRequest_Chunk{Chunk: c}})
			}
			_, err = sendAll(s, msgs)
			if status.Code(err) != codes.Unavailable {
				t.Errorf("a create whose body is %s answered %v, want Unavailable", b.name, err)
			}
			if got := stateOf(t, m).String(); got != want {
				t.Errorf("the journal holds %s, want %s", got, want)
			}
		})
		t.Run("Replace/"+b.name, func(t *testing.T) {
			s, err := rpc.Replace(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			msgs := []*journalpb.ReplaceRequest{{Part: &journalpb.ReplaceRequest_Header{Header: &journalpb.ReplaceHeader{Store: "s", Key: "k", Tag: tag, Length: 10}}}}
			for _, c := range b.chunks {
				msgs = append(msgs, &journalpb.ReplaceRequest{Part: &journalpb.ReplaceRequest_Chunk{Chunk: c}})
			}
			_, err = sendAll(s, msgs)
			if status.Code(err) != codes.Unavailable {
				t.Errorf("a replace whose body is %s answered %v, want Unavailable", b.name, err)
			}
			if got := stateOf(t, m).String(); got != want {
				t.Errorf("the journal holds %s, want %s", got, want)
			}
		})
		t.Run("Append/"+b.name, func(t *testing.T) {
			s, err := rpc.Append(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			msgs := []*journalpb.AppendRequest{{Part: &journalpb.AppendRequest_Header{Header: &journalpb.AppendHeader{Store: "s", Log: "l/", Index: 1, Length: 10}}}}
			for _, c := range b.chunks {
				msgs = append(msgs, &journalpb.AppendRequest{Part: &journalpb.AppendRequest_Chunk{Chunk: c}})
			}
			_, err = sendAll(s, msgs)
			if status.Code(err) != codes.Unavailable {
				t.Errorf("an append whose body is %s answered %v, want Unavailable", b.name, err)
			}
			if got := stateOf(t, m).String(); got != want {
				t.Errorf("the journal holds %s, want %s", got, want)
			}
		})
	}
}

func sendAll[Req, Res any](s grpc.ClientStreamingClient[Req, Res], msgs []*Req) (*Res, error) {
	for _, m := range msgs {
		if err := s.Send(m); err != nil {
			break
		}
	}
	return s.CloseAndRecv()
}

func TestAWriteWithoutAHeaderIsNotRun(t *testing.T) {
	m := mem.New()
	socket := socketPath(t)
	start(t, socket, serving(m, "s"))
	s, err := raw(t, socket).Create(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, err = sendAll(s, []*journalpb.CreateRequest{{Part: &journalpb.CreateRequest_Chunk{Chunk: []byte("body")}}})
	if status.Code(err) != codes.Unavailable {
		t.Errorf("a create without a header answered %v, want Unavailable", err)
	}
	if got := stateOf(t, m); len(got.keys) > 0 {
		t.Errorf("the journal holds %s", got)
	}
}

type sizes struct {
	grpc.ServerStream
	largest *atomic.Int64
}

func (s sizes) note(m any) {
	n := int64(proto.Size(m.(proto.Message)))
	for {
		old := s.largest.Load()
		if n <= old || s.largest.CompareAndSwap(old, n) {
			return
		}
	}
}

func (s sizes) SendMsg(m any) error {
	s.note(m)
	return s.ServerStream.SendMsg(m)
}

func (s sizes) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	s.note(m)
	return nil
}

func TestBodiesOf8MiBCrossInMessagesOfAtMostAChunk(t *testing.T) {
	var largest atomic.Int64
	socket := socketPath(t)
	startService(t, socket, serving(mem.New(), "s"), grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
		return h(srv, sizes{ss, &largest})
	}))
	c := dial(t, socket)
	ctx := t.Context()
	first, second := bytes.Repeat([]byte("a"), 8<<20), bytes.Repeat([]byte("b"), 8<<20+1)
	tag, err := c.Create(ctx, "k", first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Replace(ctx, "k", second, tag); err != nil {
		t.Fatal(err)
	}
	if err := c.Append(ctx, "l/", 1, first); err != nil {
		t.Fatal(err)
	}
	if got, _, err := c.Get(ctx, "k"); err != nil || !bytes.Equal(got, second) {
		t.Fatalf("Get answered %d bytes (%v), want %d", len(got), err, len(second))
	}
	if got, err := c.Read(ctx, "l/", 1); err != nil || !bytes.Equal(got, first) {
		t.Fatalf("Read answered %d bytes (%v), want %d", len(got), err, len(first))
	}
	if n := largest.Load(); n < chunkSize || n > chunkSize+16 {
		t.Fatalf("the largest message is %d bytes, want a chunk of %d and its framing", n, chunkSize)
	}
}

func servedWithin(t *testing.T, c *Client, bound time.Duration) {
	t.Helper()
	began := time.Now()
	for {
		_, _, err := c.Get(t.Context(), "k")
		if err == nil {
			t.Logf("served again after %v", time.Since(began).Round(time.Millisecond))
			return
		}
		if outcome(err) != "not known" {
			t.Fatalf("a get while the provider comes back answered %s (%v)", outcome(err), err)
		}
		if time.Since(began) > bound {
			t.Fatalf("not served again within %v: %v", bound, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestAProviderRestartedOnItsOwnStoreIsServedAgainAndOnAnotherIsRefused(t *testing.T) {
	ours, theirs := mem.New(), mem.New()
	socket := socketPath(t)
	stop := start(t, socket, serving(ours, "ours"))
	c := dial(t, socket)
	if _, err := c.Create(t.Context(), "k", []byte("kept")); err != nil {
		t.Fatal(err)
	}
	stop()
	if _, _, err := c.Get(t.Context(), "k"); outcome(err) != "not known" {
		t.Fatalf("a get while the provider is stopped answered %s (%v), want not known", outcome(err), err)
	}

	stop = start(t, socket, serving(ours, "ours"))
	servedWithin(t, c, 5*time.Second)
	stop()

	var asked, ran atomic.Int64
	theirs.Before = func(mem.Call) error {
		ran.Add(1)
		return nil
	}
	stop = start(t, socket, func() (journal.Journal, string) {
		asked.Add(1)
		return theirs, "theirs"
	})
	began := time.Now()
	for asked.Load() == 0 {
		if _, _, err := c.Get(t.Context(), "k"); outcome(err) != "not known" {
			t.Fatalf("a get of a provider on another store answered %s (%v), want not known", outcome(err), err)
		}
		if time.Since(began) > 5*time.Second {
			t.Fatal("the client did not reach the provider on another store within 5s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, call := range calls("tag") {
		if err := call.do(t.Context(), c); outcome(err) != "not known" {
			t.Errorf("%s to a provider on another store answered %s (%v), want not known", call.name, outcome(err), err)
		}
	}
	if n := ran.Load(); n > 0 {
		t.Errorf("%d calls reached the other store's journal", n)
	}
	stop()

	start(t, socket, serving(ours, "ours"))
	servedWithin(t, c, 5*time.Second)
	if got := stateOf(t, ours).String(); got != (state{keys: []string{"k"}, k: []byte("kept"), tag: mustTag(t, ours)}).String() {
		t.Errorf("our journal holds %s", got)
	}
}

func mustTag(t *testing.T, m *mem.Journal) string {
	_, tag, err := m.Get(t.Context(), "k")
	if err != nil {
		t.Fatal(err)
	}
	return tag
}

func TestDialOfASocketNobodyServesFailsAsNotKnown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	began := time.Now()
	c, err := Dial(ctx, socketPath(t))
	if err == nil {
		c.Close()
		t.Fatal("Dial of a socket nobody serves answered nil")
	}
	if errors.Is(err, ErrUnimplemented) || outcome(err) != "not known" {
		t.Errorf("Dial of a socket nobody serves answered %v, want an error not known", err)
	}
	if d := time.Since(began); d > 5*time.Second {
		t.Errorf("Dial of a socket nobody serves took %v", d)
	}
}

func TestDialOfAServerWithoutTheJournalIsUnimplemented(t *testing.T) {
	socket := socketPath(t)
	startGRPC(t, socket, func(*grpc.Server) {})
	c, err := Dial(t.Context(), socket)
	if err == nil {
		c.Close()
		t.Fatal("Dial of a server without kitva.journal.v1 answered nil")
	}
	if !errors.Is(err, ErrUnimplemented) {
		t.Errorf("Dial of a server without kitva.journal.v1 answered %v, want ErrUnimplemented", err)
	}
}

func TestDialRefusesAProviderThatNamesNoStore(t *testing.T) {
	socket := socketPath(t)
	start(t, socket, serving(mem.New(), ""))
	c, err := Dial(t.Context(), socket)
	if err == nil {
		c.Close()
		t.Fatal("Dial of a provider that names no store answered nil")
	}
	if !errors.Is(err, ErrNoStore) {
		t.Errorf("Dial of a provider that names no store answered %v, want ErrNoStore", err)
	}
}

type bounded struct {
	journalpb.UnimplementedJournalServer
	left chan time.Duration
}

func (b bounded) Info(ctx context.Context, _ *journalpb.InfoRequest) (*journalpb.InfoResponse, error) {
	deadline, _ := ctx.Deadline()
	b.left <- time.Until(deadline)
	return &journalpb.InfoResponse{Name: "bounded", Version: "v0", Store: "store"}, nil
}

func TestDialWaitsForInfoHalfAMinuteAtMost(t *testing.T) {
	socket := socketPath(t)
	b := bounded{left: make(chan time.Duration, 1)}
	startGRPC(t, socket, func(s *grpc.Server) { journalpb.RegisterJournalServer(s, b) })
	c, err := Dial(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if left := <-b.left; left < 20*time.Second || left > 30*time.Second {
		t.Errorf("Info was given %v, want 30 s", left)
	}
}

func TestServeReturnsOnlyOnceEveryHandlerHasReturned(t *testing.T) {
	m := mem.New()
	entered, release := make(chan struct{}), make(chan struct{})
	var returned atomic.Bool
	m.Before = func(c mem.Call) error {
		if c.Op == "get" {
			close(entered)
			<-release
			returned.Store(true)
		}
		return nil
	}
	socket := socketPath(t)
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, l, "test", "v0", serving(m, "s")) }()
	c := dial(t, socket)
	go func() { _, _, _ = c.Get(context.Background(), "k") }()
	<-entered
	cancel()
	select {
	case err := <-done:
		t.Errorf("Serve returned %v while a handler was still in the journal (handler returned: %v)", err, returned.Load())
		close(release)
		return
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTheStoreChecksCleanupEndsWithinItsBound(t *testing.T) {
	bound := cleanupBound
	cleanupBound = 200 * time.Millisecond
	t.Cleanup(func() { cleanupBound = bound })
	m := mem.New()
	release := make(chan struct{})
	m.Before = func(c mem.Call) error {
		if c.Op == "delete" {
			<-release
		}
		return nil
	}
	defer close(release)
	socket := socketPath(t)
	start(t, socket, serving(m, "s"))
	done := make(chan []string, 1)
	go func() { done <- Test(t.Context(), socket, "t/").Failed }()
	select {
	case failed := <-done:
		if !slices.ContainsFunc(failed, func(f string) bool { return strings.HasPrefix(f, "cleanup: a delete failed") }) {
			t.Errorf("the check answered %q, want a cleanup whose delete failed", failed)
		}
	case <-time.After(5 * time.Second):
		t.Error("the check had not returned 5 s after its cleanup began to wait on a delete that never answers")
	}
}

func TestTheStoreCheckPassesOverServeAndLeavesNothing(t *testing.T) {
	m := mem.New()
	var logs []string
	m.Before = func(c mem.Call) error {
		if c.Log != "" {
			logs = append(logs, c.Log)
		}
		return nil
	}
	socket := socketPath(t)
	start(t, socket, serving(m, "s"))
	if r := Test(t.Context(), socket, "t/"); r.Name != "another-store" || len(r.Failed) > 0 {
		t.Fatalf("the check on Serve answered %+v", r)
	}
	if got := stateOf(t, m); len(got.keys) > 0 {
		t.Errorf("the check left %s", got)
	}
	for _, log := range logs {
		if got := m.Indexes(log); len(got) > 0 {
			t.Errorf("the check left entries %v of %s", got, log)
		}
	}
}

func naming(store string) func(any) {
	return func(m any) {
		msg := m.(proto.Message).ProtoReflect()
		if h := msg.Descriptor().Fields().ByName("header"); h != nil {
			if !msg.Has(h) {
				return
			}
			msg = msg.Mutable(h).Message()
		}
		if f := msg.Descriptor().Fields().ByName("store"); f != nil {
			msg.Set(f, protoreflect.ValueOfString(store))
		}
	}
}

type rewritten struct {
	grpc.ServerStream
	rewrite func(any)
}

func (r rewritten) RecvMsg(m any) error {
	if err := r.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	r.rewrite(m)
	return nil
}

func TestTheStoreCheckFailsAProviderThatRunsACallNamingAnotherStore(t *testing.T) {
	failures := map[string]string{
		"Get":     "store: a get of k naming another store answered nil, want an answer not known",
		"Create":  "store: a create of created naming another store answered nil, want an answer not known",
		"Replace": "store: a replace of k naming another store answered nil, want an answer not known",
		"List":    "store: a list of the directory naming another store answered nil, want an answer not known",
		"Delete":  "store: a delete of k naming another store answered nil, want an answer not known",
		"Append":  "store: an append of entry 2 of l/ naming another store answered nil, want an answer not known",
		"Read":    "store: a read of entry 1 of l/ naming another store answered nil, want an answer not known",
		"Trim":    "store: a trim of entry 1 of l/ naming another store answered nil, want an answer not known",
	}
	for method, want := range failures {
		t.Run(method, func(t *testing.T) {
			ours := naming("s")
			socket := socketPath(t)
			startService(t, socket, serving(mem.New(), "s"),
				grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
					if path.Base(info.FullMethod) == method {
						ours(req)
					}
					return h(ctx, req)
				}),
				grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
					if path.Base(info.FullMethod) == method {
						ss = rewritten{ss, ours}
					}
					return h(srv, ss)
				}),
			)
			r := Test(t.Context(), socket, "t/")
			if !slices.Contains(r.Failed, want) {
				t.Fatalf("the check found %q, want %q among them", r.Failed, want)
			}
		})
	}
}
