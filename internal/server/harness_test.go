package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"go.kitva.io/kitva/internal/journals/dynamodb"
	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/journals/s3"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/journal"
)

var (
	testTTL   = 600 * time.Millisecond
	testRenew = 100 * time.Millisecond
	testScale = 1
)

// KITVA_TEST_S3_BUCKET runs the tests on that bucket, each under a prefix of its own, with the lock's times
// multiplied by KITVA_TEST_SCALE: a bucket a network away answers in tens of milliseconds.
func init() {
	if s, err := strconv.Atoi(os.Getenv("KITVA_TEST_SCALE")); err == nil && s > 1 {
		testScale = s
		testTTL, testRenew = time.Duration(testScale)*testTTL, time.Duration(testScale)*testRenew
	}
}

func testBucket(t *testing.T) journal.Journal {
	t.Helper()
	name := os.Getenv("KITVA_TEST_S3_BUCKET")
	if name == "" {
		return mem.New()
	}
	bucket, err := s3.New(t.Context(), os.Getenv("KITVA_TEST_S3_ENDPOINT"), name)
	if err != nil {
		t.Fatal(err)
	}
	b := &prefixed{Journal: bucket, root: fmt.Sprintf("test/%d/%s/", time.Now().UnixNano(), t.Name())}
	if table := os.Getenv("KITVA_TEST_DYNAMODB_TABLE"); table != "" {
		if b.Journal, err = dynamodb.New(t.Context(), table, bucket); err != nil {
			t.Fatal(err)
		}
		// A table lists no deeper than a directory, so a test's items stay until the table goes.
		return b
	}
	t.Cleanup(func() {
		keys, err := bucket.List(context.Background(), b.root)
		if err == nil {
			err = bucket.Delete(context.Background(), keys...)
		}
		if err != nil {
			t.Logf("%s stays in the bucket: %v", b.root, err)
		}
	})
	return b
}

type prefixed struct {
	journal.Journal
	root string
}

func (p *prefixed) Get(ctx context.Context, key string) ([]byte, string, error) {
	return p.Journal.Get(ctx, p.root+key)
}

func (p *prefixed) Create(ctx context.Context, key string, data []byte) (string, error) {
	return p.Journal.Create(ctx, p.root+key, data)
}

func (p *prefixed) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	return p.Journal.Replace(ctx, p.root+key, data, tag)
}

func (p *prefixed) List(ctx context.Context, dir string) ([]string, error) {
	keys, err := p.Journal.List(ctx, p.root+dir)
	for i := range keys {
		keys[i] = strings.TrimPrefix(keys[i], p.root)
	}
	return keys, err
}

func (p *prefixed) Delete(ctx context.Context, keys ...string) error {
	full := make([]string, len(keys))
	for i, k := range keys {
		full[i] = p.root + k
	}
	return p.Journal.Delete(ctx, full...)
}

func (p *prefixed) Append(ctx context.Context, log string, index uint64, data []byte) error {
	return p.Journal.Append(ctx, p.root+log, index, data)
}

func (p *prefixed) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	return p.Journal.Read(ctx, p.root+log, index)
}

func (p *prefixed) Trim(ctx context.Context, log string, indexes ...uint64) error {
	return p.Journal.Trim(ctx, p.root+log, indexes...)
}

type gate struct {
	journal.Journal
	mu     sync.Mutex
	frozen chan struct{}
	calls  int
	onCall func(n int, op, key string)
}

func (g *gate) pass(op, key string) {
	g.mu.Lock()
	g.calls++
	n, hook := g.calls, g.onCall
	g.mu.Unlock()
	if hook != nil {
		hook(n, op, key)
	}
	g.mu.Lock()
	frozen := g.frozen
	g.mu.Unlock()
	if frozen != nil {
		<-frozen
	}
}

func (g *gate) freeze() {
	g.mu.Lock()
	if g.frozen == nil {
		g.frozen = make(chan struct{})
	}
	g.mu.Unlock()
}

func (g *gate) thaw() {
	g.mu.Lock()
	close(g.frozen)
	g.frozen = nil
	g.mu.Unlock()
}

func (g *gate) Get(ctx context.Context, key string) ([]byte, string, error) {
	g.pass("get", key)
	return g.Journal.Get(ctx, key)
}

func (g *gate) Create(ctx context.Context, key string, data []byte) (string, error) {
	g.pass("create", key)
	return g.Journal.Create(ctx, key, data)
}

func (g *gate) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	g.pass("replace", key)
	return g.Journal.Replace(ctx, key, data, tag)
}

func (g *gate) List(ctx context.Context, dir string) ([]string, error) {
	g.pass("list", dir)
	return g.Journal.List(ctx, dir)
}

func (g *gate) Delete(ctx context.Context, keys ...string) error {
	g.pass("delete", "")
	return g.Journal.Delete(ctx, keys...)
}

func (g *gate) Append(ctx context.Context, log string, index uint64, data []byte) error {
	g.pass("append", logKey(log, index))
	return g.Journal.Append(ctx, log, index, data)
}

func (g *gate) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	g.pass("read", logKey(log, index))
	return g.Journal.Read(ctx, log, index)
}

func (g *gate) Trim(ctx context.Context, log string, indexes ...uint64) error {
	g.pass("trim", log)
	return g.Journal.Trim(ctx, log, indexes...)
}

func logKey(log string, index uint64) string { return fmt.Sprintf("%slog/%020d", log, index) }

type testNode struct {
	*Node
	gate   *gate
	client *clientv3.Client
	stop   context.CancelFunc
	done   chan error
}

func testLog() *slog.Logger {
	if os.Getenv("KITVA_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.DiscardHandler)
}

func startNode(t *testing.T, b journal.Journal, prefix string, change func(*Config)) *testNode {
	t.Helper()
	n := newNode(t, b, prefix, change)
	n.serve(t)
	return n
}

func newNode(t *testing.T, b journal.Journal, prefix string, change func(*Config)) *testNode {
	t.Helper()
	g := &gate{Journal: b}
	led, err := ledger.Open(t.Context(), ledger.Config{Journal: g, Prefix: prefix, TTL: testTTL, Renew: testRenew, Log: testLog()})
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Ledger: led, Log: testLog(), CheckpointSegments: 1 << 30, CheckpointBytes: 1 << 30}
	if change != nil {
		change(&cfg)
	}
	return &testNode{Node: NewNode(cfg), gate: g, done: make(chan error, 1)}
}

func (n *testNode) serve(t *testing.T) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	n.stop = stop
	go func() { n.done <- n.Serve(ctx, lis) }()
	n.client, err = clientv3.New(clientv3.Config{Endpoints: []string{lis.Addr().String()}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		n.client.Close()
		stop()
		n.Kill()
	})
}

func (n *testNode) waitServing(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !n.Serving() {
		if time.Now().After(deadline) {
			t.Fatal("the node does not serve")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (n *testNode) stopInOrder(t *testing.T) {
	t.Helper()
	n.stop()
	select {
	case err := <-n.done:
		if err != nil {
			t.Fatalf("the node ended with %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the node does not stop")
	}
}

func short(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}
