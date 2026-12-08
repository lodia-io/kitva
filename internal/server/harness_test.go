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

	"go.kitva.io/kitva/internal/bucket"
	"go.kitva.io/kitva/internal/ledger"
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

func testBucket(t *testing.T) bucket.Bucket {
	t.Helper()
	name := os.Getenv("KITVA_TEST_S3_BUCKET")
	if name == "" {
		return bucket.NewMemory()
	}
	s3, err := bucket.NewS3(t.Context(), os.Getenv("KITVA_TEST_S3_ENDPOINT"), name)
	if err != nil {
		t.Fatal(err)
	}
	b := &prefixed{Bucket: s3, root: fmt.Sprintf("test/%d/%s/", time.Now().UnixNano(), t.Name())}
	if table := os.Getenv("KITVA_TEST_DYNAMODB_TABLE"); table != "" {
		if b.Bucket, err = bucket.NewDynamo(t.Context(), table, s3); err != nil {
			t.Fatal(err)
		}
		// A table lists no deeper than a directory, so a test's items stay until the table goes.
		return b
	}
	t.Cleanup(func() {
		keys, err := s3.List(context.Background(), b.root, "")
		if err == nil {
			err = s3.Delete(context.Background(), keys...)
		}
		if err != nil {
			t.Logf("%s stays in the bucket: %v", b.root, err)
		}
	})
	return b
}

type prefixed struct {
	bucket.Bucket
	root string
}

func (p *prefixed) Get(ctx context.Context, key string) ([]byte, string, error) {
	return p.Bucket.Get(ctx, p.root+key)
}

func (p *prefixed) PutIfAbsent(ctx context.Context, key string, data []byte) (string, error) {
	return p.Bucket.PutIfAbsent(ctx, p.root+key, data)
}

func (p *prefixed) PutIfMatch(ctx context.Context, key string, data []byte, tag string) (string, error) {
	return p.Bucket.PutIfMatch(ctx, p.root+key, data, tag)
}

func (p *prefixed) List(ctx context.Context, prefix, after string) ([]string, error) {
	if after != "" {
		after = p.root + after
	}
	keys, err := p.Bucket.List(ctx, p.root+prefix, after)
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
	return p.Bucket.Delete(ctx, full...)
}

type gate struct {
	bucket.Bucket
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
	return g.Bucket.Get(ctx, key)
}

func (g *gate) PutIfAbsent(ctx context.Context, key string, data []byte) (string, error) {
	g.pass("create", key)
	return g.Bucket.PutIfAbsent(ctx, key, data)
}

func (g *gate) PutIfMatch(ctx context.Context, key string, data []byte, tag string) (string, error) {
	g.pass("replace", key)
	return g.Bucket.PutIfMatch(ctx, key, data, tag)
}

func (g *gate) List(ctx context.Context, prefix, after string) ([]string, error) {
	g.pass("list", prefix)
	return g.Bucket.List(ctx, prefix, after)
}

func (g *gate) Delete(ctx context.Context, keys ...string) error {
	g.pass("delete", "")
	return g.Bucket.Delete(ctx, keys...)
}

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

func startNode(t *testing.T, b bucket.Bucket, prefix string, change func(*Config)) *testNode {
	t.Helper()
	n := newNode(t, b, prefix, change)
	n.serve(t)
	return n
}

func newNode(t *testing.T, b bucket.Bucket, prefix string, change func(*Config)) *testNode {
	t.Helper()
	g := &gate{Bucket: b}
	led, err := ledger.Open(t.Context(), ledger.Config{Bucket: g, Prefix: prefix, TTL: testTTL, Renew: testRenew, Log: testLog()})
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
