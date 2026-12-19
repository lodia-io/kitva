package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"math/rand/v2"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/internal/sim"
	"go.kitva.io/kitva/journal"
)

func writers(t *testing.T, j journal.Journal, prefix string, upTo uint64) map[string]int {
	t.Helper()
	out := map[string]int{}
	var in sim.Stream
	for n := uint64(1); ; n++ {
		data, err := j.Read(t.Context(), prefix, n)
		switch {
		case errors.Is(err, journal.ErrNotFound) && n <= upTo:
			in = sim.Stream{}
			continue
		case errors.Is(err, journal.ErrNotFound):
			return out
		case err != nil:
			t.Fatal(err)
		}
		seg, err := in.Read(data)
		if err != nil {
			t.Fatalf("entry %d: %v", n, err)
		}
		out[seg.Writer]++
	}
}

func bump(ctx context.Context, c *clientv3.Client, rev int64, value int) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	got, err := c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision("/counter"), "=", rev)).Then(clientv3.OpPut("/counter", strconv.Itoa(value))).Commit()
	if err != nil {
		return 0, err
	}
	if !got.Succeeded {
		return 0, errors.New("the counter moved under its only writer")
	}
	return got.Header.Revision, nil
}

func counter(t *testing.T, c *clientv3.Client) (int, int64) {
	t.Helper()
	got, err := c.Get(short(t), "/counter")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Kvs) == 0 {
		return 0, 0
	}
	n, _ := strconv.Atoi(string(got.Kvs[0].Value))
	return n, got.Kvs[0].ModRevision
}

type unchallenged struct {
	journal.Journal
	read atomic.Pointer[time.Time]
}

func (u *unchallenged) Get(ctx context.Context, key string) ([]byte, string, error) {
	sent := time.Now()
	data, tag, err := u.Journal.Get(ctx, key)
	lock := &kitvapb.Lock{}
	if err == nil && key == "t/lock" && protojson.Unmarshal(data, lock) == nil && lock.Challenger == "" {
		u.read.Store(&sent)
	}
	return data, tag, err
}

func TestASecondNodeBesideALivingOneNeverWritesTheLog(t *testing.T) {
	mem := testBucket(t)
	locks := &unchallenged{Journal: mem}
	a := startNode(t, locks, "t/", nil)
	a.waitServing(t)
	b := startNode(t, mem, "t/", nil)
	var rev int64
	var err error
	for i := 1; i <= 30; i++ {
		if rev, err = bump(t.Context(), a.client, rev, i); err != nil {
			t.Fatal(err)
		}
		time.Sleep(testTTL / 10)
	}
	if b.Serving() {
		t.Fatal("the second node serves beside the first")
	}
	if got := writers(t, mem, "t/", a.Ledger.Loaded()); len(got) != 1 || got[a.Ledger.Sign().Holder] == 0 {
		t.Fatalf("the log's writers: %v", got)
	}

	a.Kill()
	b.waitServing(t)
	if took := time.Since(*locks.read.Load()); took < testTTL {
		t.Fatalf("the second node took over %v after the first sent its last read of an unchallenged lock, before that ran out", took)
	}
	n, at := counter(t, b.client)
	if n != 30 || at != rev {
		t.Fatalf("the second node has the counter at %d (revision %d), want 30 (%d)", n, at, rev)
	}
	next, err := bump(t.Context(), b.client, at, 31)
	if err != nil || next != rev+1 {
		t.Fatalf("the first write after the takeover: revision %d, %v", next, err)
	}
}

func TestAWriterThatWakesAfterATakeoverWritesNothing(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	rev, err := bump(t.Context(), a.client, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	a.gate.freeze()
	late := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, err := a.client.Put(ctx, "/late", "from the first node")
		late <- err
	}()

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	if _, err := a.client.Get(short(t), "/counter"); err == nil {
		t.Fatal("the first node still answers reads after its lock ran out")
	}
	if _, err := bump(t.Context(), b.client, rev, 2); err != nil {
		t.Fatal(err)
	}

	a.gate.thaw()
	if err := <-late; err == nil {
		t.Fatal("the first node acknowledged a write after the takeover")
	}
	select {
	case err := <-a.done:
		if !errors.Is(err, ledger.ErrFenced) {
			t.Fatalf("the first node ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first node lives on")
	}
	if got, err := b.client.Get(short(t), "/late"); err != nil || len(got.Kvs) != 0 {
		t.Fatalf("the late write on the second node: %v %v", got, err)
	}
	if n, _ := counter(t, b.client); n != 2 {
		t.Fatalf("the counter is %d", n)
	}
}

func TestAnIdleWriterFencedByItsReadOfTheLockEnds(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	a.gate.freeze()
	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	a.gate.thaw()
	select {
	case err := <-a.done:
		if !errors.Is(err, ledger.ErrFenced) {
			t.Fatalf("the first node ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first node lives on")
	}
}

func TestAWriteInFlightAtATakeoverIsNotAcknowledged(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	if _, err := bump(t.Context(), a.client, 0, 1); err != nil {
		t.Fatal(err)
	}
	a.gate.mu.Lock()
	a.gate.onCall = func(op, key string) {
		if op == "append" {
			a.gate.freeze()
		}
	}
	a.gate.mu.Unlock()
	late := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, err := a.client.Put(ctx, "/late", "from the first node")
		late <- err
	}()

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	if got, err := b.client.Get(short(t), "/late"); err != nil || len(got.Kvs) != 0 {
		t.Fatalf("the second node's read before the first wakes: %v %v", got, err)
	}
	a.gate.mu.Lock()
	a.gate.onCall = nil
	a.gate.mu.Unlock()
	a.gate.thaw()
	if err := <-late; err == nil {
		t.Fatal("the first node acknowledged a write the second node had already answered without")
	}
	if got := writers(t, mem, "t/", b.Ledger.Loaded()); got[a.Ledger.Sign().Holder] != 2 {
		t.Fatalf("the first node's segments: %v", got)
	}
}

func TestAStopInOrderHandsOverAtOnce(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	rev, err := bump(t.Context(), a.client, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	a.stopInOrder(t)
	b := newNode(t, mem, "t/", nil)
	started := time.Now()
	b.serve(t)
	b.waitServing(t)
	if took := time.Since(started); took > testTTL/2 {
		t.Fatalf("the takeover of a released lock took %v", took)
	}
	if n, at := counter(t, b.client); n != 1 || at != rev {
		t.Fatalf("the counter is %d at %d", n, at)
	}
}

type stalling struct {
	journal.Journal
	mu      sync.Mutex
	op, key string
	cut     func(context.Context) error
	reached chan struct{}
	hit     bool
}

func (s *stalling) on(op, key string, cut func(context.Context) error) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.op, s.key, s.cut, s.reached, s.hit = op, key, cut, make(chan struct{}), false
	return s.reached
}

func (s *stalling) stall(ctx context.Context, op, key string) error {
	s.mu.Lock()
	first := !s.hit && op == s.op && strings.HasPrefix(key, s.key)
	if first {
		s.hit = true
		close(s.reached)
	}
	cut := s.cut
	s.mu.Unlock()
	if first {
		<-ctx.Done()
		return cut(ctx)
	}
	return ctx.Err()
}

func (s *stalling) Get(ctx context.Context, key string) ([]byte, string, error) {
	if err := s.stall(ctx, "get", key); err != nil {
		return nil, "", err
	}
	return s.Journal.Get(ctx, key)
}

func (s *stalling) Create(ctx context.Context, key string, data []byte) (string, error) {
	if err := s.stall(ctx, "create", key); err != nil {
		return "", err
	}
	return s.Journal.Create(ctx, key, data)
}

func (s *stalling) Append(ctx context.Context, log string, index uint64, data []byte) error {
	if err := s.stall(ctx, "append", log); err != nil {
		return err
	}
	return s.Journal.Append(ctx, log, index, data)
}

func (s *stalling) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	if err := s.stall(ctx, "read", log); err != nil {
		return nil, err
	}
	return s.Journal.Read(ctx, log, index)
}

type logLines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logLines) aboveInfo() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var lines []string
	for line := range strings.Lines(l.buf.String()) {
		_, rest, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		if !strings.HasPrefix(rest, "level=INFO ") {
			lines = append(lines, rest)
		}
	}
	return lines
}

type busy struct {
	busy, op, key string
	held          bool
	ask           func(t *testing.T, n *testNode) (answered func())
	warns         string
}

var busyAtTheStop = []busy{
	{"following the log as a standby", "read", "t/", true, nil, "the journal cannot be read"},
	{"reading the lock as a standby", "get", "t/lock", true, nil, "the lock cannot be read"},
	{"taking the lock", "create", "t/lock", false, nil, "the lock cannot be written"},
	{"appending its term's first segment", "append", "t/", false, nil, "a segment cannot be written"},
	{"appending a segment", "append", "t/", false, func(t *testing.T, n *testNode) func() {
		ctx := short(t)
		put := make(chan error, 1)
		go func() {
			_, err := n.client.Put(ctx, "/k", "v")
			put <- err
		}()
		return func() {
			if err := <-put; err == nil || !strings.Contains(err.Error(), "kitva: stopped") {
				t.Errorf("the put cut short by the stop answered %v", err)
			}
		}
	}, "a segment cannot be written"},
	{"writing a checkpoint", "create", "t/checkpoint/", false, func(t *testing.T, n *testNode) func() {
		ctx := short(t)
		answered := make(chan error, 1)
		go func() { answered <- n.Checkpoint(ctx) }()
		return func() { t.Logf("the checkpoint answered %v", <-answered) }
	}, "an object of a checkpoint cannot be written"},
}

func (c busy) stop(t *testing.T, cut func(context.Context) error) (aboveInfo []string) {
	mem := testBucket(t)
	if c.held {
		a := startNode(t, mem, "t/", nil)
		a.waitServing(t)
		if _, err := a.client.Put(short(t), "/k", "v"); err != nil {
			t.Fatal(err)
		}
	}
	st := &stalling{Journal: mem}
	logged := &logLines{}
	n := newNode(t, st, "t/", func(cfg *Config) {
		cfg.Log = slog.New(slog.NewTextHandler(logged, nil))
		cfg.Ledger.Log = cfg.Log
	})
	var reached <-chan struct{}
	answered := func() {}
	if c.ask == nil {
		reached = st.on(c.op, c.key, cut)
		n.serve(t)
	} else {
		n.serve(t)
		n.waitServing(t)
		reached = st.on(c.op, c.key, cut)
		answered = c.ask(t, n)
	}
	<-reached
	n.stop()
	select {
	case err := <-n.done:
		if err != nil {
			t.Errorf("the node stopped while %s ended with %v", c.busy, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("the node stopped while %s does not end", c.busy)
	}
	answered()
	return logged.aboveInfo()
}

func TestANodeStoppedWhileItWaitsForItsJournalReturnsNilAndWarnsOfNothing(t *testing.T) {
	for _, a := range []struct {
		as  string
		cut func(context.Context) error
	}{
		{"its context's error", context.Context.Err},
		{"gRPC's Canceled", func(context.Context) error { return status.Error(codes.Canceled, context.Canceled.Error()) }},
	} {
		for _, c := range busyAtTheStop {
			t.Run(c.busy+", answered "+a.as, func(t *testing.T) {
				if got := c.stop(t, a.cut); len(got) > 0 {
					t.Errorf("the node stopped while %s, answered %s, logged above INFO:\n%s", c.busy, a.as, strings.Join(got, "\n"))
				}
			})
		}
	}
}

var errStore = errors.New("the store failed")

func TestANodeStoppedWhileItWaitsForItsJournalWarnsOfAFailure(t *testing.T) {
	for _, c := range busyAtTheStop {
		t.Run(c.busy, func(t *testing.T) {
			got := c.stop(t, func(context.Context) error { return errStore })
			if len(got) != 1 || !strings.HasPrefix(got[0], `level=WARN msg="`+c.warns+`" `) || !strings.HasSuffix(got[0], ` err="`+errStore.Error()+`"`) {
				t.Errorf("the node stopped while %s, whose journal failed, logged above INFO:\n%s\nwant one WARN %q of %q", c.busy, strings.Join(got, "\n"), c.warns, errStore)
			}
		})
	}
}

type failingOnce struct {
	journal.Journal
	op, key string
	failed  atomic.Bool
}

func (f *failingOnce) fail(op, key string) error {
	if op == f.op && key == f.key && f.failed.CompareAndSwap(false, true) {
		return errStore
	}
	return nil
}

func (f *failingOnce) Get(ctx context.Context, key string) ([]byte, string, error) {
	if err := f.fail("get", key); err != nil {
		return nil, "", err
	}
	return f.Journal.Get(ctx, key)
}

func (f *failingOnce) Create(ctx context.Context, key string, data []byte) (string, error) {
	if err := f.fail("create", key); err != nil {
		return "", err
	}
	return f.Journal.Create(ctx, key, data)
}

func (f *failingOnce) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	if err := f.fail("replace", key); err != nil {
		return "", err
	}
	return f.Journal.Replace(ctx, key, data, tag)
}

func (f *failingOnce) Append(ctx context.Context, log string, index uint64, data []byte) error {
	if err := f.fail("append", log); err != nil {
		return err
	}
	return f.Journal.Append(ctx, log, index, data)
}

func (f *failingOnce) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	if err := f.fail("read", log); err != nil {
		return nil, err
	}
	return f.Journal.Read(ctx, log, index)
}

func TestALivingNodeWarnsOfACallItsJournalFails(t *testing.T) {
	for _, c := range []struct{ call, op, key, warns string }{
		{"a read of the log", "read", "t/", "the journal cannot be read"},
		{"a read of the lock", "get", "t/lock", "the lock cannot be read"},
		{"a write of the lock", "create", "t/lock", "the lock cannot be written"},
		{"the write of the lock that confirms its term", "replace", "t/lock", "the lock cannot be written"},
		{"a write of a segment", "append", "t/", "a segment cannot be written"},
	} {
		t.Run(c.call, func(t *testing.T) {
			logged := &logLines{}
			n := startNode(t, &failingOnce{Journal: testBucket(t), op: c.op, key: c.key}, "t/", func(cfg *Config) {
				cfg.Log = slog.New(slog.NewTextHandler(logged, nil))
				cfg.Ledger.Log = cfg.Log
			})
			n.waitServing(t)
			got := logged.aboveInfo()
			if len(got) != 1 || !strings.HasPrefix(got[0], `level=WARN msg="`+c.warns+`" `) || !strings.HasSuffix(got[0], ` err="`+errStore.Error()+`"`) {
				t.Errorf("the node whose journal failed %s logged above INFO:\n%s\nwant one WARN %q of %q", c.call, strings.Join(got, "\n"), c.warns, errStore)
			}
		})
	}
}

type deaf struct{ journal.Journal }

func (d deaf) Get(ctx context.Context, key string) ([]byte, string, error) {
	return d.Journal.Get(context.WithoutCancel(ctx), key)
}

func (d deaf) Create(ctx context.Context, key string, data []byte) (string, error) {
	return d.Journal.Create(context.WithoutCancel(ctx), key, data)
}

func (d deaf) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	return d.Journal.Replace(context.WithoutCancel(ctx), key, data, tag)
}

func (d deaf) List(ctx context.Context, dir string) ([]string, error) {
	return d.Journal.List(context.WithoutCancel(ctx), dir)
}

func (d deaf) Append(ctx context.Context, log string, index uint64, data []byte) error {
	return d.Journal.Append(context.WithoutCancel(ctx), log, index, data)
}

func (d deaf) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	return d.Journal.Read(context.WithoutCancel(ctx), log, index)
}

func freezeAtFirst(n *testNode, op, key string) <-chan struct{} {
	reached := make(chan struct{})
	var once sync.Once
	n.gate.mu.Lock()
	defer n.gate.mu.Unlock()
	n.gate.onCall = func(o, k string) {
		if o == op && strings.HasPrefix(k, key) {
			once.Do(func() {
				n.gate.freeze()
				close(reached)
			})
		}
	}
	return reached
}

func TestAFenceThatAStopMeetsEndsTheNodeWithTheFence(t *testing.T) {
	for _, c := range []struct {
		in, op, key string
		serving     bool
		fence       func(t *testing.T, j journal.Journal, n *testNode)
	}{
		{"an append", "append", "t/log/", true, func(t *testing.T, j journal.Journal, n *testNode) {
			if err := j.Append(t.Context(), "t/", n.Ledger.Loaded()+1, (&sim.Packer{}).Pack(&kitvapb.Segment{Term: n.Ledger.Term() + 1, Writer: "another"}, true)); err != nil {
				t.Fatal(err)
			}
		}},
		{"its term's first segment", "append", "t/log/", false, func(t *testing.T, j journal.Journal, _ *testNode) {
			if err := j.Append(t.Context(), "t/", 1, (&sim.Packer{}).Pack(&kitvapb.Segment{Term: 2, Writer: "another"}, true)); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.in, func(t *testing.T) {
			mem := testBucket(t)
			n := newNode(t, deaf{mem}, "t/", nil)
			var reached <-chan struct{}
			var put <-chan error
			if c.serving {
				n.serve(t)
				n.waitServing(t)
				reached = freezeAtFirst(n, c.op, c.key)
				put = putAsync(n.client, "/k", "v")
			} else {
				reached = freezeAtFirst(n, c.op, c.key)
				n.serve(t)
			}
			<-reached
			c.fence(t, mem, n)
			n.stop()
			n.gate.thaw()
			select {
			case err := <-n.done:
				if !errors.Is(err, ledger.ErrFenced) {
					t.Errorf("the node whose stop met a fence in %s ended with %v", c.in, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("the node whose stop met a fence in %s does not end", c.in)
			}
			if c.serving {
				if err := <-put; err == nil {
					t.Error("the put whose append met another writer's segment was acknowledged")
				}
			}
		})
	}
}

func plantRefused(t *testing.T, j journal.Journal) {
	e, err := proto.Marshal(&kitvapb.Entry{Begins: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Append(t.Context(), "t/", 1, append(binary.BigEndian.AppendUint32(nil, crc32.Checksum(e, crc32.MakeTable(crc32.Castagnoli))), e...)); err != nil {
		t.Fatal(err)
	}
}

func TestAFailureThatAStopMeetsEndsTheNodeWithTheFailure(t *testing.T) {
	for _, c := range []struct {
		in, op, key string
		plant       func(t *testing.T, j journal.Journal)
		want        []string
	}{
		{"a lock that does not parse", "get", "t/lock", func(t *testing.T, j journal.Journal) {
			if _, err := j.Create(t.Context(), "t/lock", []byte("not a lock")); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"an entry that is refused", "read", "t/log/", plantRefused, []string{"an entry of the log is refused", "the log cannot be followed", "the log cannot be read on; this writer restores before its term starts", "an entry of the log is refused"}},
	} {
		t.Run(c.in, func(t *testing.T) {
			mem := testBucket(t)
			c.plant(t, mem)
			logged := &logLines{}
			n := newNode(t, deaf{mem}, "t/", func(cfg *Config) {
				cfg.Log = slog.New(slog.NewTextHandler(logged, nil))
				cfg.Ledger.Log = cfg.Log
			})
			reached := freezeAtFirst(n, c.op, c.key)
			n.serve(t)
			<-reached
			n.stop()
			n.gate.thaw()
			select {
			case err := <-n.done:
				if err == nil {
					t.Errorf("the node whose stop met %s returned nil", c.in)
				} else {
					t.Logf("the node whose stop met %s returned %v", c.in, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("the node whose stop met %s does not end", c.in)
			}
			var warned []string
			for _, line := range logged.aboveInfo() {
				msg, _, _ := strings.Cut(strings.TrimPrefix(line, `level=WARN msg="`), `"`)
				warned = append(warned, msg)
			}
			if !slices.Equal(warned, c.want) {
				t.Errorf("the node whose stop met %s logged above INFO %q, want the warnings %q", c.in, logged.aboveInfo(), c.want)
			}
		})
	}
}

func TestANodeThatEndsOtherwiseThanByAStopReturnsAnError(t *testing.T) {
	for _, c := range []struct {
		how   string
		start func(t *testing.T, mem journal.Journal) *testNode
	}{
		{"on a lock it cannot read", func(t *testing.T, mem journal.Journal) *testNode {
			if _, err := mem.Create(t.Context(), "t/lock", []byte("not a lock")); err != nil {
				t.Fatal(err)
			}
			return startNode(t, mem, "t/", nil)
		}},
		{"killed while it waits for the lock", func(t *testing.T, mem journal.Journal) *testNode {
			startNode(t, mem, "t/", nil).waitServing(t)
			n := newNode(t, mem, "t/", nil)
			reached := freezeAtFirst(n, "get", "t/lock")
			n.serve(t)
			<-reached
			n.Kill()
			n.gate.thaw()
			return n
		}},
	} {
		t.Run(c.how, func(t *testing.T) {
			n := c.start(t, testBucket(t))
			select {
			case err := <-n.done:
				if err == nil {
					t.Errorf("the node that ended %s returned nil", c.how)
				} else {
					t.Logf("the node that ended %s returned %v", c.how, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("the node that ended %s does not end", c.how)
			}
		})
	}
}

func TestANodeThatEndsBeforeItServesLeavesNoLockHeld(t *testing.T) {
	for _, c := range []struct {
		how     string
		plant   func(t *testing.T, j journal.Journal)
		op, key string
		fails   bool
	}{
		{"its Begin fails", plantRefused, "", "", true},
		{"it is stopped as it takes the lock", nil, "create", "t/lock", false},
		{"it is stopped as its term starts", nil, "append", "t/log/", false},
		{"it is stopped as it confirms its term", nil, "replace", "t/lock", false},
	} {
		t.Run(c.how, func(t *testing.T) {
			mem := testBucket(t)
			if c.plant != nil {
				c.plant(t, mem)
			}
			n := newNode(t, deaf{mem}, "t/", nil)
			if c.op == "" {
				n.serve(t)
			} else {
				reached := freezeAtFirst(n, c.op, c.key)
				n.serve(t)
				<-reached
				n.stop()
				n.gate.thaw()
			}
			select {
			case err := <-n.done:
				if (err != nil) != c.fails {
					t.Errorf("the node ended with %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the node does not end")
			}
			data, _, err := mem.Get(t.Context(), "t/lock")
			if err != nil {
				t.Fatal(err)
			}
			lock := &kitvapb.Lock{}
			if err := protojson.Unmarshal(data, lock); err != nil || !lock.Released || lock.Holder != n.Ledger.Sign().Holder {
				t.Errorf("the node left the lock %v, %v", lock, err)
			}
		})
	}
}

func TestACheckpointBoundsTheLog(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", func(c *Config) { c.CheckpointSegments = 10 })
	a.waitServing(t)
	var rev int64
	var err error
	for i := 1; i <= 100; i++ {
		if rev, err = bump(t.Context(), a.client, rev, i); err != nil {
			t.Fatal(err)
		}
		if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	segments := func() int {
		left := 0
		for n := uint64(1); n <= a.Ledger.Loaded(); n++ {
			if _, err := mem.Read(t.Context(), "t/", n); err == nil {
				left++
			}
		}
		return left
	}
	eventually(t, "the automatic checkpoints' collections to bound the log", func() bool { return segments() <= 40 })
	for a.Checkpoint(short(t)) != nil {
		time.Sleep(10 * time.Millisecond)
	}
	a.stopInOrder(t)
	checkpoints, _ := mem.List(t.Context(), "t/checkpoint/")
	if left := segments(); len(checkpoints) != 2 || left > 40 {
		t.Fatalf("%d checkpoints and %d segments are left", len(checkpoints), left)
	}

	b := startNode(t, mem, "t/", nil)
	b.waitServing(t)
	got, err := b.client.Get(short(t), "/k/", clientv3.WithPrefix())
	if err != nil || len(got.Kvs) != 100 || got.Header.Revision != rev+1 {
		t.Fatalf("after a start from a checkpoint: %d keys at %d, want 100 at %d: %v", len(got.Kvs), got.Header.Revision, rev+1, err)
	}
	if n, at := counter(t, b.client); n != 100 || at != rev {
		t.Fatalf("the counter is %d at %d", n, at)
	}
}

func TestACheckpointWaitsForOneSegmentMoreForEach4KiBTheLastOneStored(t *testing.T) {
	a := startNode(t, testBucket(t), "t/", func(c *Config) { c.CheckpointSegments = 10 })
	a.waitServing(t)
	src := rand.NewChaCha8([32]byte{})
	for i := range 4 {
		value := make([]byte, 64<<10)
		_, _ = src.Read(value)
		if _, err := a.client.Put(short(t), fmt.Sprint("/k/", i), string(value)); err != nil {
			t.Fatal(err)
		}
	}
	checkpointNow(t, a)
	_, _, stored, _ := a.Ledger.SinceCheckpoint()
	due := 10 + stored/storedPerSegment
	written := a.Checkpoints.Load()
	for i := 0; a.Checkpoints.Load() == written; i++ {
		if n, _, _, _ := a.Ledger.SinceCheckpoint(); n == due-1 {
			time.Sleep(time.Second)
			break
		}
		if _, err := a.client.Put(short(t), "/small", strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	if a.Checkpoints.Load() != written {
		t.Fatalf("a checkpoint was written before %d segments followed one that stored %d bytes", due, stored)
	}
	if _, err := a.client.Put(short(t), "/small", "last"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a checkpoint after its segments", func() bool { return a.Checkpoints.Load() > written })
}

func TestACheckpointIsDueAfterSegmentsForWhatTheLastStoredOrBytesForWhatItHeld(t *testing.T) {
	for _, c := range []struct {
		every, segments, size, stored, raw int
		due                                bool
	}{
		{4096, 4095, 0, 0, 0, false},
		{4096, 4096, 0, 0, 0, true},
		{4096, 4096, 0, 4 << 10, 0, false},
		{4096, 4097, 0, 4 << 10, 0, true},
		{4096, 19_999, 0, 1 << 40, 0, false},
		{4096, 20_000, 0, 1 << 40, 0, true},
		{30_000, 29_999, 0, 1 << 40, 0, false},
		{30_000, 30_000, 0, 1 << 40, 0, true},
		{4096, 0, 64<<20 - 1, 0, 0, false},
		{4096, 0, 64 << 20, 0, 0, true},
		{4096, 0, 100 << 20, 0, 100<<20 + 1, false},
		{4096, 0, 100<<20 + 1, 0, 100<<20 + 1, true},
	} {
		s := &Server{Config: Config{CheckpointSegments: c.every}}
		if got := s.due(c.segments, c.size, c.stored, c.raw); got != c.due {
			t.Errorf("every %d, %d segments and %d bytes after one that stored %d and held %d: due %v, want %v", c.every, c.segments, c.size, c.stored, c.raw, got, c.due)
		}
	}
}

func TestCheckpointsWrittenWhileAWriteOfTheLockIsHeldWaitForNoCollection(t *testing.T) {
	mem := testBucket(t)
	var holding atomic.Bool
	writes := make(chan struct{})
	release := sync.OnceFunc(func() {
		holding.Store(false)
		close(writes)
	})
	a := newNode(t, mem, "t/", func(c *Config) { c.CheckpointSegments = 1 })
	a.gate.onCall = func(op, key string) {
		if op == "replace" && key == "t/lock" && holding.Load() {
			<-writes
		}
	}
	a.serve(t)
	defer release()
	a.waitServing(t)
	put := func(i int) {
		t.Helper()
		if _, err := a.client.Put(short(t), "k", strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 5 {
		put(i)
	}

	holding.Store(true)
	before, written := runtime.NumGoroutine(), a.Checkpoints.Load()
	for i := 0; a.Checkpoints.Load() < written+20; i++ {
		put(i)
	}
	during := runtime.NumGoroutine()
	eventually(t, "the last checkpoint to be written", func() bool { return a.checkpointing.CompareAndSwap(false, true) })
	if err := a.Checkpoint(short(t)); err == nil || !strings.Contains(err.Error(), "a checkpoint is being written") {
		t.Fatalf("a checkpoint asked for while another is written answered %v", err)
	}
	written = a.Checkpoints.Load()
	a.checkpointing.Store(false)
	forced := async(func() error { return a.Checkpoint(short(t)) })
	eventually(t, "the forced checkpoint to be written", func() bool { return a.Checkpoints.Load() > written })
	at := a.Ledger.Loaded()
	release()
	err := <-forced

	checkpoints, _ := mem.List(t.Context(), "t/checkpoint/")
	slices.Sort(checkpoints)
	data, _, _ := mem.Get(t.Context(), "t/lock")
	lock := &kitvapb.Lock{}
	_ = protojson.Unmarshal(data, lock)
	t.Logf("%d goroutines before and %d after the checkpoints written behind a held write of the lock, %d in all; the forced checkpoint %d answered %v; checkpoints %v, the lock's floor %d", before, during, written, at, err, checkpoints, lock.Floor)
	if during > before+5 {
		t.Errorf("%d goroutines more after 20 checkpoints written behind a held write of the lock", during-before)
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(checkpoints) != 2 || checkpoints[1] != fmt.Sprintf("t/checkpoint/%020d", at) || fmt.Sprintf("t/checkpoint/%020d", lock.Floor) < checkpoints[0] {
		t.Errorf("the forced checkpoint %d answered before a collection that listed it: checkpoints %v, the lock's floor %d", at, checkpoints, lock.Floor)
	}
}

type failingTrims struct {
	journal.Journal
	failing atomic.Bool
}

func (f *failingTrims) Trim(ctx context.Context, log string, indexes ...uint64) error {
	if f.failing.Load() {
		return errors.New("the trim is cut")
	}
	return f.Journal.Trim(ctx, log, indexes...)
}

func TestAForcedCheckpointAnswersItsCollectionsError(t *testing.T) {
	f := &failingTrims{Journal: testBucket(t)}
	a := startNode(t, f, "t/", nil)
	a.waitServing(t)
	put := func(i int) {
		t.Helper()
		if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		put(i)
	}
	if err := a.Checkpoint(short(t)); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		put(10 + i)
	}
	f.failing.Store(true)
	err := a.Checkpoint(short(t))
	t.Logf("the forced checkpoint whose collection could not trim answered %v", err)
	if err == nil {
		t.Errorf("the forced checkpoint answered nil though its collection could not trim")
	}
}

type failingCheckpoints struct {
	journal.Journal
	failing atomic.Bool
}

func (f *failingCheckpoints) Create(ctx context.Context, key string, data []byte) (string, error) {
	if f.failing.Load() && strings.Contains(key, "checkpoint/") {
		return "", errors.New("the checkpoint's create is cut")
	}
	return f.Journal.Create(ctx, key, data)
}

func TestAForcedCheckpointThatIsNotWrittenFails(t *testing.T) {
	f := &failingCheckpoints{Journal: testBucket(t)}
	logged := &logLines{}
	a := startNode(t, f, "t/", func(cfg *Config) {
		cfg.Log = slog.New(slog.NewTextHandler(logged, nil))
		cfg.Ledger.Log = cfg.Log
	})
	a.waitServing(t)
	for i := range 3 {
		if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	f.failing.Store(true)
	err := a.Checkpoint(short(t))
	t.Logf("the forced checkpoint whose create failed answered %v", err)
	if err == nil {
		t.Errorf("the forced checkpoint answered nil though it was not written")
	}
	k := fmt.Sprintf("t/checkpoint/%020d", 4)
	var want []string
	for send := 1; send <= 4; send++ {
		want = append(want, fmt.Sprintf(`level=WARN msg="an object of a checkpoint cannot be written" key=%s send=%d err="the checkpoint's create is cut"`, k, send))
	}
	want = append(want, fmt.Sprintf(`level=WARN msg="checkpoint failed" err="ledger: %s: the checkpoint's create is cut"`, k))
	if got := logged.aboveInfo(); !slices.Equal(got, want) {
		t.Errorf("the forced checkpoint whose create failed logged %q above INFO, want %q", got, want)
	}
}

type refusing struct {
	journal.Journal
	mu          sync.Mutex
	reads, left int
}

func (r *refusing) refuse() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads++
	if r.left > 0 && r.reads%2 == 1 {
		r.left--
		return errors.New("throttled")
	}
	return nil
}

func (r *refusing) Get(ctx context.Context, key string) ([]byte, string, error) {
	if err := r.refuse(); err != nil {
		return nil, "", err
	}
	return r.Journal.Get(ctx, key)
}

func (r *refusing) List(ctx context.Context, dir string) ([]string, error) {
	if err := r.refuse(); err != nil {
		return nil, err
	}
	return r.Journal.List(ctx, dir)
}

func (r *refusing) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	if err := r.refuse(); err != nil {
		return nil, err
	}
	return r.Journal.Read(ctx, log, index)
}

func TestAStartThroughRefusedReads(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", func(c *Config) { c.CheckpointSegments = 10 })
	a.waitServing(t)
	for i := 1; i <= 50; i++ {
		if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	for a.Checkpoint(short(t)) != nil {
		time.Sleep(10 * time.Millisecond)
	}
	for i := 51; i <= 60; i++ {
		if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	a.stopInOrder(t)

	b := startNode(t, &refusing{Journal: mem, left: 40}, "t/", nil)
	b.waitServing(t)
	got, err := b.client.Get(short(t), "/k/", clientv3.WithPrefix())
	if err != nil || len(got.Kvs) != 60 {
		t.Fatalf("after a start through refused reads: %d keys: %v", len(got.Kvs), err)
	}
}

func TestABranchSharesNothingItWrites(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	var rev int64
	write := func(from, to int) {
		t.Helper()
		for i := from; i <= to; i++ {
			var err error
			if rev, err = bump(t.Context(), a.client, rev, i); err != nil {
				t.Fatal(err)
			}
		}
	}
	checkpoint := func(n *testNode) {
		t.Helper()
		if err := n.Checkpoint(short(t)); err != nil {
			t.Fatal(err)
		}
	}
	write(1, 16)
	checkpoint(a)
	write(17, 20)
	root, err := ledger.Fork(t.Context(), mem, "t/", "x/")
	if err != nil {
		t.Fatal(err)
	}
	if root.Checkpoint == 0 || root.Through <= root.Checkpoint {
		t.Fatalf("the branch's root: %v", root)
	}
	if copied, _ := mem.List(t.Context(), "x/"); len(copied) != 1 {
		t.Fatalf("the branch's prefix holds %v", copied)
	}

	x := startNode(t, mem, "x/", nil)
	x.waitServing(t)
	if n, at := counter(t, x.client); n != 20 || at != rev {
		t.Fatalf("the branch has the counter at %d (%d)", n, at)
	}
	if _, err := bump(t.Context(), x.client, rev, 1000); err != nil {
		t.Fatal(err)
	}
	write(21, 40)
	checkpoint(a)
	write(41, 60)
	checkpoint(a)
	if n, _ := counter(t, x.client); n != 1000 {
		t.Fatalf("the source's writes reached the branch: %d", n)
	}
	if n, _ := counter(t, a.client); n != 60 {
		t.Fatalf("the branch's write reached the source: %d", n)
	}
	for n := root.Checkpoint + 1; n <= root.Through; n++ {
		if _, err := mem.Read(t.Context(), "t/", n); err != nil {
			t.Fatalf("the source collected segment %d, which the branch starts from: %v", n, err)
		}
	}

	x.stopInOrder(t)
	y := startNode(t, mem, "x/", nil)
	y.waitServing(t)
	if n, _ := counter(t, y.client); n != 1000 {
		t.Fatalf("the branch after a restart: %d", n)
	}

	checkpoint(y)
	if pins, _ := mem.List(t.Context(), "t/pins/"); len(pins) != 1 {
		t.Fatalf("the branch has one checkpoint of its own and the source holds the pins %v", pins)
	}
	_, at := counter(t, y.client)
	if _, err := bump(t.Context(), y.client, at, 1001); err != nil {
		t.Fatal(err)
	}
	checkpoint(y)
	if pins, _ := mem.List(t.Context(), "t/pins/"); len(pins) != 0 {
		t.Fatalf("the branch has two checkpoints of its own and the source holds %v", pins)
	}
	write(61, 64)
	checkpoint(a)
	if _, err := mem.Read(t.Context(), "t/", root.Through); err == nil {
		t.Fatalf("the source kept segment %d once the branch no longer needed it", root.Through)
	}
	y.stopInOrder(t)
	z := startNode(t, mem, "x/", nil)
	z.waitServing(t)
	if n, _ := counter(t, z.client); n != 1001 {
		t.Fatalf("the branch after a restart from its own checkpoint: %d", n)
	}
}

func TestANodeWhoseFirstLoadMeetsAGapServes(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	put := func(from, to int) {
		for i := from; i <= to; i++ {
			if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
				t.Fatal(err)
			}
		}
	}
	checkpoint := func() {
		for a.Checkpoint(short(t)) != nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
	put(1, 5)
	checkpoint()
	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	held := &gate{Journal: mem, onCall: func(op, key string) {
		if op == "read" && strings.HasPrefix(key, "t/log/") {
			once.Do(func() {
				close(reached)
				<-release
			})
		}
	}}
	s := startNode(t, held, "t/", nil)
	<-reached
	put(6, 10)
	checkpoint()
	put(11, 15)
	checkpoint()
	t.Logf("S restored the first checkpoint; the writer is at segment %d", a.Ledger.Loaded())
	close(release)
	select {
	case err := <-s.done:
		t.Fatalf("S ended after its first Load met the gap: %v", err)
	case <-time.After(time.Second):
	}
	a.stopInOrder(t)
	s.waitServing(t)
	got, err := s.client.Get(short(t), "/k/", clientv3.WithPrefix())
	if err != nil || len(got.Kvs) != 15 {
		t.Fatalf("S serves %d keys: %v", len(got.Kvs), err)
	}
}

func TestANodeWhoseFirstLoadLosesItsCheckpointServes(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	put := func(from, to int) {
		for i := from; i <= to; i++ {
			if _, err := a.client.Put(short(t), fmt.Sprintf("/k/%03d", i), "v"); err != nil {
				t.Fatal(err)
			}
		}
	}
	checkpoint := func() {
		for a.Checkpoint(short(t)) != nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
	put(1, 5)
	checkpoint()
	first, err := mem.List(t.Context(), "t/checkpoint/")
	if err != nil || len(first) != 1 {
		t.Fatalf("checkpoints %v: %v", first, err)
	}
	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	held := &gate{Journal: mem, onCall: func(op, key string) {
		if op == "get" && strings.HasPrefix(key, "t/checkpoint/") {
			once.Do(func() {
				close(reached)
				<-release
			})
		}
	}}
	s := startNode(t, held, "t/", nil)
	<-reached
	put(6, 10)
	checkpoint()
	put(11, 15)
	checkpoint()
	if _, _, err := mem.Get(t.Context(), first[0]); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("the writer kept %s, which S's first Load reads: %v", first[0], err)
	}
	close(release)
	select {
	case err := <-s.done:
		t.Fatalf("S ended after its first Load lost its checkpoint: %v", err)
	case <-time.After(time.Second):
	}
	a.stopInOrder(t)
	s.waitServing(t)
	got, err := s.client.Get(short(t), "/k/", clientv3.WithPrefix())
	if err != nil || len(got.Kvs) != 15 {
		t.Fatalf("S serves %d keys: %v", len(got.Kvs), err)
	}
}
