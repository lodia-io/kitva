package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	grpcprom "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/net/http2"
	"google.golang.org/grpc"

	"go.kitva.io/kitva/internal/journals/mem"
)

type countingListener struct {
	net.Listener
	read atomic.Int64
}

type countingConn struct {
	net.Conn
	read *atomic.Int64
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	return countingConn{c, &l.read}, err
}

func (c countingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.read.Add(int64(n))
	return n, err
}

const turns = 2

func twoTurns(cfg *Config) { cfg.Memory = 8 * largestRequest }

func (n *testNode) allOfItsRoom() bool {
	if !n.inFlight.TryAcquire(turns * largestRequest) {
		return false
	}
	n.inFlight.Release(turns * largestRequest)
	return true
}

func puts(t *testing.T, metrics prometheus.Collector, name string) (n float64) {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(metrics)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			if f.GetName() == name && slices.ContainsFunc(m.GetLabel(), func(l *dto.LabelPair) bool { return l.GetValue() == "Put" }) {
				n += m.GetCounter().GetValue()
			}
		}
	}
	return n
}

func TestLargeWritesPastTheRoomStayWithTheirClients(t *testing.T) {
	const clients, size = 12, 1400 << 10
	for _, call := range []struct {
		name string
		send func(ctx context.Context, c *clientv3.Client, key, value string) error
	}{
		{"Put", func(ctx context.Context, c *clientv3.Client, key, value string) error {
			_, err := c.Put(ctx, key, value)
			return err
		}},
		{"Txn", func(ctx context.Context, c *clientv3.Client, key, value string) error {
			_, err := c.Txn(ctx).Then(clientv3.OpPut(key, value)).Commit()
			return err
		}},
	} {
		t.Run(call.name, func(t *testing.T) {
			tcp, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			lis := &countingListener{Listener: tcp}
			n := newNode(t, testBucket(t), "t/", twoTurns)
			n.serveOn(t, lis)
			n.waitServing(t)
			var cs []*clientv3.Client
			value := strings.Repeat("v", size)
			for i := range clients {
				c, err := clientv3.New(clientv3.Config{Endpoints: []string{tcp.Addr().String()}, DialTimeout: 2 * time.Second})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { c.Close() })
				for range 4 {
					if err := call.send(short(t), c, fmt.Sprint(i), value); err != nil {
						t.Fatal(err)
					}
				}
				cs = append(cs, c)
			}

			held := holdAppends(t, n)
			held.armed.Store(true)
			before := lis.read.Load()
			errs := make(chan error, clients)
			for i, c := range cs {
				go func() { errs <- call.send(short(t), c, fmt.Sprint(i), value) }()
			}
			<-held.reached
			read := lis.read.Load()
			for since := time.Now(); time.Since(since) < 300*time.Millisecond; time.Sleep(10 * time.Millisecond) {
				if now := lis.read.Load(); now != read {
					read, since = now, time.Now()
				}
			}
			held.armed.Store(false)
			held.release <- struct{}{}
			for range clients {
				if err := <-errs; err != nil {
					t.Error(err)
				}
			}
			const fit = (turns-1)*largestRequest/size + 1
			if most := int64(fit*size + clients*(64<<10) + 64<<10); read-before > most {
				t.Errorf("the node read %d KiB of %d writes while its room held %d, want %d at most", (read-before)>>10, clients, fit, most>>10)
			}
			eventually(t, "the writes gave their room back", n.allOfItsRoom)
		})
	}
}

func TestSmallWritesPastTheTurnsOfTheRoomAreInFlightTogether(t *testing.T) {
	const writes = 16 * turns
	metrics := grpcprom.NewServerMetrics()
	n := startNode(t, testBucket(t), "t/", func(cfg *Config) {
		twoTurns(cfg)
		cfg.GRPCMetrics = metrics
	})
	n.waitServing(t)
	held := holdAppends(t, n)
	held.armed.Store(true)
	errs := make(chan error, writes)
	for i := range writes {
		go func() {
			_, err := n.client.Put(short(t), fmt.Sprint(i), "v")
			errs <- err
		}()
	}
	<-held.reached
	eventually(t, "every write was read while the first one's append was held", func() bool {
		return puts(t, metrics, "grpc_server_started_total") == writes
	})
	held.armed.Store(false)
	held.release <- struct{}{}
	for range writes {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
}

func TestWritesThatDoNotArriveHoldTheirRoomUntilTheyEnd(t *testing.T) {
	metrics := grpcprom.NewServerMetrics()
	n := startNode(t, testBucket(t), "t/", func(cfg *Config) {
		twoTurns(cfg)
		cfg.GRPCMetrics = metrics
	})
	n.waitServing(t)
	ctx, cancel := context.WithCancel(short(t))
	defer cancel()
	for range turns {
		if _, err := n.client.ActiveConnection().NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, pb.KV_Put_FullMethodName); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the writes that do not arrive took the room", func() bool {
		if n.inFlight.TryAcquire(1) {
			n.inFlight.Release(1)
			return false
		}
		return true
	})
	if _, err := n.client.Get(short(t), "a"); err != nil {
		t.Errorf("a read while writes hold all of the room: %v", err)
	}
	late, end := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer end()
	if _, err := n.client.Put(late, "a", "1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a write there was no room for until its deadline was answered %v", err)
	}
	eventually(t, "the write that was given up was counted", func() bool {
		return puts(t, metrics, "grpc_server_handled_total") == 1
	})
	cancel()
	if _, err := n.client.Put(short(t), "a", "2"); err != nil {
		t.Errorf("a write once those that did not arrive had ended: %v", err)
	}
	eventually(t, "the writes gave their room back", n.allOfItsRoom)
}

func TestAStuckWriterRefusesAWriteThatItHasNoRoomFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := startQuietNode(t, mem.New())
		n.waitServing(t)
		land := n.hold("append")
		defer land()
		first := make(chan error, 1)
		go func() { first <- n.put(t.Context(), "/first", "v") }()
		time.Sleep(2*time.Second + testTTL)
		if !n.inFlight.TryAcquire(n.least()) {
			t.Fatal("the room is not empty")
		}
		for _, m := range n.kvService().Methods {
			if m.MethodName != "Put" && m.MethodName != "Txn" {
				continue
			}
			answer := make(chan error, 1)
			go func() {
				_, err := m.Handler(n.kv, t.Context(), func(any) error { return nil }, nil)
				answer <- err
			}()
			synctest.Wait()
			select {
			case err := <-answer:
				if !noLeader(err) {
					t.Errorf("%s was answered %v", m.MethodName, err)
				}
			default:
				t.Errorf("%s waits for room", m.MethodName)
			}
		}
		n.inFlight.Release(n.least())
		land()
		if err := <-first; err != nil {
			t.Error(err)
		}
	})
}

func TestTheServerAnnouncesWindowsThatHoldARequestThatWaitsTo64KiB(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c, err := net.Dial("tcp", n.client.Endpoints()[0])
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(c, http2.ClientPreface); err != nil {
		t.Fatal(err)
	}
	f := http2.NewFramer(c, c)
	if err := f.WriteSettings(); err != nil {
		t.Fatal(err)
	}
	stream, connection := uint32(65535), uint32(65535)
	for connection == 65535 {
		frame, err := f.ReadFrame()
		if err != nil {
			t.Fatalf("the server sent no window for the connection: %v", err)
		}
		switch frame := frame.(type) {
		case *http2.SettingsFrame:
			if v, ok := frame.Value(http2.SettingInitialWindowSize); ok {
				stream = v
			}
		case *http2.WindowUpdateFrame:
			connection += frame.Increment
		}
	}
	if stream != 64<<10 || connection != 16<<20 {
		t.Errorf("the windows are %d B a stream and %d B the connection", stream, connection)
	}
}
