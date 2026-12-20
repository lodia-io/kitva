package server

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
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

func (n *testNode) allOfItsRoom() bool {
	if !n.inFlight.TryAcquire(largestRequest) {
		return false
	}
	n.inFlight.Release(largestRequest)
	return true
}

func TestLargeWritesPastTheRoomStayWithTheirClients(t *testing.T) {
	const clients, size = 12, 1400 << 10
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	lis := &countingListener{Listener: tcp}
	n := newNode(t, testBucket(t), "t/", func(cfg *Config) { cfg.Memory = 8 * largestRequest })
	n.serveOn(t, lis)
	n.waitServing(t)
	var cs []*clientv3.Client
	value := strings.Repeat("v", size)
	for i := range clients {
		c, err := clientv3.New(clientv3.Config{Endpoints: []string{tcp.Addr().String()}, DialTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		for range 4 {
			if _, err := c.Put(short(t), fmt.Sprint(i), value); err != nil {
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
		go func() {
			_, err := c.Put(short(t), fmt.Sprint(i), value)
			errs <- err
		}()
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
	if most := int64(size + clients*(64<<10) + 64<<10); read-before > most {
		t.Errorf("the node read %d KiB of %d writes while the room held one, want %d at most", (read-before)>>10, clients, most>>10)
	}
	eventually(t, "the writes gave their room back", n.allOfItsRoom)
}

func TestAWriteThatDoesNotArriveHoldsTheOthersForASecondAtMost(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", func(cfg *Config) { cfg.Memory = 8 * largestRequest })
	n.waitServing(t)
	ctx, cancel := context.WithCancel(short(t))
	defer cancel()
	open := func() grpc.ClientStream {
		s, err := n.client.ActiveConnection().NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, pb.KV_Put_FullMethodName)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	slow := open()
	eventually(t, "the write that does not arrive took the room", func() bool { return !n.allOfItsRoom() })
	if _, err := n.client.Get(short(t), "a"); err != nil {
		t.Errorf("a read while a write holds all of the room: %v", err)
	}
	if _, err := n.client.Put(short(t), "a", "1"); err != nil {
		t.Errorf("a write behind one that does not arrive: %v", err)
	}

	if err := slow.SendMsg(&pb.PutRequest{Key: []byte("b"), Value: []byte("2")}); err != nil {
		t.Fatal(err)
	}
	if err := slow.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if err := slow.RecvMsg(&pb.PutResponse{}); err != nil {
		t.Errorf("a write that arrived late: %v", err)
	}
	eventually(t, "a write that arrived late gave its room back", n.allOfItsRoom)

	open()
	eventually(t, "a second write that does not arrive took the room", func() bool { return !n.allOfItsRoom() })
	cancel()
	eventually(t, "a write that was given up gave its room back", n.allOfItsRoom)
}
