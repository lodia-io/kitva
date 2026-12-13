package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/journal"
)

type asker func(context.Context, string) (ledger.Sign, error)

func startAtTheDefaults(t *testing.T, j journal.Journal, address string, ask asker) (n *testNode, watch func() pb.Watch_WatchClient) {
	t.Helper()
	g := &gate{Journal: j}
	led, err := ledger.Open(t.Context(), ledger.Config{Journal: g, Prefix: "t/", TTL: 6 * time.Second, Renew: 2 * time.Second, Address: address, Ask: ask, Log: testLog()})
	if err != nil {
		t.Fatal(err)
	}
	n = &testNode{Node: NewNode(Config{Ledger: led, Log: testLog(), CheckpointSegments: 1 << 30, CheckpointBytes: 1 << 30}), gate: g, done: make(chan error, 1)}
	lis := bufconn.Listen(1 << 16)
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	n.stop = stop
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		n.done <- n.Serve(ctx, lis)
	}()
	t.Cleanup(func() {
		stop()
		_ = conn.Close()
		<-ended
	})
	return n, func() pb.Watch_WatchClient {
		t.Helper()
		w, err := pb.NewWatchClient(conn).Watch(context.Background())
		if err == nil {
			err = w.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte("/")}}})
		}
		if err == nil {
			_, err = w.Recv()
		}
		if err != nil {
			t.Error(err)
		}
		return w
	}
}

func lockOf(t *testing.T, j journal.Journal) (*kitvapb.Lock, string) {
	t.Helper()
	data, tag, err := j.Get(context.Background(), "t/lock")
	if err != nil {
		t.Fatal(err)
	}
	lock := &kitvapb.Lock{}
	if err := protojson.Unmarshal(data, lock); err != nil {
		t.Fatal(err)
	}
	return lock, tag
}

func TestAChallengeStandsWhileAStopInOrderDrainsAndItsReleaseDropsIt(t *testing.T) {
	for phase := time.Duration(0); phase < 2*time.Second; phase += 250 * time.Millisecond {
		synctest.Test(t, func(t *testing.T) {
			store := mem.New()
			a, watch := startAtTheDefaults(t, store, "a", nil)
			a.waitServing(t)
			watch()
			time.Sleep(11*time.Second + phase)
			a.stop()
			time.Sleep(100 * time.Millisecond)
			lock, tag := lockOf(t, store)
			lock.Challenger = "c"
			data, err := protojson.Marshal(lock)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.Replace(t.Context(), "t/lock", data, tag); err != nil {
				t.Fatal(err)
			}
			time.Sleep(1800 * time.Millisecond)
			if got, _ := lockOf(t, store); got.Challenger != "c" || len(a.done) != 0 {
				t.Errorf("1.9s into a stop that began %v after a read of the lock it is %v, and the node has ended: %v", phase, got, len(a.done) != 0)
			}
			if err := <-a.done; err != nil {
				t.Error(err)
			}
			if got, _ := lockOf(t, store); !got.Released || got.Challenger != "" {
				t.Errorf("after the stop the lock is %v", got)
			}
		})
	}
}

func TestAStopInOrderEndsItsClientsStreamsInTimeWhileTheJournalHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, watch := startAtTheDefaults(t, mem.New(), "a", nil)
		a.waitServing(t)
		w := watch()
		time.Sleep(10100 * time.Millisecond)
		a.gate.freeze()
		defer a.gate.thaw()
		time.Sleep(2500 * time.Millisecond)
		stopped := time.Now()
		a.stop()
		for {
			if _, err := w.Recv(); err != nil {
				break
			}
		}
		if took := time.Since(stopped); took > 2100*time.Millisecond {
			t.Errorf("the watch ended %v after the stop", took)
		}
	})
}

func TestAStopThatIsKilledWhileItDrainsCostsAStandbyNoMoreThanAKill(t *testing.T) {
	for _, grace := range []time.Duration{100 * time.Millisecond, 600 * time.Millisecond, 1100 * time.Millisecond, 1900 * time.Millisecond} {
		t.Run(fmt.Sprintf("killed %v after the stop began", grace), func(t *testing.T) {
			longest := time.Duration(0)
			for phase := time.Duration(0); phase < 2*time.Second; phase += 130 * time.Millisecond {
				synctest.Test(t, func(t *testing.T) {
					store := mem.New()
					a, watch := startAtTheDefaults(t, store, "a", nil)
					a.waitServing(t)
					watch()
					var killed atomic.Bool
					b, _ := startAtTheDefaults(t, store, "b", func(context.Context, string) (ledger.Sign, error) {
						if sign, code := alive(t, a.Node); !killed.Load() && code == http.StatusOK {
							return sign, nil
						}
						return ledger.Sign{}, errors.New("no writer answers there")
					})
					time.Sleep(21*time.Second + phase)
					stopped := time.Now()
					a.stop()
					time.Sleep(grace)
					killed.Store(true)
					a.gate.freeze()
					defer a.gate.thaw()
					b.waitServing(t)
					longest = max(longest, time.Since(stopped))
				})
			}
			t.Logf("the standby served %v after the stop began at most", longest)
			if longest > 7100*time.Millisecond {
				t.Errorf("the standby served up to %v after the stop began, want 7.1s at most", longest)
			}
		})
	}
}
