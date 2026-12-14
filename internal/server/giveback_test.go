package server

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"

	"go.kitva.io/kitva/internal/kitvapb"
)

const kib = 1 << 10

func replaceFreeOSMemory(t *testing.T, f func()) {
	t.Helper()
	prev := freeOSMemory
	freeOSMemory = f
	t.Cleanup(func() { freeOSMemory = prev })
}

func runMemoryServer(t *testing.T) *kvServer {
	t.Helper()
	s := New(Config{Log: testLog()})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return &kvServer{Server: s}
}

func putAndCompact(k *kvServer, size int) error {
	put, err := k.Put(context.Background(), &pb.PutRequest{Key: []byte("k"), Value: make([]byte, size*kib)})
	if err != nil {
		return err
	}
	_, err = k.Compact(context.Background(), &pb.CompactionRequest{Revision: put.Header.Revision})
	return err
}

func replayedPut(rev int64, size int) *kitvapb.Record {
	kv := &mvccpb.KeyValue{Key: []byte("k"), Value: make([]byte, size*kib), CreateRevision: 2, ModRevision: rev, Version: rev - 1}
	return txnRecord(rev, []*mvccpb.Event{{Type: mvccpb.Event_PUT, Kv: kv}})
}

func replayedCompaction(rev int64) *kitvapb.Record {
	return &kitvapb.Record{Kind: &kitvapb.Record_Compaction{Compaction: &kitvapb.Compaction{Revision: rev}}}
}

func TestMemoryIsGivenBackOnceAMiBWasDroppedAndAgainOnlyAfterAnother(t *testing.T) {
	writers := map[string]func(t *testing.T) func(size int){
		"-memory": func(t *testing.T) func(int) {
			k := runMemoryServer(t)
			return func(size int) {
				if err := putAndCompact(k, size); err != nil {
					t.Fatal(err)
				}
			}
		},
		"a standby": func(*testing.T) func(int) {
			s := New(Config{Log: testLog()})
			rev := s.kv.Rev()
			return func(size int) {
				rev++
				s.Replay(&kitvapb.Segment{Records: []*kitvapb.Record{replayedPut(rev, size), replayedCompaction(rev)}})
			}
		},
	}
	for name, start := range writers {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var given atomic.Int64
				replaceFreeOSMemory(t, func() { given.Add(1) })
				write := start(t)
				for i, want := range []int64{0, 0, 1, 1, 2} {
					write(900)
					synctest.Wait()
					if got := given.Load(); got != want {
						t.Fatalf("after %d writes of 900 KiB, each compacted, memory was given back %d times, want %d", i+1, got, want)
					}
				}
			})
		})
	}
}

func TestMemoryIsGivenBackAfterTheHistoryIsTrimmed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(Config{Log: testLog()})
		var called atomic.Bool
		var held atomic.Int64
		replaceFreeOSMemory(t, func() {
			held.Store(int64(len(s.history)))
			called.Store(true)
		})
		s.Replay(&kitvapb.Segment{Records: []*kitvapb.Record{
			replayedPut(2, 900), replayedPut(3, 900), replayedPut(4, 900), replayedPut(5, 900), replayedCompaction(4),
		}})
		synctest.Wait()
		if !called.Load() || held.Load() != 1 {
			t.Fatalf("memory was given back: %v, with %d entries of history, want it given back with 1", called.Load(), held.Load())
		}
	})
}

func TestACompactionAndTheWritesAfterItAreAnsweredWhileMemoryIsBeingGivenBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reached atomic.Int64
		release := make(chan struct{})
		replaceFreeOSMemory(t, func() {
			reached.Add(1)
			<-release
		})
		k := runMemoryServer(t)
		t.Cleanup(func() { close(release) })
		for range 2 {
			if err := putAndCompact(k, 900); err != nil {
				t.Fatal(err)
			}
		}
		for _, step := range []struct {
			name string
			size int
		}{{"the compaction", 900}, {"the write after it", 1}, {"the second write after it", 1}} {
			answered := async(func() error { return putAndCompact(k, step.size) })
			synctest.Wait()
			select {
			case err := <-answered:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatalf("%s is not answered while memory is being given back", step.name)
			}
		}
		if reached.Load() == 0 {
			t.Fatal("memory was not given back")
		}
	})
}
