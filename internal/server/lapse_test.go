package server

import (
	"context"
	"io"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anishathalye/porcupine"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

type quietNode struct {
	*testNode
	kv    *kvServer
	lease *leaseServer
}

func startQuietNode(t *testing.T, j journal.Journal) *quietNode {
	n := newNode(t, j, "t/", nil)
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		n.done <- n.Serve(ctx, &quietListener{closed: make(chan struct{})})
	}()
	t.Cleanup(func() {
		stop()
		<-ended
	})
	return &quietNode{testNode: n, kv: &kvServer{Server: n.Server}, lease: &leaseServer{Server: n.Server}}
}

func (n *quietNode) hold(op string) (release func()) {
	held := make(chan struct{})
	n.gate.mu.Lock()
	defer n.gate.mu.Unlock()
	before := n.gate.onCall
	n.gate.onCall = func(o, key string) {
		if before != nil {
			before(o, key)
		}
		if o == op {
			<-held
		}
	}
	return sync.OnceFunc(func() { close(held) })
}

func (n *quietNode) lapse(t *testing.T) (renew func()) {
	t.Helper()
	renew = n.hold("get")
	time.Sleep(2 * testTTL)
	if n.Ledger.Valid() {
		t.Error("the lock does not run out")
	}
	return renew
}

func (n *quietNode) txn(ctx context.Context, compare []*pb.Compare, then, otherwise *pb.RequestOp) (*pb.TxnResponse, error) {
	r := &pb.TxnRequest{Compare: compare}
	if then != nil {
		r.Success = []*pb.RequestOp{then}
	}
	if otherwise != nil {
		r.Failure = []*pb.RequestOp{otherwise}
	}
	return n.kv.Txn(ctx, r)
}

func (n *quietNode) put(ctx context.Context, key, value string) error {
	_, err := n.kv.Put(ctx, &pb.PutRequest{Key: []byte(key), Value: []byte(value)})
	return err
}

func putOp(key, value string) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(key), Value: []byte(value)}}}
}

func getOp(key string) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte(key)}}}
}

func holds(key, value string) []*pb.Compare {
	return []*pb.Compare{{Key: []byte(key), Target: pb.Compare_VALUE, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Value{Value: []byte(value)}}}
}

func noLeader(err error) bool {
	return status.Convert(err).String() == status.Convert(rpctypes.ErrGRPCNoLeader).String()
}

type request struct {
	name string
	send func(context.Context, *quietNode) error
}

func reads() []request {
	return []request{
		{"a range", func(ctx context.Context, n *quietNode) error {
			_, err := n.kv.Range(ctx, &pb.RangeRequest{Key: []byte("/k")})
			return err
		}},
		{"a transaction that only reads", func(ctx context.Context, n *quietNode) error {
			_, err := n.txn(ctx, nil, getOp("/k"), nil)
			return err
		}},
		{"a compare that fails and writes nothing", func(ctx context.Context, n *quietNode) error {
			_, err := n.txn(ctx, holds("/k", "no"), putOp("/k", "v"), nil)
			return err
		}},
		{"a delete that finds nothing", func(ctx context.Context, n *quietNode) error {
			_, err := n.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("/none")})
			return err
		}},
		{"a compaction at the compacted revision", func(ctx context.Context, n *quietNode) error {
			_, err := n.kv.Compact(ctx, &pb.CompactionRequest{Revision: 2})
			return err
		}},
		{"a grant of a lease that is there", func(ctx context.Context, n *quietNode) error {
			_, err := n.lease.LeaseGrant(ctx, &pb.LeaseGrantRequest{ID: 1, TTL: 600})
			return err
		}},
		{"a revoke of a lease that is not there", func(ctx context.Context, n *quietNode) error {
			_, err := n.lease.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{ID: 9})
			return err
		}},
	}
}

func writesOf() []request {
	return []request{
		{"a put", func(ctx context.Context, n *quietNode) error { return n.put(ctx, "/k", "v2") }},
		{"a transaction that writes", func(ctx context.Context, n *quietNode) error {
			_, err := n.txn(ctx, holds("/k", "v2"), putOp("/k", "v3"), nil)
			return err
		}},
		{"a delete", func(ctx context.Context, n *quietNode) error {
			_, err := n.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("/gone")})
			return err
		}},
		{"a compaction", func(ctx context.Context, n *quietNode) error {
			_, err := n.kv.Compact(ctx, &pb.CompactionRequest{Revision: 3})
			return err
		}},
		{"a grant", func(ctx context.Context, n *quietNode) error {
			_, err := n.lease.LeaseGrant(ctx, &pb.LeaseGrantRequest{ID: 2, TTL: 600})
			return err
		}},
		{"a revoke", func(ctx context.Context, n *quietNode) error {
			_, err := n.lease.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{ID: 1})
			return err
		}},
	}
}

func fill(t *testing.T, n *quietNode) {
	t.Helper()
	ctx := t.Context()
	_, grant := n.lease.LeaseGrant(ctx, &pb.LeaseGrantRequest{ID: 1, TTL: 600})
	first, second := n.put(ctx, "/gone", "v"), n.put(ctx, "/k", "v1")
	_, compact := n.kv.Compact(ctx, &pb.CompactionRequest{Revision: 2})
	for _, err := range []error{grant, first, second, compact} {
		if err != nil {
			t.Error(err)
		}
	}
}

func TestALapsedLockRefusesWhatAppendsNothingAndTakesWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startQuietNode(t, mem.New())
		a.waitServing(t)
		fill(t, a)
		renew := a.lapse(t)
		defer renew()
		for _, r := range reads() {
			if err := r.send(t.Context(), a); !noLeader(err) {
				t.Errorf("%s was answered %v", r.name, err)
			}
		}
		for _, r := range writesOf() {
			if err := r.send(t.Context(), a); err != nil {
				t.Errorf("%s was refused: %v", r.name, err)
			}
		}
		if a.Ledger.Valid() || a.Serving() {
			t.Error("the node says it serves")
		}
		renew()
		a.waitServing(t)
		if out, err := a.kv.Range(t.Context(), &pb.RangeRequest{Key: []byte("/k")}); err != nil || len(out.Kvs) != 1 || string(out.Kvs[0].Value) != "v3" {
			t.Errorf("a range once the lock is valid again answers %v, %v", out, err)
		}
	})
}

func TestALockThatRunsOutWhileABatchIsEvaluatedRefusesWhatAppendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startQuietNode(t, mem.New())
		a.waitServing(t)
		renew := a.hold("get")
		defer renew()
		valid := false
		err := a.propose(t.Context(), func() ([]*kitvapb.Record, []*mvccpb.Event, error) {
			valid = a.Ledger.Valid()
			time.Sleep(2 * testTTL)
			return nil, nil, nil
		})
		if !valid || !noLeader(err) {
			t.Errorf("the lock was valid as the evaluation began: %v; the answer is %v", valid, err)
		}
	})
}

func TestABatchThatAppendsIsAnsweredWholeWhateverTheLockSays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startQuietNode(t, mem.New())
		a.waitServing(t)
		fill(t, a)
		renew := a.lapse(t)
		defer renew()
		appended := a.hold("append")
		defer appended()
		batch := append([]request{{"a put before them", func(ctx context.Context, n *quietNode) error { return n.put(ctx, "/first", "v") }}},
			slices.DeleteFunc(append(reads(), writesOf()[0]), func(r request) bool { return r.name == "a range" })...)
		answers := make([]error, len(batch))
		var sent sync.WaitGroup
		for i, r := range batch {
			sent.Go(func() { answers[i] = r.send(t.Context(), a) })
			synctest.Wait()
		}
		appended()
		sent.Wait()
		for i, r := range batch {
			if noLeader(answers[i]) {
				t.Errorf("%s was refused in a batch that appended", r.name)
			}
		}
		if a.Ledger.Valid() {
			t.Error("the lock is valid again")
		}
	})
}

func TestAWriteTakenUnderALapsedLockIsRefusedOnceAnotherWriterTookTheLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := mem.New()
		a := startQuietNode(t, store)
		a.waitServing(t)
		renew := a.hold("get")
		defer renew()
		b := startQuietNode(t, store)
		b.waitServing(t)
		if a.Ledger.Valid() {
			t.Error("the first writer's lock is valid")
		}
		if err := a.put(t.Context(), "/k", "late"); err == nil || noLeader(err) {
			t.Errorf("the writer that was replaced answered a write %v", err)
		}
		if out, err := b.kv.Range(t.Context(), &pb.RangeRequest{Key: []byte("/k")}); err != nil || len(out.Kvs) != 0 {
			t.Errorf("the next writer holds %v, %v", out, err)
		}
	})
}

func TestAReadAfterAnotherWritersAcknowledgedWriteIsRefused(t *testing.T) {
	for _, c := range []struct {
		name            string
		compare         []*pb.Compare
		then, otherwise *pb.RequestOp
	}{
		{"a transaction that only reads", nil, getOp("/reg"), nil},
		{"a compare that fails and writes nothing", holds("/reg", "7"), putOp("/reg", "8"), getOp("/reg")},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, store := t.Context(), mem.New()
				a := startQuietNode(t, store)
				a.waitServing(t)
				if err := a.put(ctx, "/reg", "0"); err != nil {
					t.Error(err)
				}
				a.gate.freeze()
				defer a.gate.thaw()
				b := startQuietNode(t, store)
				b.waitServing(t)
				out, err := b.txn(ctx, holds("/reg", "0"), putOp("/reg", "1"), nil)
				if err != nil || !out.Succeeded {
					t.Fatalf("the next writer's write: %v, %v", out, err)
				}
				history := []porcupine.Operation{{ClientId: 1, Input: regIn{cas: true, old: 0, new: 1}, Call: 0, Output: regOut{ok: true}, Return: 1}}
				out, err = a.txn(ctx, c.compare, c.then, c.otherwise)
				if err == nil {
					value := int(out.Responses[0].GetResponseRange().Kvs[0].Value[0] - '0')
					history = append(history, porcupine.Operation{ClientId: 2, Input: regIn{}, Call: 2, Output: regOut{value: value}, Return: 3})
				}
				if !noLeader(err) {
					t.Errorf("the writer that was replaced answered %v, %v", out, err)
				}
				if !porcupine.CheckOperations(register.ToModel(), history) {
					t.Errorf("its answer after the next writer acknowledged its write is not linearizable: %v", history)
				}
			})
		})
	}
}

func TestAStuckWriterTakesNoNewWriteUntilItsAppendLands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startQuietNode(t, mem.New())
		a.waitServing(t)
		fill(t, a)
		land := a.hold("append")
		defer land()
		first := make(chan error, 1)
		go func() { first <- a.put(t.Context(), "/first", "v") }()
		time.Sleep(2*time.Second + testTTL - time.Nanosecond)
		if !a.Serving() {
			t.Error("the node says it does not serve before it is stuck")
		}
		time.Sleep(time.Nanosecond)
		if a.Serving() {
			t.Error("a stuck node says it serves")
		}
		for _, r := range writesOf() {
			answer := make(chan error, 1)
			go func() { answer <- r.send(t.Context(), a) }()
			synctest.Wait()
			select {
			case err := <-answer:
				if !noLeader(err) {
					t.Errorf("%s was answered %v", r.name, err)
				}
			default:
				t.Errorf("%s waits behind the append", r.name)
			}
		}
		if err := reads()[0].send(t.Context(), a); err != nil {
			t.Errorf("a range under a valid lock was refused: %v", err)
		}
		land()
		if err := <-first; err != nil {
			t.Errorf("the write in flight was answered %v", err)
		}
		if !a.Serving() {
			t.Error("the node does not serve once its append landed")
		}
		if err := a.put(t.Context(), "/k", "v2"); err != nil {
			t.Errorf("a put after it was refused: %v", err)
		}
	})
}

type keepAlives struct {
	grpc.ServerStream
	ctx  context.Context
	in   chan *pb.LeaseKeepAliveRequest
	sent int
}

func (k *keepAlives) Context() context.Context { return k.ctx }
func (k *keepAlives) Send(*pb.LeaseKeepAliveResponse) error {
	k.sent++
	return nil
}
func (k *keepAlives) Recv() (*pb.LeaseKeepAliveRequest, error) {
	r, ok := <-k.in
	if !ok {
		return nil, io.EOF
	}
	return r, nil
}

type watches struct {
	grpc.ServerStream
	ctx  context.Context
	in   chan *pb.WatchRequest
	sent int
}

func (w *watches) Context() context.Context { return w.ctx }
func (w *watches) Send(*pb.WatchResponse) error {
	w.sent++
	return nil
}
func (w *watches) Recv() (*pb.WatchRequest, error) {
	select {
	case r := <-w.in:
		return r, nil
	case <-w.ctx.Done():
		return nil, w.ctx.Err()
	}
}

func TestALapsedLockRefusesEveryOtherRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startQuietNode(t, mem.New())
		a.waitServing(t)
		fill(t, a)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		open := &watches{ctx: ctx, in: make(chan *pb.WatchRequest, 1)}
		ended := make(chan error, 1)
		go func() { ended <- (&watchServer{Server: a.Server}).Watch(open) }()
		synctest.Wait()
		renew := a.lapse(t)
		defer renew()
		if _, err := a.Status(ctx, &pb.StatusRequest{}); !noLeader(err) {
			t.Errorf("a status was answered %v", err)
		}
		if _, err := a.lease.LeaseTimeToLive(ctx, &pb.LeaseTimeToLiveRequest{ID: 1}); !noLeader(err) {
			t.Errorf("a lease's time to live was answered %v", err)
		}
		if _, err := a.lease.LeaseLeases(ctx, &pb.LeaseLeasesRequest{}); !noLeader(err) {
			t.Errorf("the list of leases was answered %v", err)
		}
		k := &keepAlives{ctx: ctx, in: make(chan *pb.LeaseKeepAliveRequest, 1)}
		k.in <- &pb.LeaseKeepAliveRequest{ID: 1}
		close(k.in)
		if err := a.lease.LeaseKeepAlive(k); !noLeader(err) || k.sent > 0 {
			t.Errorf("a keep-alive was answered %v, %d answers", err, k.sent)
		}
		wctx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		late := &watches{ctx: wctx, in: make(chan *pb.WatchRequest, 1)}
		if err := (&watchServer{Server: a.Server}).Watch(late); !noLeader(err) {
			t.Errorf("a watch was opened: %v", err)
		}
		open.in <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte("/k"), StartRevision: 3}}}
		synctest.Wait()
		select {
		case err := <-ended:
			if !noLeader(err) {
				t.Errorf("the open stream ended with %v", err)
			}
		default:
			t.Error("the open stream goes on")
		}
		if open.sent > 0 {
			t.Errorf("the open stream answered %d times", open.sent)
		}
	})
}

type heldWatches struct {
	watches
	release chan struct{}
}

func (w *heldWatches) Send(r *pb.WatchResponse) error {
	<-w.release
	return w.watches.Send(r)
}

func TestAStreamBehindReadsNoFurtherOnceItsLockHasLapsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startQuietNode(t, mem.New())
		a.waitServing(t)
		fill(t, a)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		behind := &heldWatches{watches: watches{ctx: ctx, in: make(chan *pb.WatchRequest, 1)}, release: make(chan struct{})}
		ended := make(chan error, 1)
		go func() { ended <- (&watchServer{Server: a.Server}).Watch(behind) }()
		behind.in <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte("/k"), StartRevision: 3}}}
		synctest.Wait()
		renew := a.lapse(t)
		defer renew()
		close(behind.release)
		synctest.Wait()
		select {
		case err := <-ended:
			if !noLeader(err) || behind.sent != 1 {
				t.Errorf("a stream behind whose lock lapsed while it sent its creation ended with %v after %d answers, want no leader after one", err, behind.sent)
			}
		default:
			t.Error("a stream behind whose lock lapsed while it sent its creation goes on")
		}
	})
}

func TestAWriteInFlightIsNotAnsweredWhileItsWriterIsStuck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startQuietNode(t, mem.New())
		a.waitServing(t)
		land := a.hold("append")
		defer land()
		first := make(chan error, 1)
		go func() { first <- a.put(t.Context(), "/first", "v") }()
		time.Sleep(time.Minute)
		if !a.Ledger.Stuck() {
			t.Error("the writer is not stuck")
		}
		select {
		case err := <-first:
			t.Errorf("a write that may still land was answered %v", err)
		default:
		}
	})
}
