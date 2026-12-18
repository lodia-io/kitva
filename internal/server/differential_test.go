package server

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc/status"
)

func freeURL(t *testing.T) url.URL {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	return url.URL{Scheme: "http", Host: lis.Addr().String()}
}

func startEtcd(t *testing.T) *clientv3.Client {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	client, peer := freeURL(t), freeURL(t)
	cfg.ListenClientUrls, cfg.AdvertiseClientUrls = []url.URL{client}, []url.URL{client}
	cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = []url.URL{peer}, []url.URL{peer}
	cfg.InitialCluster = cfg.Name + "=" + peer.String()
	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	select {
	case <-e.Server.ReadyNotify():
	case <-time.After(20 * time.Second):
		t.Fatal("etcd does not start")
	}
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{client.Host}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func kvs(in []*mvccpb.KeyValue) string {
	out := ""
	for _, kv := range in {
		out += fmt.Sprintf("[%s=%s c%d m%d v%d l%d]", kv.Key, kv.Value, kv.CreateRevision, kv.ModRevision, kv.Version, kv.Lease)
	}
	return out
}

func answer(resp any, err error) string {
	if err != nil {
		code := status.Code(err)
		if known, ok := errors.AsType[rpctypes.EtcdError](err); ok {
			code = known.Code()
		}
		return fmt.Sprintf("error: %v %s", code, status.Convert(err).Message())
	}
	switch r := resp.(type) {
	case *clientv3.GetResponse:
		return fmt.Sprintf("rev %d count %d more %v %s", r.Header.GetRevision(), r.Count, r.More, kvs(r.Kvs))
	case *clientv3.PutResponse:
		prev := ""
		if r.PrevKv != nil {
			prev = kvs([]*mvccpb.KeyValue{r.PrevKv})
		}
		return fmt.Sprintf("rev %d prev %s", r.Header.Revision, prev)
	case *clientv3.DeleteResponse:
		return fmt.Sprintf("rev %d deleted %d %s", r.Header.Revision, r.Deleted, kvs(r.PrevKvs))
	case *clientv3.TxnResponse:
		out := fmt.Sprintf("rev %d ok %v", r.Header.Revision, r.Succeeded)
		for _, op := range r.Responses {
			switch o := op.Response.(type) {
			case *pb.ResponseOp_ResponseRange:
				out += fmt.Sprintf(" range(count %d more %v %s)", o.ResponseRange.Count, o.ResponseRange.More, kvs(o.ResponseRange.Kvs))
			case *pb.ResponseOp_ResponsePut:
				out += " put"
			case *pb.ResponseOp_ResponseDeleteRange:
				out += fmt.Sprintf(" deleted %d", o.ResponseDeleteRange.Deleted)
			}
		}
		return out
	case *clientv3.CompactResponse:
		return "compacted"
	case *pb.LeaseGrantResponse:
		return fmt.Sprintf("lease %d ttl %d", r.ID, r.TTL)
	case *clientv3.LeaseRevokeResponse:
		return fmt.Sprintf("revoked at %d", r.Header.Revision)
	}
	return fmt.Sprintf("%T", resp)
}

func TestTheSameAnswersAsEtcd(t *testing.T) {
	etcd := startEtcd(t)
	var kitva *clientv3.Client
	if endpoint := os.Getenv("KITVA_ENDPOINT"); endpoint != "" {
		var err error
		if kitva, err = clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 2 * time.Second}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { kitva.Close() })
	} else {
		n := startNode(t, testBucket(t), "t/", nil)
		n.waitServing(t)
		kitva = n.client
	}
	both := []*clientv3.Client{etcd, kitva}
	names := []string{"etcd", "kitva"}

	compacted := int64(0)
	for seed := uint64(1); seed <= 3; seed++ {
		r := rand.New(rand.NewPCG(seed, 7))
		prefix := fmt.Sprintf("/s%d/", seed)
		key := func() string { return fmt.Sprintf("%sk%d", prefix, r.IntN(8)) }
		rev := int64(0)
		leases := []clientv3.LeaseID{0}
		for step := range 600 {
			var do func(c *clientv3.Client) (any, error)
			k, v, old := key(), fmt.Sprint(r.IntN(5)), r.Int64N(max(rev, 1))+1
			lease := leases[r.IntN(len(leases))]
			var compactAt int64
			switch pick := r.IntN(100); {
			case pick < 20:
				do = func(c *clientv3.Client) (any, error) {
					return c.Put(short(t), k, v, clientv3.WithPrevKV(), clientv3.WithLease(lease))
				}
			case pick < 40:
				cmp := []clientv3.Cmp{
					clientv3.Compare(clientv3.ModRevision(k), "=", old),
					clientv3.Compare(clientv3.ModRevision(k), "=", 0),
					clientv3.Compare(clientv3.Version(k), ">", r.Int64N(3)),
					clientv3.Compare(clientv3.CreateRevision(k), "<", old),
					clientv3.Compare(clientv3.Value(k), "=", v),
					clientv3.Compare(clientv3.Value(k), "!=", v),
				}[r.IntN(6)]
				then := []clientv3.Op{clientv3.OpPut(k, v), clientv3.OpDelete(k), clientv3.OpGet(prefix, clientv3.WithPrefix())}[r.IntN(3)]
				do = func(c *clientv3.Client) (any, error) {
					return c.Txn(short(t)).If(cmp).Then(then).Else(clientv3.OpGet(k)).Commit()
				}
			case pick < 50:
				do = func(c *clientv3.Client) (any, error) { return c.Delete(short(t), k, clientv3.WithPrevKV()) }
			case pick < 53:
				do = func(c *clientv3.Client) (any, error) {
					return c.Delete(short(t), prefix+"k1", clientv3.WithRange(prefix+"k4"))
				}
			case pick < 62:
				opts := [][]clientv3.OpOption{
					{clientv3.WithPrefix()},
					{clientv3.WithPrefix(), clientv3.WithLimit(3)},
					{clientv3.WithPrefix(), clientv3.WithCountOnly()},
					{clientv3.WithPrefix(), clientv3.WithKeysOnly(), clientv3.WithRev(-1)},
					{clientv3.WithPrefix(), clientv3.WithRev(old), clientv3.WithLimit(-1)},
					{clientv3.WithFromKey(), clientv3.WithLimit(4), clientv3.WithRev(old)},
				}[r.IntN(6)]
				do = func(c *clientv3.Client) (any, error) { return c.Get(short(t), prefix+"k", opts...) }
			case pick < 70:
				opts := [][]clientv3.OpOption{
					{clientv3.WithPrefix()},
					{clientv3.WithPrefix(), clientv3.WithLimit(3)},
					{clientv3.WithPrefix(), clientv3.WithCountOnly()},
					{clientv3.WithPrefix(), clientv3.WithKeysOnly(), clientv3.WithLimit(2), clientv3.WithRev(-1)},
					{clientv3.WithPrefix(), clientv3.WithRev(old), clientv3.WithLimit(-1)},
					{clientv3.WithFromKey(), clientv3.WithLimit(4), clientv3.WithRev(2 * old)},
				}[r.IntN(6)]
				do = func(c *clientv3.Client) (any, error) {
					stream, err := c.GetStream(short(t), prefix+"k", opts...)
					if err != nil {
						return nil, err
					}
					return clientv3.GetStreamToGetResponse(stream)
				}
			case pick < 85:
				at := old * int64(r.IntN(2))
				do = func(c *clientv3.Client) (any, error) { return c.Get(short(t), k, clientv3.WithRev(at)) }
			case pick < 88:
				id := clientv3.LeaseID(seed*1000 + uint64(step))
				leases = append(leases, id)
				do = func(c *clientv3.Client) (any, error) {
					return pb.NewLeaseClient(c.ActiveConnection()).LeaseGrant(short(t), &pb.LeaseGrantRequest{ID: int64(id), TTL: 600})
				}
			case pick < 91 && len(leases) > 1:
				i := 1 + r.IntN(len(leases)-1)
				id := leases[i]
				leases = append(leases[:i], leases[i+1:]...)
				do = func(c *clientv3.Client) (any, error) { return c.Revoke(short(t), id) }
			case pick < 94:
				compactAt = old
				do = func(c *clientv3.Client) (any, error) { return c.Compact(short(t), compactAt) }
			default:
				do = func(c *clientv3.Client) (any, error) { return c.Get(short(t), k) }
			}
			want := answer(do(both[0]))
			got := answer(do(both[1]))
			if want != got {
				t.Fatalf("seed %d step %d:\n%s: %s\n%s: %s", seed, step, names[0], want, names[1], got)
			}
			if compactAt != 0 && want == "compacted" {
				compacted = compactAt
			}
			head, err := both[0].Get(short(t), prefix+"none")
			if err != nil {
				t.Fatal(err)
			}
			rev = head.Header.Revision
		}

		var streams [2][]string
		for i, c := range both {
			if _, err := c.Put(short(t), prefix+"zz-last", ""); err != nil {
				t.Fatal(err)
			}
			w := c.Watch(short(t), prefix, clientv3.WithPrefix(), clientv3.WithRev(compacted+1), clientv3.WithPrevKV())
			for done := false; !done; {
				resp, ok := <-w
				if !ok || resp.Err() != nil {
					t.Fatalf("seed %d: %s: the watch ended after %d events: %v", seed, names[i], len(streams[i]), resp.Err())
				}
				for _, ev := range resp.Events {
					prev := "none"
					if ev.PrevKv != nil {
						prev = kvs([]*mvccpb.KeyValue{ev.PrevKv})
					}
					streams[i] = append(streams[i], fmt.Sprintf("%s %s prev %s", ev.Type, kvs([]*mvccpb.KeyValue{ev.Kv}), prev))
					done = done || string(ev.Kv.Key) == prefix+"zz-last"
				}
			}
		}
		if len(streams[0]) != len(streams[1]) {
			t.Fatalf("seed %d: etcd's watch has %d events, kitva's %d", seed, len(streams[0]), len(streams[1]))
		}
		for i := range streams[0] {
			if streams[0][i] != streams[1][i] {
				t.Fatalf("seed %d: event %d:\netcd:      %s\nkitva:     %s", seed, i, streams[0][i], streams[1][i])
			}
		}
	}
}

func TestTheSameAnswersAsEtcdToLargeAndMisshapenRequests(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	var both [2]*clientv3.Client
	for i, c := range []*clientv3.Client{startEtcd(t), n.client} {
		var err error
		if both[i], err = clientv3.New(clientv3.Config{Endpoints: c.Endpoints(), DialTimeout: 2 * time.Second, MaxCallSendMsgSize: 4 << 20}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { both[i].Close() })
	}
	value := func(size int) string { return strings.Repeat("v", size) }
	txn := func(cmps []clientv3.Cmp, then, els []clientv3.Op) func(c *clientv3.Client) (any, error) {
		return func(c *clientv3.Client) (any, error) {
			return c.Txn(short(t)).If(cmps...).Then(then...).Else(els...).Commit()
		}
	}
	nested := func(then, els []clientv3.Op) clientv3.Op { return clientv3.OpTxn(nil, then, els) }
	put, del := clientv3.OpPut, clientv3.OpDelete
	holds := []clientv3.Cmp{clientv3.Compare(clientv3.Version("/none"), "=", 0)}
	many := func(n int) []clientv3.Op {
		ops := make([]clientv3.Op, n)
		for i := range ops {
			ops[i] = put(fmt.Sprintf("/many/%03d", i), "v")
		}
		return ops
	}
	compares := func(n int) []clientv3.Cmp {
		cmps := make([]clientv3.Cmp, n)
		for i := range cmps {
			cmps[i] = clientv3.Compare(clientv3.Version(fmt.Sprintf("/c/%03d", i)), "=", 0)
		}
		return cmps
	}
	for _, c := range []struct {
		name string
		do   func(c *clientv3.Client) (any, error)
	}{
		{"a put of 1.4 MiB", func(c *clientv3.Client) (any, error) { return c.Put(short(t), "/size/a", value(1400<<10)) }},
		{"a put of 1.6 MiB", func(c *clientv3.Client) (any, error) { return c.Put(short(t), "/size/b", value(1600<<10)) }},
		{"a put of 2.5 MiB", func(c *clientv3.Client) (any, error) { return c.Put(short(t), "/size/c", value(2560<<10)) }},
		{"a delete of 1.6 MiB", func(c *clientv3.Client) (any, error) { return c.Delete(short(t), "/size/"+value(1600<<10)) }},
		{"a transaction of 1.6 MiB that only reads", txn([]clientv3.Cmp{clientv3.Compare(clientv3.Value("/size/a"), "=", value(1600<<10))}, []clientv3.Op{clientv3.OpGet("/size/a")}, nil)},
		{"129 operations", txn(nil, many(129), nil)},
		{"128 operations", txn(nil, many(128), nil)},
		{"129 compares", txn(compares(129), nil, nil)},
		{"a nested transaction past what is left of the budget", txn(compares(100), []clientv3.Op{nested(many(29), nil)}, nil)},
		{"a put with ignore_value and a value", txn(nil, []clientv3.Op{put("/size/a", "v", clientv3.WithIgnoreValue())}, nil)},
		{"a put that keeps the value of no key under no lease", txn(nil, []clientv3.Op{put("/none", "", clientv3.WithIgnoreValue(), clientv3.WithLease(999))}, nil)},
		{"a key put twice", txn(nil, []clientv3.Op{put("/d/a", "1"), put("/d/a", "2")}, nil)},
		{"a key put twice in the branch that does not run", txn(holds, nil, []clientv3.Op{put("/d/a", "1"), put("/d/a", "2")})},
		{"a key put and deleted", txn(nil, []clientv3.Op{put("/d/a", "1"), del("/d/a")}, nil)},
		{"a key put inside a range deleted", txn(nil, []clientv3.Op{del("/d/a", clientv3.WithRange("/d/c")), put("/d/b", "1")}, nil)},
		{"a key put in two nested transactions", txn(nil, []clientv3.Op{nested([]clientv3.Op{put("/d/a", "1")}, nil), nested([]clientv3.Op{put("/d/a", "2")}, nil)}, nil)},
		{"a key deleted and put in a nested transaction", txn(nil, []clientv3.Op{del("/d/a"), nested([]clientv3.Op{put("/d/a", "1")}, nil)}, nil)},
		{"a key deleted and put in a nested transaction's other branch", txn(nil, []clientv3.Op{del("/d/a"), nested(nil, []clientv3.Op{put("/d/a", "1")})}, nil)},
		{"a key put in a nested transaction and in another's other branch", txn(nil, []clientv3.Op{nested([]clientv3.Op{put("/d/a", "1")}, nil), nested(nil, []clientv3.Op{put("/d/a", "2")})}, nil)},
		{"a key deleted in a nested transaction and put in the next", txn(nil, []clientv3.Op{nested([]clientv3.Op{del("/d/a")}, nil), nested([]clientv3.Op{put("/d/a", "1")}, nil)}, nil)},
		{"a key put in a nested transaction and beside it", txn(nil, []clientv3.Op{nested([]clientv3.Op{put("/d/a", "1")}, nil), put("/d/a", "2")}, nil)},
		{"a key put beside a nested delete of it", txn(nil, []clientv3.Op{put("/d/a", "1"), nested([]clientv3.Op{del("/d/a")}, nil)}, nil)},
		{"a put beside a delete to the end of the keys", txn(nil, []clientv3.Op{del("/z/a", clientv3.WithFromKey()), put("/z/b", "1")}, nil)},
		{"a put that keeps the value of a key a delete to the end took, then a put under no lease", txn(nil, []clientv3.Op{del("/z/a", clientv3.WithFromKey()), put("/z/b", "", clientv3.WithIgnoreValue()), put("/z/c", "1", clientv3.WithLease(999))}, nil)},
		{"a put that keeps the value of a key a delete to the end took, then a range at a revision not reached", txn(nil, []clientv3.Op{del("/z/a", clientv3.WithFromKey()), put("/z/b", "", clientv3.WithIgnoreValue()), clientv3.OpGet("/z/a", clientv3.WithRev(999))}, nil)},
		{"a put that keeps the value of a key below a delete to the end", txn(nil, []clientv3.Op{del("/z/c", clientv3.WithFromKey()), put("/z/b", "", clientv3.WithIgnoreValue())}, nil)},
		{"a put that keeps the value of a key above a deleted bounded range", txn(nil, []clientv3.Op{del(".", clientv3.WithRange("/")), put("/z/b", "", clientv3.WithIgnoreValue())}, nil)},
		{"a put that keeps its value, then a delete to the end that takes it", txn(nil, []clientv3.Op{put("/z/b", "", clientv3.WithIgnoreValue()), del("/z/a", clientv3.WithFromKey())}, nil)},
		{"a put beside an inverted range", txn(nil, []clientv3.Op{del("/i/c", clientv3.WithRange("/i/a")), put("/i/b", "1")}, nil)},
		{"a put in a nested transaction then a delete of its key in the next", txn(holds, nil, []clientv3.Op{nested([]clientv3.Op{put("/n/a", "1")}, nil), nested([]clientv3.Op{del("/n/a")}, nil)})},
		{"a key put in both branches of a nested transaction", txn(holds, nil, []clientv3.Op{nested([]clientv3.Op{put("/n/a", "1")}, []clientv3.Op{put("/n/a", "2")})})},
	} {
		want := answer(c.do(both[0]))
		if got := answer(c.do(both[1])); got != want {
			t.Errorf("%s:\netcd:  %.200s\nkitva: %.200s", c.name, want, got)
		}
	}
}

func TestALeaseIsGrantedAsEtcdGrantsIt(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	both := []*clientv3.Client{startEtcd(t), n.client}
	ttls := []int64{0, -5, 1, 9_000_000_000, 9_000_000_001, 9_300_000_000}
	var granted, held [2][]string
	for i, ttl := range ttls {
		for j, c := range both {
			id := int64(100 + i)
			g, err := pb.NewLeaseClient(c.ActiveConnection()).LeaseGrant(short(t), &pb.LeaseGrantRequest{ID: id, TTL: ttl})
			if err == nil {
				_, err = c.Put(short(t), fmt.Sprint("/lease/", id), "v", clientv3.WithLease(clientv3.LeaseID(id)))
			}
			granted[j] = append(granted[j], answer(g, err))
		}
	}
	time.Sleep(time.Second)
	for i := range ttls {
		for j, c := range both {
			id := int64(100 + i)
			live, err := c.TimeToLive(short(t), clientv3.LeaseID(id))
			if err != nil {
				t.Fatal(err)
			}
			keys, err := c.Get(short(t), fmt.Sprint("/lease/", id), clientv3.WithCountOnly())
			if err != nil {
				t.Fatal(err)
			}
			held[j] = append(held[j], fmt.Sprintf("granted %d, %d keys", live.GrantedTTL, keys.Count))
		}
	}
	for i, ttl := range ttls {
		if granted[0][i] != granted[1][i] || held[0][i] != held[1][i] {
			t.Errorf("a grant of %d s:\netcd:  %s, a second later %s\nkitva: %s, a second later %s", ttl, granted[0][i], held[0][i], granted[1][i], held[1][i])
		}
	}
}

func TestAWatchStreamChoosesIDsAsEtcdChoosesThem(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	var ids [2][]int64
	for i, c := range []*clientv3.Client{startEtcd(t), n.client} {
		w, err := pb.NewWatchClient(c.ActiveConnection()).Watch(short(t))
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []int64{0, 2, 0, 0, 0} {
			if err := w.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{WatchId: id, Key: []byte("k")}}}); err != nil {
				t.Fatal(err)
			}
			r, err := w.Recv()
			if err != nil || !r.Created {
				t.Fatalf("a create under %d: %v, %v", id, r, err)
			}
			ids[i] = append(ids[i], r.WatchId)
		}
	}
	if !slices.Equal(ids[0], ids[1]) {
		t.Fatalf("creates under the ids 0, 2, 0, 0 and 0 made etcd's watches %v and kitva's %v", ids[0], ids[1])
	}
}

func TestAWatchStreamAnswersCreatesAsEtcdAnswersThem(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	creates := []struct {
		name    string
		req     *pb.WatchCreateRequest
		answers int
	}{
		{"a range whose end is below its key", &pb.WatchCreateRequest{Key: []byte("b"), RangeEnd: []byte("a")}, 1},
		{"a range whose end is its key", &pb.WatchCreateRequest{Key: []byte("a"), RangeEnd: []byte("a")}, 1},
		{"a negative revision", &pb.WatchCreateRequest{Key: []byte("a"), StartRevision: -3}, 1},
		{"a range whose end is below its key from a negative revision", &pb.WatchCreateRequest{Key: []byte("b"), RangeEnd: []byte("a"), StartRevision: -1}, 1},
		{"a revision below the compacted one", &pb.WatchCreateRequest{Key: []byte("a"), StartRevision: 2}, 2},
		{"a range from its key to the end", &pb.WatchCreateRequest{Key: []byte("b"), RangeEnd: []byte{0}}, 1},
		{"an id", &pb.WatchCreateRequest{WatchId: 7, Key: []byte("a")}, 1},
		{"the id again", &pb.WatchCreateRequest{WatchId: 7, Key: []byte("a")}, 1},
		{"a range whose end is below its key under the id", &pb.WatchCreateRequest{WatchId: 7, Key: []byte("b"), RangeEnd: []byte("a")}, 1},
		{"a negative revision under the id", &pb.WatchCreateRequest{WatchId: 7, Key: []byte("a"), StartRevision: -1}, 1},
		{"no id", &pb.WatchCreateRequest{Key: []byte("a")}, 1},
	}
	var got [2][]string
	for i, c := range []*clientv3.Client{startEtcd(t), n.client} {
		var head int64
		for j := range 6 {
			p, err := c.Put(short(t), "a", fmt.Sprint(j))
			if err != nil {
				t.Fatal(err)
			}
			head = p.Header.Revision
		}
		if _, err := c.Compact(short(t), head-2); err != nil {
			t.Fatal(err)
		}
		w, err := pb.NewWatchClient(c.ActiveConnection()).Watch(short(t))
		if err != nil {
			t.Fatal(err)
		}
		for _, create := range creates {
			if err := w.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: create.req}}); err != nil {
				t.Fatal(err)
			}
			for range create.answers {
				r, err := w.Recv()
				if err != nil {
					t.Fatalf("%s: %v", create.name, err)
				}
				got[i] = append(got[i], fmt.Sprintf("%s: id %d, created %v, canceled %v, compacted at %d, reason %q, header at %d", create.name, r.WatchId, r.Created, r.Canceled, r.CompactRevision, r.CancelReason, r.Header.GetRevision()))
			}
		}
	}
	for i := range got[0] {
		if got[0][i] != got[1][i] {
			t.Errorf("\netcd:  %s\nkitva: %s", got[0][i], got[1][i])
		}
	}
}
