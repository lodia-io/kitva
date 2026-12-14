package bench

import (
	"context"
	"errors"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"
)

func TestTheTenantIsTheSameEveryTime(t *testing.T) {
	if !reflect.DeepEqual(newTenant(), newTenant()) {
		t.Error("two tenants of the same seed differ")
	}
}

func total(ops []tenantOp) (n int) {
	for _, op := range ops {
		n += len(op.value)
	}
	return n
}

func TestTheTenantHasTheNumbersOfTheRecordingsItStandsFor(t *testing.T) {
	tn := theTenant()
	if got := len(tn.seed); got != 700 {
		t.Errorf("%d keys, want 700", got)
	}
	if got := float64(total(tn.seed)) / 1e6; got < 4.0 || got > 4.2 {
		t.Errorf("the keys are %.2f MB, want 4.1", got)
	}
	var crds, crdBytes int
	for _, op := range tn.seed {
		if strings.HasPrefix(op.key, prefix("customresourcedefinitions")) {
			crds++
			crdBytes += len(op.value)
			if n := len(op.value); n < 50<<10 || n > 200<<10 {
				t.Errorf("a CRD of %d bytes, want 50 to 200 KB", n)
			}
		} else if len(op.value) > 24<<10 {
			t.Errorf("a key of %d bytes that is not a CRD, want a few KB", len(op.value))
		}
	}
	if crds < 20 || crds > 40 || crdBytes < total(tn.seed)/2 {
		t.Errorf("%d CRDs of %d bytes in %d, want a few tens that make most of the bytes", crds, crdBytes, total(tn.seed))
	}
	if got := len(tn.ops); got != 4400 {
		t.Errorf("%d writes, want 4,400", got)
	}
	if got := float64(total(tn.ops)) / 1e6; got < 22.5 || got > 23.5 {
		t.Errorf("the writes are %.2f MB, want 23", got)
	}
}

func TestEveryWriteOfTheTenantFindsItsKeyAsASingleClientLeavesIt(t *testing.T) {
	tn := theTenant()
	alive := map[string]bool{}
	for _, op := range tn.seed {
		if alive[op.key] {
			t.Fatalf("the key %s is created twice", op.key)
		}
		alive[op.key] = true
	}
	var creates, deletes int
	for i, op := range tn.ops {
		switch op.kind {
		case opCreate:
			creates++
			if alive[op.key] {
				t.Fatalf("write %d creates %s, which lives", i, op.key)
			}
			alive[op.key] = true
		case opUpdate:
			if !alive[op.key] {
				t.Fatalf("write %d updates %s, which does not live", i, op.key)
			}
		case opDelete:
			deletes++
			if !alive[op.key] {
				t.Fatalf("write %d deletes %s, which does not live", i, op.key)
			}
			delete(alive, op.key)
		}
	}
	if creates != deletes || creates == 0 || len(alive) != len(tn.seed) {
		t.Errorf("%d creates, %d deletes: %d keys live, began with %d", creates, deletes, len(alive), len(tn.seed))
	}
}

func TestTheTenantsKeysLieUnderRegistryResourceNamespaceNameOfSeventyResources(t *testing.T) {
	if got := len(resources); got != 70 {
		t.Errorf("%d resources, want 70", got)
	}
	seen := map[string]bool{}
	for _, r := range resources {
		if seen[r] {
			t.Errorf("the resource %s is listed twice", r)
		}
		seen[r] = true
	}
	tn := theTenant()
	used := map[string]bool{}
	for _, op := range append(append([]tenantOp{}, tn.seed...), tn.ops...) {
		parts := strings.Split(op.key, "/")
		if len(parts) != 5 || parts[0] != "" || parts[1] != "registry" || !seen[parts[2]] || parts[3] == "" || parts[4] == "" {
			t.Fatalf("the key %q is not /registry/<resource>/<namespace>/<name>", op.key)
		}
		used[parts[2]] = true
	}
	if len(used) != 70 {
		t.Errorf("keys under %d resources, want all 70", len(used))
	}
}

func TestTheTenantsValuesAreWordsOfTheDictionary(t *testing.T) {
	words := map[string]bool{}
	for _, w := range dictionary {
		words[w] = true
	}
	for _, op := range theTenant().ops {
		if op.kind == opDelete {
			continue
		}
		fields := strings.Fields(op.value)
		for _, w := range fields[:len(fields)-1] {
			if !words[w] {
				t.Fatalf("the value of %s has %q, which is not in the dictionary", op.key, w)
			}
		}
	}
}

func numbered(ops []tenantOp) []int64 {
	revisions := make([]int64, len(ops))
	for i := range revisions {
		revisions[i] = int64(i + 2)
	}
	return revisions
}

func TestEachWatchIsOwedTheWritesOfItsResource(t *testing.T) {
	ops := theTenant().ops
	want := expected(theTenant().seed, ops, numbered(ops))
	var sum int
	for _, events := range want {
		sum += len(events)
		if len(events) == 0 {
			t.Error("a resource is written never, so its watch tests nothing")
		}
	}
	if sum != 4400 {
		t.Errorf("the watches are owed %d events, want one for each of the 4,400 writes", sum)
	}
}

func TestEachWatchIsOwedItsEventsInTheOrderWrittenAtTheRevisionEachMade(t *testing.T) {
	ops := []tenantOp{
		{opCreate, "/registry/pods/default/a", "v"},
		{opUpdate, "/registry/pods/default/a", "w"},
		{opDelete, "/registry/pods/default/a", ""},
		{opUpdate, "/registry/podtemplates/default/b", "v"},
	}
	seed := []tenantOp{{opCreate, "/registry/podtemplates/default/b", "u"}}
	want := expected(seed, ops, []int64{5, 6, 7, 8})
	pods, templates := want[slices.Index(resources, "pods")], want[slices.Index(resources, "podtemplates")]
	wantPods := []event{
		{"/registry/pods/default/a", 5, mvccpb.Event_PUT, "v", ""},
		{"/registry/pods/default/a", 6, mvccpb.Event_PUT, "w", "v"},
		{"/registry/pods/default/a", 7, mvccpb.Event_DELETE, "", "w"},
	}
	if !slices.Equal(pods, wantPods) {
		t.Errorf("pods are owed %v, want %v", pods, wantPods)
	}
	if wantTemplates := []event{{"/registry/podtemplates/default/b", 8, mvccpb.Event_PUT, "v", "u"}}; !slices.Equal(templates, wantTemplates) {
		t.Errorf("podtemplates are owed %v, want %v", templates, wantTemplates)
	}
}

func TestTheWatchesAreArrivedOnlyWhenEveryOneHasExactlyItsEventsInOrder(t *testing.T) {
	created := event{"/registry/pods/default/a", 10, mvccpb.Event_PUT, "v", ""}
	updated := event{"/registry/pods/default/a", 11, mvccpb.Event_PUT, "w", "v"}
	deleted := event{"/registry/pods/default/a", 12, mvccpb.Event_DELETE, "", "w"}
	owed := make([][]event, len(resources))
	owed[0] = []event{created, updated, deleted}
	owed[1] = []event{{"/registry/services/default/s", 13, mvccpb.Event_PUT, "s", "r"}}
	other := event{"/registry/services/default/s", 13, mvccpb.Event_PUT, "s", "r"}
	for name, c := range map[string]struct {
		pods    []event
		arrived bool
	}{
		"exactly":                       {[]event{created, updated, deleted}, true},
		"the last lost":                 {[]event{created, updated}, false},
		"the first lost":                {[]event{updated, deleted}, false},
		"one in the middle lost":        {[]event{created, deleted}, false},
		"one repeated":                  {[]event{created, updated, updated, deleted}, false},
		"the last repeated":             {[]event{created, updated, deleted, deleted}, false},
		"reordered":                     {[]event{created, deleted, updated}, false},
		"another key":                   {[]event{created, {"/registry/pods/default/b", 11, mvccpb.Event_PUT, "w", "v"}, deleted}, false},
		"another revision":              {[]event{created, {updated.key, 99, updated.typ, "w", "v"}, deleted}, false},
		"another type":                  {[]event{created, {updated.key, updated.rev, mvccpb.Event_DELETE, "w", "v"}, deleted}, false},
		"another value":                 {[]event{created, {updated.key, updated.rev, updated.typ, "x", "v"}, deleted}, false},
		"another value in prev_kv":      {[]event{created, {updated.key, updated.rev, updated.typ, "w", "x"}, deleted}, false},
		"an update without its prev_kv": {[]event{created, {updated.key, updated.rev, updated.typ, "w", ""}, deleted}, false},
		"a delete without its prev_kv":  {[]event{created, updated, {deleted.key, deleted.rev, deleted.typ, "", ""}}, false},
	} {
		w := newWatches()
		w.add(0, c.pods...)
		w.add(1, other)
		err := w.arrived(context.Background(), owed, 50*time.Millisecond)
		if (err == nil) != c.arrived {
			t.Errorf("%s: got %v", name, err)
		}
		if err != nil && !strings.Contains(err.Error(), "pods") {
			t.Errorf("%s: the error names no watch: %v", name, err)
		}
	}
}

type refusedWatcher struct{ clientv3.Watcher }

func (refusedWatcher) Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
	ch := make(chan clientv3.WatchResponse, 1)
	ch <- clientv3.WatchResponse{Canceled: true, CompactRevision: 7}
	close(ch)
	return ch
}

func TestAWatchThatFailedIsAnErrorEvenWhenTheCountsAreRight(t *testing.T) {
	w, err := watch(t.Context(), refusedWatcher{}, 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	w.wg.Wait()
	err = w.arrived(t.Context(), make([][]event, len(resources)), time.Second)
	if err == nil || !strings.Contains(err.Error(), "compacted") {
		t.Errorf("got %v", err)
	}
}

type deafWatcher struct{ clientv3.Watcher }

func (deafWatcher) Watch(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
	<-ctx.Done()
	ch := make(chan clientv3.WatchResponse)
	close(ch)
	return ch
}

func TestAServerThatConfirmsNoWatchEndsTheRunAtTheLimit(t *testing.T) {
	_, err := watch(t.Context(), deafWatcher{}, 1, 10*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "not all open") {
		t.Errorf("got %v", err)
	}
}

type getter struct {
	clientv3.KV
	get func(key string, op clientv3.Op) (*clientv3.GetResponse, error)
}

func (g getter) Get(_ context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return g.get(key, clientv3.OpGet(key, opts...))
}

func TestAReadBeforeTheCompactionMustAnswerErrCompacted(t *testing.T) {
	for name, c := range map[string]struct {
		err  error
		fail string
	}{
		"compacted":     {rpctypes.ErrCompacted, ""},
		"answered":      {nil, "answered"},
		"another error": {rpctypes.ErrGRPCNoLeader, "want ErrCompacted"},
	} {
		var readAt int64
		kv := getter{get: func(_ string, op clientv3.Op) (*clientv3.GetResponse, error) {
			readAt = op.Rev()
			return &clientv3.GetResponse{}, c.err
		}}
		err := compactedBefore(t.Context(), kv, "/registry/pods/default/a", 42)
		if readAt != 41 {
			t.Errorf("%s: read at revision %d, want the one before the compaction, 41", name, readAt)
		}
		if (err == nil) != (c.fail == "") || (err != nil && !strings.Contains(err.Error(), c.fail)) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestTheKeyTheGetsReadIsReadOnceAndMustHoldOneValueOfTheSizeTheyWrote(t *testing.T) {
	value := func(n int) *clientv3.GetResponse {
		return &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Key: []byte(getKey), Value: make([]byte, n)}}}
	}
	for name, c := range map[string]struct {
		resp *clientv3.GetResponse
		err  error
		fail string
	}{
		"as written":    {value(valueBytes), nil, ""},
		"gone":          {&clientv3.GetResponse{}, nil, "0 values"},
		"two values":    {&clientv3.GetResponse{Kvs: append(value(valueBytes).Kvs, value(valueBytes).Kvs...)}, nil, "2 values"},
		"shorter":       {value(valueBytes - 1), nil, "1023 bytes"},
		"empty":         {value(0), nil, "0 bytes"},
		"a failed read": {nil, errors.New("no leader"), "no leader"},
	} {
		var reads int
		kv := getter{get: func(key string, _ clientv3.Op) (*clientv3.GetResponse, error) {
			reads++
			if key != getKey {
				t.Errorf("%s: read %s, want %s", name, key, getKey)
			}
			return c.resp, c.err
		}}
		err := readGetKey(t.Context(), kv)
		if reads != 1 {
			t.Errorf("%s: %d reads, want 1", name, reads)
		}
		if (err == nil) != (c.fail == "") || (err != nil && !strings.Contains(err.Error(), c.fail)) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func freeURL(t *testing.T) url.URL {
	t.Helper()
	addrs, err := freeAddrs(1)
	if err != nil {
		t.Fatal(err)
	}
	return url.URL{Scheme: "http", Host: addrs[0]}
}

func embedded(t *testing.T) *clientv3.Client {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "panic"
	cfg.UnsafeNoFsync = true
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
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{client.Host}, DialTimeout: 2 * time.Second, Logger: zap.NewNop()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestTheTenantRunsAgainstEtcdAllItsTransactionsSucceedAndEveryWatchGetsItsEventsAtTheirRevisions(t *testing.T) {
	c := embedded(t)
	tn := theTenant()
	ctx := t.Context()
	revs := map[string]int64{}
	seeded, err := send(ctx, c, tn.seed, revs)
	if err != nil {
		t.Fatal(err)
	}
	w, err := watch(ctx, c, seeded[len(seeded)-1]+1, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	written, err := send(ctx, c, tn.ops, revs)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.arrived(ctx, expected(tn.seed, tn.ops, written), 30*time.Second); err != nil {
		t.Error(err)
	}
	got, err := c.Get(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil || got.Count != int64(len(tn.seed)) {
		t.Errorf("%v keys live after the writes, began with %d: %v", got, len(tn.seed), err)
	}
	rev := written[len(written)-1]
	if err := compactedBefore(ctx, c, tn.seed[0].key, rev); err == nil {
		t.Error("a read before the revision of the newest write answered an etcd not yet compacted")
	}
	if _, err := c.Compact(ctx, rev); err != nil {
		t.Errorf("compact at the newest revision: %v", err)
	}
	if err := compactedBefore(ctx, c, tn.seed[0].key, rev); err != nil {
		t.Error(err)
	}
}

func TestATransactionThatFindsAnotherModRevisionFails(t *testing.T) {
	c := embedded(t)
	revs := map[string]int64{}
	if _, err := apply(t.Context(), c, tenantOp{opCreate, "/registry/pods/default/a", "v"}, revs); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Put(t.Context(), "/registry/pods/default/a", "changed behind its back"); err != nil {
		t.Fatal(err)
	}
	_, err := apply(t.Context(), c, tenantOp{opUpdate, "/registry/pods/default/a", "w"}, revs)
	if err == nil || !strings.Contains(err.Error(), "mod revision changed") {
		t.Errorf("got %v", err)
	}
	if _, err := apply(t.Context(), c, tenantOp{opCreate, "/registry/pods/default/a", "w"}, map[string]int64{}); err == nil {
		t.Error("a create of a key that lives succeeded")
	}
}
