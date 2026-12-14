package bench

import (
	"context"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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

func TestEachWatchIsOwedTheWritesOfItsResource(t *testing.T) {
	want := expected(theTenant().ops)
	var sum int
	for _, n := range want {
		sum += n
		if n == 0 {
			t.Error("a resource is written never, so its watch tests nothing")
		}
	}
	if sum != 4400 {
		t.Errorf("the watches are owed %d events, want one for each of the 4,400 writes", sum)
	}
	ops := []tenantOp{{opCreate, "/registry/pods/default/a", "v"}, {opDelete, "/registry/pods/default/a", ""}, {opUpdate, "/registry/podtemplates/default/b", "v"}}
	got := expected(ops)
	if pods, templates := got[slices.Index(resources, "pods")], got[slices.Index(resources, "podtemplates")]; pods != 2 || templates != 1 {
		t.Errorf("pods are owed %d and podtemplates %d, want 2 and 1", pods, templates)
	}
}

func TestTheWatchesAreArrivedOnlyWhenEveryOneHasExactlyItsEvents(t *testing.T) {
	want := make([]int, len(resources))
	want[0], want[1] = 10, 20
	for name, c := range map[string]struct {
		got     [2]int64
		arrived bool
	}{
		"exactly": {[2]int64{10, 20}, true},
		"short":   {[2]int64{10, 19}, false},
		"extra":   {[2]int64{11, 20}, false},
	} {
		w := &watches{got: make([]atomic.Int64, len(resources))}
		w.got[0].Store(c.got[0])
		w.got[1].Store(c.got[1])
		err := w.arrived(context.Background(), want, 50*time.Millisecond)
		if (err == nil) != c.arrived {
			t.Errorf("%s: got %v", name, err)
		}
		if err != nil && !strings.Contains(err.Error(), "of") {
			t.Errorf("%s: the error names no counts: %v", name, err)
		}
	}
}

func TestAWatchThatFailedIsAnErrorEvenWhenTheCountsAreRight(t *testing.T) {
	w := &watches{got: make([]atomic.Int64, len(resources))}
	msg := "the watch on /registry/pods/: etcdserver: mvcc: required revision has been compacted"
	w.bad.Store(&msg)
	err := w.arrived(context.Background(), make([]int, len(resources)), time.Second)
	if err == nil || !strings.Contains(err.Error(), "compacted") {
		t.Errorf("got %v", err)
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

func TestTheTenantRunsAgainstEtcdAllItsTransactionsSucceedAndEveryWatchGetsItsEvents(t *testing.T) {
	c := embedded(t)
	tn := theTenant()
	ctx := t.Context()
	revs := map[string]int64{}
	rev, err := send(ctx, c, tn.seed, revs)
	if err != nil {
		t.Fatal(err)
	}
	w, err := watch(ctx, c, rev+1)
	if err != nil {
		t.Fatal(err)
	}
	if rev, err = send(ctx, c, tn.ops, revs); err != nil {
		t.Fatal(err)
	}
	if err := w.arrived(ctx, expected(tn.ops), 30*time.Second); err != nil {
		t.Error(err)
	}
	got, err := c.Get(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil || got.Count != int64(len(tn.seed)) {
		t.Errorf("%v keys live after the writes, began with %d: %v", got, len(tn.seed), err)
	}
	if _, err := c.Compact(ctx, rev); err != nil {
		t.Errorf("compact at the newest revision: %v", err)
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
