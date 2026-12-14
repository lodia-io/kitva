package bench

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// A tenant is a small cluster's work for an etcd API server, generated from a fixed seed and never recorded, since a recording would hold a cluster's Secrets.
// Its numbers are those of the recordings it stands for.
const (
	tenantKeys     = 700
	tenantCRDs     = 24
	tenantWrites   = 4400
	tenantCreates  = 440
	tenantCRDShare = 0.038
	tenantRest     = 10 * time.Second
	tenantSeed     = 129
)

var resources = []string{
	"pods", "services", "endpoints", "endpointslices", "configmaps", "secrets", "serviceaccounts", "namespaces", "nodes", "persistentvolumes",
	"persistentvolumeclaims", "replicationcontrollers", "resourcequotas", "limitranges", "events", "deployments", "replicasets", "statefulsets",
	"daemonsets", "jobs", "cronjobs", "horizontalpodautoscalers", "ingresses", "ingressclasses", "networkpolicies", "poddisruptionbudgets",
	"priorityclasses", "storageclasses", "volumeattachments", "csidrivers", "csinodes", "leases", "roles", "rolebindings", "clusterroles",
	"clusterrolebindings", "certificatesigningrequests", "mutatingwebhookconfigurations", "validatingwebhookconfigurations", "apiservices",
	"controllerrevisions", "runtimeclasses", "flowschemas", "prioritylevelconfigurations", "podtemplates", "volumesnapshots", "volumesnapshotclasses",
	"volumesnapshotcontents", "ciliumnetworkpolicies", "ciliumendpoints", "ciliumidentities", "certificates", "issuers", "clusterissuers", "orders",
	"challenges", "servicemonitors", "podmonitors", "prometheusrules", "alertmanagers", "gateways", "httproutes", "gatewayclasses", "helmreleases",
	"kustomizations", "machines", "clusters", "machinesets", "servicecidrs", "customresourcedefinitions",
}

var namespaces = []string{"default", "kube-system", "kube-public", "monitoring", "ingress", "apps", "data", "ci"}

var dictionary = strings.Fields(`
	kubernetes controller replicas selector container image latest pull policy always never resources limits requests cpu memory
	volume mount path secret config name namespace label annotation owner reference uid generation revision status phase running
	pending ready condition type reason message lastTransitionTime port protocol targetPort cluster service account token
	probe liveness readiness startup timeout period threshold success failure restart template spec metadata strategy rolling update
`)

type opKind int

const (
	opCreate opKind = iota
	opUpdate
	opDelete
)

type tenantOp struct {
	kind  opKind
	key   string
	value string
}

type tenant struct {
	seed []tenantOp
	ops  []tenantOp
}

func prefix(resource string) string { return "/registry/" + resource + "/" }

type entry struct {
	key  string
	size int
}

func newTenant() tenant {
	rng := rand.New(rand.NewPCG(tenantSeed, 1))
	text := func(n int) string {
		var b strings.Builder
		b.Grow(n + 16)
		for b.Len() < n {
			b.WriteString(dictionary[rng.IntN(len(dictionary))])
			b.WriteByte(' ')
		}
		return b.String()[:n]
	}
	serial := 0
	newKey := func(resource string) string {
		serial++
		return fmt.Sprintf("%s%s/%s-%d", prefix(resource), namespaces[rng.IntN(len(namespaces))], dictionary[rng.IntN(len(dictionary))], serial)
	}
	smallSize := func() int { return min(400+int(rng.ExpFloat64()*2400), 24<<10) }
	others := resources[:len(resources)-1]

	var t tenant
	var small, crds []entry
	add := func(e entry) {
		t.seed = append(t.seed, tenantOp{opCreate, e.key, text(e.size)})
	}
	for i := range tenantKeys {
		if i < tenantCRDs {
			e := entry{newKey("customresourcedefinitions"), min(50<<10+int(rng.ExpFloat64()*33e3), 200<<10)}
			crds = append(crds, e)
			add(e)
			continue
		}
		e := entry{newKey(others[i%len(others)]), smallSize()}
		small = append(small, e)
		add(e)
	}

	kinds := make([]opKind, tenantWrites)
	for i := range kinds {
		switch {
		case i < tenantCreates:
			kinds[i] = opCreate
		case i < 2*tenantCreates:
			kinds[i] = opDelete
		default:
			kinds[i] = opUpdate
		}
	}
	rng.Shuffle(len(kinds), func(i, j int) { kinds[i], kinds[j] = kinds[j], kinds[i] })
	for _, kind := range kinds {
		switch kind {
		case opCreate:
			e := entry{newKey(others[rng.IntN(len(others))]), smallSize()}
			small = append(small, e)
			t.ops = append(t.ops, tenantOp{opCreate, e.key, text(e.size)})
		case opDelete:
			i := rng.IntN(len(small))
			t.ops = append(t.ops, tenantOp{opDelete, small[i].key, ""})
			small = slices.Delete(small, i, i+1)
		case opUpdate:
			pool := small
			if rng.Float64() < tenantCRDShare {
				pool = crds
			}
			e := pool[rng.IntN(len(pool))]
			t.ops = append(t.ops, tenantOp{opUpdate, e.key, text(e.size)})
		}
	}
	return t
}

var theTenant = sync.OnceValue(newTenant)

// apply sends op as kube-apiserver sends it: a transaction that compares the key's mod revision, which revs holds as the writer saw it last.
func apply(ctx context.Context, kv clientv3.KV, op tenantOp, revs map[string]int64) (revision int64, err error) {
	rev := clientv3.Compare(clientv3.ModRevision(op.key), "=", revs[op.key])
	txn := kv.Txn(ctx).If(rev)
	switch op.kind {
	case opCreate:
		txn = txn.Then(clientv3.OpPut(op.key, op.value))
	case opUpdate:
		txn = txn.Then(clientv3.OpPut(op.key, op.value)).Else(clientv3.OpGet(op.key))
	case opDelete:
		txn = txn.Then(clientv3.OpDelete(op.key)).Else(clientv3.OpGet(op.key))
	}
	resp, err := txn.Commit()
	if err != nil {
		return 0, err
	}
	if !resp.Succeeded {
		return 0, fmt.Errorf("the transaction on %s found its mod revision changed", op.key)
	}
	if op.kind == opDelete {
		delete(revs, op.key)
	} else {
		revs[op.key] = resp.Header.Revision
	}
	return resp.Header.Revision, nil
}

func send(ctx context.Context, kv clientv3.KV, ops []tenantOp, revs map[string]int64) ([]int64, error) {
	revisions := make([]int64, 0, len(ops))
	for _, op := range ops {
		octx, done := context.WithTimeout(ctx, 30*time.Second)
		rev, err := apply(octx, kv, op, revs)
		done()
		if err != nil {
			return nil, err
		}
		revisions = append(revisions, rev)
	}
	return revisions, nil
}

// An event is what a watch owes one write, or got: the key, the revision the write made, its type, and whether prev_kv came with it.
type event struct {
	key  string
	rev  int64
	typ  mvccpb.Event_EventType
	prev bool
}

func (e event) String() string {
	return fmt.Sprintf("%v of %s at revision %d, prev_kv %v", e.typ, e.key, e.rev, e.prev)
}

// matches is whether got is the event e owes: an update or a delete owes its prev_kv, and a create owes none.
func (e event) matches(got event) bool {
	return got.key == e.key && got.rev == e.rev && got.typ == e.typ && (got.prev || !e.prev)
}

type watches struct {
	mu  sync.Mutex
	got [][]event
	bad atomic.Pointer[string]
	wg  sync.WaitGroup
}

func newWatches() *watches { return &watches{got: make([][]event, len(resources))} }

func (w *watches) add(i int, events ...event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.got[i] = append(w.got[i], events...)
}

func watch(ctx context.Context, c *clientv3.Client, from int64) (*watches, error) {
	w := newWatches()
	var created sync.WaitGroup
	for i, r := range resources {
		ch := c.Watch(ctx, prefix(r), clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithRev(from), clientv3.WithCreatedNotify())
		created.Add(1)
		w.wg.Go(func() {
			announced := false
			for resp := range ch {
				if err := resp.Err(); err != nil {
					msg := fmt.Sprintf("the watch on %s: %v", prefix(r), err)
					w.bad.CompareAndSwap(nil, &msg)
				}
				if resp.Created && !announced {
					announced = true
					created.Done()
				}
				for _, ev := range resp.Events {
					w.add(i, event{string(ev.Kv.Key), ev.Kv.ModRevision, ev.Type, ev.PrevKv != nil})
				}
			}
			if !announced {
				created.Done()
			}
		})
	}
	done := make(chan struct{})
	go func() { created.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		return w, errors.New("the watches were not all created in 30 s")
	case <-ctx.Done():
		return w, ctx.Err()
	}
	return w, nil
}

func (w *watches) compare(want [][]event) (short []string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := range want {
		got := w.got[i]
		for j := range min(len(got), len(want[i])) {
			if !want[i][j].matches(got[j]) {
				return nil, fmt.Errorf("the watch on %s: event %d is %s, want %s", prefix(resources[i]), j, got[j], want[i][j])
			}
		}
		if len(got) > len(want[i]) {
			return nil, fmt.Errorf("the watch on %s got %d events, want %d, and the first extra is %s", prefix(resources[i]), len(got), len(want[i]), got[len(want[i])])
		}
		if len(got) < len(want[i]) {
			short = append(short, fmt.Sprintf("%s got %d of %d", resources[i], len(got), len(want[i])))
		}
	}
	return short, nil
}

func (w *watches) arrived(ctx context.Context, want [][]event, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if msg := w.bad.Load(); msg != nil {
			return fmt.Errorf("%s", *msg)
		}
		short, err := w.compare(want)
		if err != nil {
			return err
		}
		if len(short) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the watches' events do not match after %v: %s", timeout, strings.Join(short[:min(len(short), 5)], "; "))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func expected(ops []tenantOp, revisions []int64) [][]event {
	want := make([][]event, len(resources))
	for n, op := range ops {
		typ := mvccpb.Event_PUT
		if op.kind == opDelete {
			typ = mvccpb.Event_DELETE
		}
		for i, r := range resources {
			if strings.HasPrefix(op.key, prefix(r)) {
				want[i] = append(want[i], event{op.key, revisions[n], typ, op.kind != opCreate})
			}
		}
	}
	return want
}

func compactedBefore(ctx context.Context, kv clientv3.KV, key string, rev int64) error {
	_, err := kv.Get(ctx, key, clientv3.WithRev(rev-1))
	switch {
	case errors.Is(err, rpctypes.ErrCompacted):
		return nil
	case err == nil:
		return fmt.Errorf("a read at revision %d answered, though the store was compacted at %d", rev-1, rev)
	default:
		return fmt.Errorf("a read at revision %d, before the compaction at %d, answered %w, want ErrCompacted", rev-1, rev, err)
	}
}

func tenantRun(parent context.Context, _ *env, _ workload, s *server) (map[string]float64, error) {
	t := theTenant()
	m, err := newMeter(s.pid)
	if err != nil {
		return nil, err
	}
	f := map[string]float64{}
	if f["rss_empty_mib"], err = m.rss(); err != nil {
		return nil, err
	}
	c, err := s.dial()
	if err != nil {
		return nil, s.failure(err)
	}
	defer c.Close()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	revs := map[string]int64{}
	seeded, err := send(ctx, c, t.seed, revs)
	if err != nil {
		return nil, s.failure(err)
	}
	if f["rss_load_mib"], err = m.rss(); err != nil {
		return nil, err
	}

	w, err := watch(ctx, c, seeded[len(seeded)-1]+1)
	if err != nil {
		return nil, s.failure(err)
	}
	before, err := m.cpu()
	if err != nil {
		return nil, err
	}
	written, err := send(ctx, c, t.ops, revs)
	if err != nil {
		return nil, s.failure(err)
	}
	after, err := m.cpu()
	if err != nil {
		return nil, err
	}
	f["writes_cpu_s"] = after - before
	want := expected(t.ops, written)
	if err := w.arrived(ctx, want, 30*time.Second); err != nil {
		return nil, s.failure(err)
	}
	if f["rss_writes_mib"], err = m.rss(); err != nil {
		return nil, err
	}

	cctx, done := context.WithTimeout(ctx, time.Minute)
	rev := written[len(written)-1]
	if _, err = c.Compact(cctx, rev); err != nil {
		done()
		return nil, s.failure(fmt.Errorf("compact: %w", err))
	}
	err = compactedBefore(cctx, c, t.seed[0].key, rev)
	done()
	if err != nil {
		return nil, s.failure(err)
	}
	select {
	case <-time.After(tenantRest):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if f["rss_compact_mib"], err = m.rss(); err != nil {
		return nil, err
	}
	if err := w.arrived(ctx, want, time.Second); err != nil {
		return nil, s.failure(err)
	}
	cancel()
	w.wg.Wait()
	if s.journal {
		counts, err := journalRequests(parent, s.admin)
		if err != nil {
			return nil, s.failure(err)
		}
		for op, n := range counts {
			f["journal_"+op] = n
		}
	}
	return f, s.alive()
}
