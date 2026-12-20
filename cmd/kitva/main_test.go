package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/google/pprof/profile"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/remote"
)

var quiet = slog.New(slog.DiscardHandler)

type picker struct{ drawn map[int]bool }

var ports = picker{drawn: map[int]bool{}}

func (p *picker) addr(t *testing.T) string {
	t.Helper()
	for range 1000 {
		port := 20000 + rand.IntN(32768-20000)
		if p.drawn[port] {
			continue
		}
		p.drawn[port] = true
		l, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			continue
		}
		l.Close()
		return l.Addr().String()
	}
	t.Fatal("no free port below 32768")
	return ""
}

func TestFreeAddrsAreNeverDrawnTwiceAndBelowTheEphemeralRanges(t *testing.T) {
	p := picker{drawn: map[int]bool{}}
	seen := map[string]bool{}
	for port := 20000; port < 32768; port += 50 {
		addr := "127.0.0.1:" + strconv.Itoa(port)
		if l, err := net.Listen("tcp", addr); err == nil {
			t.Cleanup(func() { l.Close() })
			seen[addr] = true
		}
	}
	for range 1000 {
		addr := p.addr(t)
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			t.Fatal(err)
		}
		if n, _ := strconv.Atoi(port); seen[addr] || host != "127.0.0.1" || n < 20000 || n >= 32768 {
			t.Fatalf("%s drawn, among %d ports held or drawn before", addr, len(seen))
		}
		seen[addr] = true
	}
}

func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "kitva")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "j.sock")
}

func provide(t *testing.T, socket string, j journal.Journal) {
	t.Helper()
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- remote.Serve(ctx, l, "test", "v0", func() (journal.Journal, string) { return j, "store" })
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
}

type overwriting struct{ journal.Journal }

func (o overwriting) Create(ctx context.Context, key string, data []byte) (string, error) {
	if _, tag, err := o.Get(ctx, key); err == nil {
		return o.Replace(ctx, key, data, tag)
	}
	return o.Journal.Create(ctx, key, data)
}

type running struct {
	cancel   context.CancelFunc
	finished chan struct{}
	err      error
	listen   string
	admin    string
}

func start(t *testing.T, args ...string) *running {
	t.Helper()
	return startLogging(t, quiet, args...)
}

func startLogging(t *testing.T, log *slog.Logger, args ...string) *running {
	t.Helper()
	r := &running{finished: make(chan struct{}), listen: ports.addr(t), admin: ports.addr(t)}
	var ctx context.Context
	ctx, r.cancel = context.WithCancel(context.Background())
	args = append([]string{"-listen", r.listen, "-admin", r.admin, "-lock-ttl", "600ms", "-lock-renew", "100ms"}, args...)
	go func() {
		r.err = run(ctx, log, args)
		close(r.finished)
	}()
	t.Cleanup(func() { _ = r.stop(t) })
	return r
}

func (r *running) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	return r.wait(t)
}

func (r *running) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-r.finished:
		return r.err
	case <-time.After(10 * time.Second):
		t.Fatal("run does not return")
		return nil
	}
}

func (r *running) ready() int { return r.status("/readyz") }

func (r *running) status(path string) int {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+r.admin+path, nil)
	if err != nil {
		return 0
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func (r *running) body(path string) string {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+r.admin+path, nil)
	if err != nil {
		return ""
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return string(raw)
}

func (r *running) families(t *testing.T) map[string]*dto.MetricFamily {
	t.Helper()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(r.body("/metrics")))
	if err != nil {
		t.Fatalf("/metrics does not parse: %v", err)
	}
	return families
}

func (r *running) returned() (bool, error) {
	select {
	case <-r.finished:
		return true, r.err
	default:
		return false, nil
	}
}

func eventually(t *testing.T, what string, r *running, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if ok, err := r.returned(); ok {
			t.Fatalf("run returned %v while waiting for %s", err, what)
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func writeThroughTheEtcdAPI(t *testing.T, r *running) {
	t.Helper()
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{r.listen}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.Put(ctx, "/registry/k", "v"); err != nil {
		t.Fatalf("a put: %v", err)
	}
	got, err := c.Get(ctx, "/registry/k")
	if err != nil || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "v" {
		t.Fatalf("a get: %v %v", got, err)
	}
}

func TestRunWaitsUnreadyForAProviderStartedSecondAndThenServes(t *testing.T) {
	socket := socketPath(t)
	r := start(t, "-journal", "unix://"+socket+"?prefix=t/")
	eventually(t, "an unready /readyz", r, func() bool { return r.ready() == http.StatusServiceUnavailable })
	time.Sleep(300 * time.Millisecond)
	if got := r.ready(); got != http.StatusServiceUnavailable {
		t.Fatalf("/readyz answered %d with no provider on the socket", got)
	}
	if m := r.body("/metrics"); !strings.Contains(m, "kitva_writer 0\n") || !strings.Contains(m, `kitva_journal_requests_total{op="get"} 0`) {
		t.Errorf("/metrics while the provider is missing:\n%s", m)
	}
	if got := r.status("/livez"); got != http.StatusOK {
		t.Fatalf("/livez answered %d while the journal is not open", got)
	}
	provide(t, socket, mem.New())
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
	if m := r.body("/metrics"); !strings.Contains(m, "kitva_writer 1\n") || strings.Contains(m, `kitva_journal_requests_total{op="get"} 0`) {
		t.Errorf("/metrics once the provider serves:\n%s", m)
	}
	if err := r.stop(t); err != nil {
		t.Errorf("run: %v", err)
	}
}

func counter(f *dto.MetricFamily, labels map[string]string) (float64, bool) {
	for _, m := range f.GetMetric() {
		matched := 0
		for _, l := range m.GetLabel() {
			if labels[l.GetName()] == l.GetValue() {
				matched++
			}
		}
		if matched == len(labels) {
			return m.GetCounter().GetValue(), true
		}
	}
	return 0, false
}

func TestMetricsParseAndHoldEveryNameOfTheNodeTheJournalAndTheCallsMade(t *testing.T) {
	r := start(t, "-journal", "file://"+t.TempDir()+"?prefix=t/")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{r.listen}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := c.GetStream(ctx, "/registry/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientv3.GetStreamToGetResponse(stream); err != nil {
		t.Fatalf("a streamed range: %v", err)
	}
	if w := <-c.Watch(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithCreatedNotify()); !w.Created {
		t.Fatalf("a watch: %v", w.Err())
	}
	families := r.families(t)
	for _, name := range []string{
		"go_goroutines", "process_resident_memory_bytes",
		"kitva_writer", "kitva_revision", "kitva_keys", "kitva_live_bytes", "kitva_quota_bytes", "kitva_history_bytes", "kitva_leases", "kitva_checkpoints_total", "kitva_log_index", "kitva_term",
		"kitva_journal_requests_total", "kitva_journal_seconds", "kitva_journal_failed_total",
		"grpc_server_started_total", "grpc_server_handled_total",
	} {
		if families[name] == nil {
			t.Errorf("/metrics holds no %s", name)
		}
	}
	if families["kitva_resident_kib"] != nil {
		t.Error("/metrics still holds kitva_resident_kib")
	}
	if families["grpc_server_handling_seconds"] != nil {
		t.Error("/metrics holds gRPC handling times, which etcd keeps for --metrics=extensive")
	}
	for _, method := range []string{"Put", "Range"} {
		if n, ok := counter(families["grpc_server_handled_total"], map[string]string{"grpc_method": method, "grpc_code": "OK"}); !ok || n != 1 {
			t.Errorf("grpc_server_handled_total{grpc_method=%q,grpc_code=\"OK\"} is %v, want 1", method, n)
		}
	}
	if n, ok := counter(families["grpc_server_handled_total"], map[string]string{"grpc_method": "Txn", "grpc_code": "OK"}); !ok || n != 0 {
		t.Errorf("grpc_server_handled_total for a call not made is %v, want 0", n)
	}
	rangeStream := map[string]string{"grpc_type": "server_stream", "grpc_service": "etcdserverpb.KV", "grpc_method": "RangeStream"}
	if n, ok := counter(families["grpc_server_started_total"], rangeStream); !ok || n != 1 {
		t.Errorf("grpc_server_started_total%v is %v, want 1", rangeStream, n)
	}
	rangeStream["grpc_code"] = "OK"
	if n, ok := counter(families["grpc_server_handled_total"], rangeStream); !ok || n != 1 {
		t.Errorf("grpc_server_handled_total%v is %v, want 1", rangeStream, n)
	}
	watch := map[string]string{"grpc_type": "bidi_stream", "grpc_service": "etcdserverpb.Watch", "grpc_method": "Watch"}
	if n, ok := counter(families["grpc_server_started_total"], watch); !ok || n != 1 {
		t.Errorf("grpc_server_started_total%v is %v, want 1", watch, n)
	}
	for _, m := range families["kitva_journal_seconds"].GetMetric() {
		op := m.GetLabel()[0].GetValue()
		if h := m.GetHistogram(); op == "append" && (h.GetSampleCount() == 0 || h.GetSampleSum() <= 0) {
			t.Errorf("kitva_journal_seconds for append has %d requests and %v seconds", h.GetSampleCount(), h.GetSampleSum())
		}
	}
}

func gauge(t *testing.T, f map[string]*dto.MetricFamily, name string) float64 {
	t.Helper()
	if f[name] == nil || len(f[name].GetMetric()) != 1 {
		t.Fatalf("/metrics holds no single %s", name)
	}
	return f[name].GetMetric()[0].GetGauge().GetValue()
}

func TestTheNodesGaugesHoldTheNodesOwnValues(t *testing.T) {
	r := start(t, "-journal", "file://"+t.TempDir()+"?prefix=t/", "-quota-bytes", "1000000")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{r.listen}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for range 2 {
		if _, err := c.Grant(ctx, 600); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []string{"/registry/a", "/registry/b", "/registry/c", "/registry/d", "/registry/a"} {
		if _, err := c.Put(ctx, k, "value"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Delete(ctx, "/registry/d"); err != nil {
		t.Fatal(err)
	}
	st, err := c.Status(ctx, r.listen)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := c.Get(ctx, "\x00", clientv3.WithFromKey(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	leases, err := c.Leases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if weight := int64(3*(len("/registry/a")+len("value")+256) + 2*256); st.DbSize != weight || st.DbSizeInUse != weight || st.DbSizeQuota != 1000000 {
		t.Fatalf("Status answers a size of %d, %d in use and a quota of %d, want %d, %d and 1000000", st.DbSize, st.DbSizeInUse, st.DbSizeQuota, weight, weight)
	}
	want := map[string]float64{
		"kitva_revision":      float64(st.Header.Revision),
		"kitva_keys":          float64(keys.Count),
		"kitva_live_bytes":    float64(st.DbSize),
		"kitva_quota_bytes":   1000000,
		"kitva_history_bytes": float64(2*(len("/registry/a")+len("value")+256) + len("/registry/d") + 256),
		"kitva_leases":        float64(len(leases.Leases)),
		"kitva_term":          float64(st.RaftTerm),
		"kitva_log_index":     float64(st.RaftIndex),
	}
	if distinct := slices.Compact(slices.Sorted(maps.Values(want))); len(distinct) != len(want) {
		t.Fatalf("the node's values %v are not all different, so a gauge that reports another's would pass", want)
	}
	f := r.families(t)
	for name, v := range want {
		if got := gauge(t, f, name); got != v {
			t.Errorf("%s is %v, want %v", name, got, v)
		}
	}
}

func TestTheQuotaIsAThirdOfTheContainersMemoryAndAtMost2GiB(t *testing.T) {
	for _, c := range []struct{ memory, want int64 }{{512 << 20, 178956970}, {0, 2 << 30}, {9 << 30, 2 << 30}} {
		l := &logged{}
		if got := quotaFor(t.Context(), slog.New(slog.NewTextHandler(l, nil)), false, 0, c.memory); got != c.want || l.text() != "" {
			t.Errorf("with %d bytes of memory the quota is %d and %q is logged, want %d and nothing", c.memory, got, l.text(), c.want)
		}
	}
}

func TestAQuotaGivenAboveAThirdOfTheMemoryOrNoneIsTakenWithAWarning(t *testing.T) {
	for _, c := range []struct {
		quota, memory int64
		warns         bool
	}{
		{200 << 20, 512 << 20, true},
		{0, 512 << 20, true},
		{(512 << 20) / 3, 512 << 20, false},
		{100 << 20, 512 << 20, false},
		{0, 0, false},
		{8 << 30, 0, false},
	} {
		l := &logged{}
		got := quotaFor(t.Context(), slog.New(slog.NewTextHandler(l, nil)), true, c.quota, c.memory)
		want := fmt.Sprintf("level=WARN msg=\"the quota is above a third of the container's memory\" quota=%d memory=%d\n", c.quota, c.memory)
		if !c.warns {
			want = ""
		}
		if got != c.quota || !strings.HasSuffix(l.text(), want) || len(l.lines) > 1 || (want == "") != (l.text() == "") {
			t.Errorf("a quota of %d given with %d bytes of memory is taken as %d and logs %q, want it taken and %q", c.quota, c.memory, got, l.text(), want)
		}
	}
}

func TestAQuotaGivenAs0IsNoneAndOneNotGivenIsTheDefault(t *testing.T) {
	limit := containerMemory(t.Context(), quiet, memlimit.FromCgroup)
	byDefault := int64(2 << 30)
	if limit > 0 {
		byDefault = min(limit/3, byDefault)
	}
	for _, c := range []struct {
		args []string
		want int64
	}{
		{[]string{"-quota-bytes", "0"}, 0},
		{nil, byDefault},
	} {
		r := start(t, append([]string{"-memory"}, c.args...)...)
		eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
		if got := gauge(t, r.families(t), "kitva_quota_bytes"); got != float64(c.want) {
			t.Errorf("a node run with %q has a quota of %v, want %d", c.args, got, c.want)
		}
	}
}

func TestALimitOfTheContainerThatCannotBeReadIsLoggedAsAnError(t *testing.T) {
	for _, c := range []struct {
		limit uint64
		err   error
		want  int64
		logs  string
	}{
		{512 << 20, nil, 512 << 20, ""},
		{0, memlimit.ErrNoLimit, 0, ""},
		{0, memlimit.ErrNoCgroup, 0, ""},
		{0, memlimit.ErrCgroupsNotSupported, 0, ""},
		{0, fs.ErrPermission, 0, "level=ERROR msg=\"the container's memory limit cannot be read, so the defaults are those of no limit\" err=\"permission denied\"\n"},
	} {
		l := &logged{}
		got := containerMemory(t.Context(), slog.New(slog.NewTextHandler(l, nil)), func() (uint64, error) { return c.limit, c.err })
		if got != c.want || !strings.HasSuffix(l.text(), c.logs) || len(l.lines) > 1 || (c.logs == "") != (l.text() == "") {
			t.Errorf("a read of %d and %v gives %d and logs %q, want %d and %q", c.limit, c.err, got, l.text(), c.want, c.logs)
		}
	}
}

func TestRunEndsAtOnceWhenItsAdminPortIsTaken(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := run(ctx, quiet, []string{"-memory", "-listen", ports.addr(t), "-admin", taken.Addr().String()}); err == nil || !strings.Contains(err.Error(), "-admin") || ctx.Err() != nil {
		t.Fatalf("run with its admin port taken: %v, after its context ended: %v", err, ctx.Err() != nil)
	}
}

func TestRunSetsGosLimitTo90PercentOfTheContainersMemoryOrElseTheMachines(t *testing.T) {
	memory, err := memlimit.ApplyFallback(memlimit.FromCgroup, memlimit.FromSystem)()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOMEMLIMIT", "")
	t.Setenv("AUTOMEMLIMIT", "")
	os.Unsetenv("AUTOMEMLIMIT")
	before := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(before) })
	r := start(t, "-memory")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	if got, want := debug.SetMemoryLimit(-1), int64(float64(memory)*0.9); got != want {
		t.Errorf("Go's limit is %d bytes, want %d, 90 %% of %d", got, want, memory)
	}
}

func TestRunLeavesGosLimitAsItIsWithGOMEMLIMITInTheEnvironment(t *testing.T) {
	before := debug.SetMemoryLimit(1 << 40)
	t.Cleanup(func() { debug.SetMemoryLimit(before) })
	t.Setenv("GOMEMLIMIT", "1TiB")
	r := start(t, "-memory")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	if got := debug.SetMemoryLimit(-1); got != 1<<40 {
		t.Errorf("with GOMEMLIMIT=1TiB Go's limit is %d bytes, want %d", got, int64(1<<40))
	}
}

func TestRunWarnsOnceWhenGosLimitCannotBeSetAndServes(t *testing.T) {
	before := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(before) })
	t.Setenv("GOMEMLIMIT", "")
	t.Setenv("AUTOMEMLIMIT", "abc")
	var lines logged
	r := startLogging(t, slog.New(slog.NewTextHandler(&lines, nil)), "-memory")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
	var said []string
	for _, l := range strings.SplitAfter(lines.text(), "\n") {
		if strings.Contains(l, "AUTOMEMLIMIT") {
			said = append(said, l)
		}
	}
	if len(said) != 1 || !strings.Contains(said[0], `level=WARN msg="Go's memory limit is not set" err="cannot parse AUTOMEMLIMIT: abc"`) {
		t.Errorf("with AUTOMEMLIMIT=abc run logged %q, want one warning that Go's memory limit is not set", said)
	}
}

func TestRunHasGoCollectOnceTheHeapHasGrownBy75Percent(t *testing.T) {
	before := debug.SetGCPercent(100)
	t.Cleanup(func() { debug.SetGCPercent(before) })
	t.Setenv("GOGC", "")
	r := start(t, "-memory")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	if got := gauge(t, r.families(t), "go_gc_gogc_percent"); got != 75 {
		t.Errorf("Go collects at %v %% of growth, want 75", got)
	}
}

func TestRunLeavesGosCollectionAsItIsWithGOGCInTheEnvironment(t *testing.T) {
	before := debug.SetGCPercent(150)
	t.Cleanup(func() { debug.SetGCPercent(before) })
	t.Setenv("GOGC", "150")
	r := start(t, "-memory")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	if got := gauge(t, r.families(t), "go_gc_gogc_percent"); got != 150 {
		t.Errorf("with GOGC=150 Go collects at %v %% of growth, want 150", got)
	}
}

func TestAStandbyAnswersLivezButNotReadyzAndIsNotTheWriter(t *testing.T) {
	where := "file://" + t.TempDir() + "?prefix=t/"
	held := []string{"-journal", where, "-lock-ttl", "10s", "-lock-renew", "1s"}
	first := start(t, held...)
	eventually(t, "a ready /readyz", first, func() bool { return first.ready() == http.StatusOK })
	standby := start(t, held...)
	eventually(t, "a standby that reads its state", standby, func() bool { return standby.families(t)["kitva_revision"] != nil })
	if got := standby.status("/livez"); got != http.StatusOK {
		t.Errorf("/livez of a standby answered %d", got)
	}
	if got := standby.ready(); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz of a standby answered %d", got)
	}
	if got := gauge(t, standby.families(t), "kitva_writer"); got != 0 {
		t.Errorf("kitva_writer of a standby is %v", got)
	}
	if got := gauge(t, first.families(t), "kitva_writer"); got != 1 {
		t.Errorf("kitva_writer of the writer is %v", got)
	}
}

func TestRunStoppedWhileItWaitsForItsJournalReturnsNil(t *testing.T) {
	r := start(t, "-journal", "unix://"+socketPath(t))
	eventually(t, "an unready /readyz", r, func() bool { return r.ready() == http.StatusServiceUnavailable })
	if err := r.stop(t); err != nil {
		t.Errorf("run, stopped while it waits for its journal: %v", err)
	}
}

func TestRunWaitsForADirectoryThatDoesNotExistYet(t *testing.T) {
	root := filepath.Join(t.TempDir(), "journal")
	r := start(t, "-journal", "file://"+root+"?prefix=t/")
	eventually(t, "an unready /readyz", r, func() bool { return r.ready() == http.StatusServiceUnavailable })
	time.Sleep(300 * time.Millisecond)
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
}

func TestRunReturnsWhenTheServerOnTheSocketDoesNotServeTheJournal(t *testing.T) {
	socket := socketPath(t)
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	go func() { _ = g.Serve(l) }()
	t.Cleanup(g.Stop)
	if err := start(t, "-journal", "unix://"+socket).wait(t); !errors.Is(err, remote.ErrUnimplemented) {
		t.Errorf("run: %v, want remote.ErrUnimplemented", err)
	}
}

func TestRunReturnsABrokenRuleOfAJournalBehindAProvider(t *testing.T) {
	socket := socketPath(t)
	provide(t, socket, overwriting{mem.New()})
	if err := start(t, "-journal", "unix://"+socket).wait(t); !errors.Is(err, ledger.ErrBrokenRule) {
		t.Errorf("run: %v, want ledger.ErrBrokenRule", err)
	}
}

type logged struct {
	mu    sync.Mutex
	lines []string
}

func (l *logged) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, string(p))
	return len(p), nil
}

func (l *logged) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "")
}

func TestRunRefusesAURLItCannotParseBeforeServingAnything(t *testing.T) {
	for _, args := range [][]string{
		{"-journal", "s3://tenants/t1/"},
		{"-journal", "dynamodb://kitva"},
		{"-journal", "s3://tenants?prefix=t1"},
		{},
	} {
		held, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		if err := run(t.Context(), quiet, append([]string{"-listen", ports.addr(t), "-admin", held.Addr().String()}, args...)); err == nil || strings.Contains(err.Error(), "-admin") {
			t.Errorf("run %v: %v, want the URL refused before the admin address is bound", args, err)
		}
		held.Close()
	}
}

func TestRunRefusesTimesOfTheLockThatDoNotFit(t *testing.T) {
	for _, c := range []struct {
		ttl, renew string
		fits       bool
	}{
		{"6s", "2s", true},
		{"6s", "2.5s", true},
		{"6s", "2.500000001s", false},
		{"6s", "0s", false},
		{"6s", "-2s", false},
		{"0s", "2s", false},
		{"0s", "0s", false},
		{"-6s", "2s", false},
		{"-6s", "-2s", false},
	} {
		err := run(t.Context(), quiet, []string{"-lock-ttl", c.ttl, "-lock-renew", c.renew})
		if err == nil {
			t.Fatal("run with no journal answered nil")
		}
		if refused := strings.Contains(err.Error(), "-lock-renew "+c.renew+" with -lock-ttl "+c.ttl); refused == c.fits {
			t.Errorf("run with a validity of %s and a period of %s answered %q", c.ttl, c.renew, err)
		}
	}
}

func TestRunRefusesToAdvertiseWhatNoNodeCanAsk(t *testing.T) {
	for _, c := range []struct {
		address string
		valid   bool
	}{
		{"10.0.0.1:9090", true},
		{"[fd00::1]:9090", true},
		{"kitva-0.kitva:9090", true},
		{":9090", false},
		{"10.0.0.1", false},
		{"10.0.0.1:", false},
		{"10.0.0.1:0", false},
		{"10.0.0.1:65536", false},
		{"10.0.0.1:http", false},
		{"fd00::1:9090", false},
		{"http://10.0.0.1:9090", false},
		{"10.0.0.1:9090/alive", false},
		{"kitva/0:9090", false},
	} {
		err := run(t.Context(), quiet, []string{"-advertise", c.address})
		if err == nil {
			t.Fatal("run with no journal answered nil")
		}
		if refused := strings.Contains(err.Error(), "-advertise"); refused == c.valid {
			t.Errorf("run with -advertise %s answered %q", c.address, err)
		}
	}
	if err := run(t.Context(), quiet, []string{"-memory", "-advertise", "10.0.0.1:9090"}); err == nil || !strings.Contains(err.Error(), "-advertise with -memory") {
		t.Errorf("run with -memory and -advertise answered %v", err)
	}
}

func TestTheLockCarriesTheAdvertisedAddressAndAliveNamesItsHolder(t *testing.T) {
	socket, j := socketPath(t), mem.New()
	provide(t, socket, j)
	r := start(t, "-journal", "unix://"+socket+"?prefix=t/", "-advertise", "kitva-0.kitva:9090")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	data, _, err := j.Get(t.Context(), "t/lock")
	if err != nil {
		t.Fatal(err)
	}
	var lock struct{ Holder, Address string }
	if err := json.Unmarshal(data, &lock); err != nil || lock.Address != "kitva-0.kitva:9090" {
		t.Errorf("the lock is %s: %v", data, err)
	}
	var sign ledger.Sign
	if err := json.Unmarshal([]byte(r.body("/alive")), &sign); err != nil || sign != (ledger.Sign{Holder: lock.Holder, Term: 1, End: 1}) {
		t.Errorf("/alive answered %v, %v, where the lock is %s", sign, err, data)
	}
}

func TestRunWithMemoryServesAtOnceAndKeepsNoJournal(t *testing.T) {
	r := start(t, "-memory")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
}

func TestPprofIsServedOnTheAdminPortOnlyWithTheFlag(t *testing.T) {
	without := start(t, "-memory")
	eventually(t, "a ready /readyz", without, func() bool { return without.ready() == http.StatusOK })
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/profile", "/debug/pprof/cmdline"} {
		if got := without.status(path); got != http.StatusNotFound {
			t.Errorf("%s answered %d without -pprof", path, got)
		}
	}

	with := start(t, "-memory", "-pprof")
	eventually(t, "a ready /readyz", with, func() bool { return with.ready() == http.StatusOK })
	heap, err := profile.ParseData([]byte(with.body("/debug/pprof/heap")))
	if err != nil {
		t.Fatalf("the heap profile does not parse: %v", err)
	}
	if got := heap.SampleType; len(got) == 0 || got[len(got)-1].Type != "inuse_space" {
		t.Errorf("the heap profile has the sample types %v, want it to end in inuse_space", got)
	}
	if index := with.body("/debug/pprof/"); !strings.Contains(index, "goroutine") {
		t.Errorf("/debug/pprof/ lists no goroutine profile:\n%s", index)
	}
}

func TestForkTakesAServedPrefixOfOneJournalIntoAnotherWithAnEmptyPrefix(t *testing.T) {
	socket := socketPath(t)
	provide(t, socket, mem.New())
	from, to := "unix://"+socket+"?prefix=t1/", "file://"+t.TempDir()
	r := start(t, "-journal", from)
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
	var out bytes.Buffer
	if err := fork(t.Context(), quiet, &out, []string{"-from", from, "-to", to}); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); got != "revision 2 with 1 keys, at index 2\n" {
		t.Errorf("the fork printed %q", got)
	}
	x := start(t, "-journal", to)
	eventually(t, "a ready /readyz of the fork", x, func() bool { return x.ready() == http.StatusOK })
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{x.listen}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if got, err := c.Get(ctx, "/registry/k"); err != nil || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "v" || got.Header.Revision != 2 {
		t.Errorf("the fork serves %v, %v", got, err)
	}
	if err := fork(t.Context(), quiet, &out, []string{"-from", from, "-to", to}); err == nil || !strings.Contains(err.Error(), "fork into another prefix") {
		t.Errorf("a second fork into the same prefix answered %v", err)
	}
}

func TestForkRefusesAJournalInMemoryOnEitherSide(t *testing.T) {
	dir := "file://" + t.TempDir() + "?prefix=t/"
	for flag, args := range map[string][]string{"-from": {"-from", "mem://", "-to", dir}, "-to": {"-from", dir, "-to", "mem://"}} {
		if err := fork(t.Context(), quiet, io.Discard, args); err == nil || !strings.Contains(err.Error(), flag+": mem:// is refused") {
			t.Errorf("fork with a %s in memory answered %v", flag, err)
		}
	}
}

func TestForkTakesGosMemoryLimitAsRunDoes(t *testing.T) {
	was := debug.SetMemoryLimit(math.MaxInt64)
	percent := debug.SetGCPercent(100)
	defer func() {
		debug.SetMemoryLimit(was)
		debug.SetGCPercent(percent)
	}()
	dir := t.TempDir()
	if err := fork(t.Context(), quiet, io.Discard, []string{"-from", "file://" + dir + "?prefix=a/", "-to", "file://" + dir + "?prefix=b/"}); err == nil || !strings.Contains(err.Error(), "has no lock") {
		t.Fatalf("a fork of a prefix no node served answered %v", err)
	}
	if limit, percent := debug.SetMemoryLimit(-1), debug.SetGCPercent(100); limit == math.MaxInt64 || percent != 75 {
		t.Errorf("the fork ran with a memory limit of %d and the collector at %d", limit, percent)
	}
}

func TestForkRefusesRootAsTheWriterIntoADirectoryThatIsAnotherUsers(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("only root may give a directory away")
	}
	const owner = 1000
	source, anothers := t.TempDir(), t.TempDir()
	served := filepath.Join(anothers, "served")
	if err := errors.Join(os.Chown(anothers, owner, owner), os.Mkdir(served, 0o755)); err != nil {
		t.Fatal(err)
	}
	for to, refused := range map[string]bool{
		"file://" + anothers:                         true,
		"file://" + anothers + "?prefix=x/y/":        true,
		"file://" + anothers + "?prefix=served/":     false,
		"file://" + anothers + "?prefix=served/x/y/": false,
	} {
		err := fork(t.Context(), quiet, io.Discard, []string{"-from", "file://" + source + "?prefix=t/", "-to", to})
		if says := fmt.Sprintf("%s belongs to the user %d", anothers, owner); err == nil || strings.Contains(err.Error(), says) != refused {
			t.Errorf("a fork of root into %s answered %v", to, err)
		}
		if _, err := os.Stat(filepath.Join(source, ".tmp")); refused == (err == nil) {
			t.Errorf("a fork of root into %s left %v of its source's .tmp/", to, err)
		}
		if err := errors.Join(os.RemoveAll(filepath.Join(source, ".tmp")), os.RemoveAll(filepath.Join(anothers, ".tmp"))); err != nil {
			t.Fatal(err)
		}
	}
}

func TestJournalTestPassesOnADirectory(t *testing.T) {
	var out bytes.Buffer
	err := journalCommand(t.Context(), quiet, &out, []string{"test", "-journal", "file://" + t.TempDir() + "?prefix=ci/"})
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "ok    outcomes\n") || strings.Contains(out.String(), "FAIL") {
		t.Errorf("output:\n%s", out.String())
	}
}

func TestJournalTestPassesOnTwoProvidersOfOneStore(t *testing.T) {
	store := mem.New()
	a, b := socketPath(t), socketPath(t)
	provide(t, a, store)
	provide(t, b, store)
	var out bytes.Buffer
	err := journalCommand(t.Context(), quiet, &out, []string{"test", "-journal", "unix://" + a + "?prefix=ci/", "-journal", "unix://" + b + "?prefix=ci/"})
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	for _, socket := range []string{a, b} {
		if !strings.Contains(out.String(), "ok    another-store on "+socket+"\n") {
			t.Errorf("no check of the store's identity on %s:\n%s", socket, out.String())
		}
	}
}

func TestJournalTestReportsWhatAProviderThatBreaksARuleFails(t *testing.T) {
	socket := socketPath(t)
	provide(t, socket, overwriting{mem.New()})
	var out bytes.Buffer
	err := journalCommand(t.Context(), quiet, &out, []string{"test", "-journal", "unix://" + socket})
	if err == nil {
		t.Fatalf("journal test answered nil\n%s", out.String())
	}
	if !strings.Contains(out.String(), "FAIL  create-race\n      rules 9 and 12: ") {
		t.Errorf("the second create that is accepted is not reported:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "ok    another-store on "+socket+"\n") {
		t.Errorf("the check of the store's identity is not reported:\n%s", out.String())
	}
}

func TestJournalTestRefusesWhatItCannotRun(t *testing.T) {
	dir := t.TempDir()
	for _, c := range []struct {
		args []string
		why  string
	}{
		{nil, "usage"},
		{[]string{"run"}, "usage"},
		{[]string{"test"}, "once or twice"},
		{[]string{"test", "-journal", "mem://"}, "mem:// is refused"},
		{[]string{"test", "-journal", "file://" + dir, "-journal", "mem://"}, "mem:// is refused"},
		{[]string{"test", "-journal", "file://" + dir + "?prefix=a/", "-journal", "file://" + dir + "?prefix=b/"}, "needs one"},
		{[]string{"test", "-journal", "file://" + dir, "-journal", "file://" + dir, "-journal", "file://" + dir}, "once or twice"},
		{[]string{"test", "-journal", "s3://tenants/t1/"}, "a path"},
	} {
		var out bytes.Buffer
		err := journalCommand(t.Context(), quiet, &out, c.args)
		if err == nil || !strings.Contains(err.Error(), c.why) {
			t.Errorf("journal %v: %v, want a refusal for %q\n%s", c.args, err, c.why, out.String())
		}
	}
}

type counting struct {
	journal.Journal
	calls atomic.Int64
}

func (c *counting) Create(ctx context.Context, key string, data []byte) (string, error) {
	c.calls.Add(1)
	return c.Journal.Create(ctx, key, data)
}

func TestJournalTestGivesEachOfTwoURLsItsOwnClient(t *testing.T) {
	store := mem.New()
	a, b := &counting{Journal: store}, &counting{Journal: store}
	first, second := socketPath(t), socketPath(t)
	provide(t, first, a)
	provide(t, second, b)
	var out bytes.Buffer
	args := []string{"test", "-journal", "unix://" + first, "-journal", "unix://" + second}
	if err := journalCommand(t.Context(), quiet, &out, args); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if a.calls.Load() < 100 || b.calls.Load() < 100 {
		t.Errorf("the kit sent %d creates through the first provider and %d through the second", a.calls.Load(), b.calls.Load())
	}
}

type recorder struct {
	slog.Handler
	pauses *[]time.Duration
}

func (recorder) Enabled(context.Context, slog.Level) bool { return true }

func (r recorder) Handle(_ context.Context, rec slog.Record) error {
	rec.Attrs(func(a slog.Attr) bool {
		if a.Key == "again after" {
			*r.pauses = append(*r.pauses, a.Value.Duration())
		}
		return true
	})
	return nil
}

func TestAgainPausesFromAHundredMillisecondsDoublingToTwoSecondsAndLogsEachTry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var pauses []time.Duration
		log := slog.New(recorder{Handler: slog.DiscardHandler, pauses: &pauses})
		tries := 0
		err := again(t.Context(), log, 8, func() error {
			tries++
			return errors.New("not known")
		})
		if err == nil || tries != 8 {
			t.Fatalf("again: %v after %d tries, want an error after 8", err, tries)
		}
		want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond, 2 * time.Second, 2 * time.Second}
		if !slices.Equal(pauses, want) {
			t.Errorf("pauses %v, want %v", pauses, want)
		}
	})
}

func TestAgainWithNoLimitGoesOnUntilItSucceedsOrIsCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tries := 0
		if err := again(t.Context(), quiet, 0, func() error {
			if tries++; tries < 50 {
				return errors.New("not known")
			}
			return nil
		}); err != nil || tries != 50 {
			t.Fatalf("again: %v after %d tries", err, tries)
		}
		ctx, cancel := context.WithCancel(t.Context())
		tries = 0
		err := again(ctx, quiet, 0, func() error {
			if tries++; tries == 5 {
				cancel()
			}
			return errors.New("not known")
		})
		if err == nil || tries != 5 {
			t.Fatalf("again: %v after %d tries, want an error at the cancellation", err, tries)
		}
	})
}

func TestAgainStopsAtOnceOnAnErrorNoWaitMends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, permanent := range []error{ledger.ErrBrokenRule, remote.ErrUnimplemented, remote.ErrNoStore} {
			tries := 0
			err := again(t.Context(), quiet, 5, func() error {
				tries++
				return fmt.Errorf("probe: %w", permanent)
			})
			if !errors.Is(err, permanent) || tries != 1 {
				t.Errorf("%v: again answered %v after %d tries", permanent, err, tries)
			}
		}
	})
}

func TestForkAndJournalTestOpenTheJournalThreeTimesAtMost(t *testing.T) {
	socket := socketPath(t)
	var lines logged
	log := slog.New(slog.NewTextHandler(&lines, nil))
	if err := fork(t.Context(), log, io.Discard, []string{"-from", "unix://" + socket + "?prefix=a/", "-to", "unix://" + socket + "?prefix=b/"}); err == nil {
		t.Fatal("fork of a journal nobody serves answered nil")
	}
	if got := strings.Count(lines.text(), "the journal is not ready"); got != 2 {
		t.Errorf("fork logged %d failed tries before it gave up, want 2:\n%s", got, lines.text())
	}
	var testLines logged
	var out bytes.Buffer
	if err := journalCommand(t.Context(), slog.New(slog.NewTextHandler(&testLines, nil)), &out, []string{"test", "-journal", "unix://" + socket}); err == nil {
		t.Fatal("journal test of a journal nobody serves answered nil")
	}
	if got := strings.Count(testLines.text(), "the journal is not ready"); got != 2 {
		t.Errorf("journal test logged %d failed tries before it gave up, want 2:\n%s", got, testLines.text())
	}
}
