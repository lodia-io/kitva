package bench

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type env struct {
	bins  binaries
	cfg   config
	dir   string
	logf  func(format string, args ...any)
	begin func(ctx context.Context, key string, k kind) (*server, error)
}

type figure struct {
	Name, Label, Unit string
}

type serverSpec struct {
	Key, Label string
	Kind       kind
}

type workload struct {
	Name    string
	Servers []serverSpec
	Figures []figure
	Loads   []loadSpec
	Run     func(ctx context.Context, e *env, w workload, s *server) (map[string]float64, error)
	// Count is set when the bounds count requests, where one is a fault: one round decides, and a broken bound is not measured again.
	Count bool
}

// plan returns the rounds the workload runs and whether a broken bound is measured again.
func (w workload) plan(cfg config) (rounds int, again bool) {
	if w.Count {
		return 1, false
	}
	return cfg.rounds, true
}

func newEnv(cfg config, bins binaries) (*env, error) {
	dir, err := os.MkdirTemp(cfg.dir, "kitva-bench-")
	if err != nil {
		return nil, err
	}
	e := &env{bins: bins, cfg: cfg, dir: dir}
	e.begin = func(ctx context.Context, key string, k kind) (*server, error) { return start(ctx, bins, dir, key, k) }
	return e, nil
}

func (w workload) keys() []string {
	keys := make([]string, len(w.Servers))
	for i, s := range w.Servers {
		keys[i] = s.Key
	}
	return keys
}

func (w workload) spec(key string) serverSpec {
	return w.Servers[slices.IndexFunc(w.Servers, func(s serverSpec) bool { return s.Key == key })]
}

var (
	memory  = serverSpec{"kitva-memory", "Kitva -memory", kitvaMemory}
	mem     = serverSpec{"kitva-mem", "Kitva mem://", kitvaMem}
	file    = serverSpec{"kitva-file", "Kitva file://", kitvaFile}
	noFsync = serverSpec{"etcd", "etcd, no fsync", etcdNoFsync}
	fsync   = serverSpec{"etcd", "etcd", etcdFsync}
)

const (
	putsFromOne  = 10000
	putsFromMany = 50000
	getsFromOne  = 10000
	getsFromMany = 100000
	diskPutsOne  = 2000
	diskPutsMany = 20000
	restPuts     = 2000
	crowdClients = 1000
	crowdConns   = 100
	crowdPuts    = 100000
	crowdGets    = 200000
	getKey       = "bench-get"
)

func workloadNames(nightly bool) []string {
	names := []string{"software", "disk", "tenant", "rest"}
	if nightly {
		names = append(names, "crowd")
	}
	return names
}

func workloads() []workload {
	return []workload{
		{
			Name:    "software",
			Servers: []serverSpec{memory, mem, noFsync},
			Figures: []figure{
				{"put1_rps", "puts a second, 1 client", "/s"}, {"put1_cpu_us", "server CPU a put, 1 client", "µs"},
				{"put32_rps", "puts a second, 32 clients", "/s"}, {"put32_cpu_us", "server CPU a put, 32 clients", "µs"},
				{"get1_rps", "gets a second, 1 client", "/s"}, {"get1_cpu_us", "server CPU a get, 1 client", "µs"},
				{"get32_rps", "gets a second, 32 clients", "/s"}, {"get32_cpu_us", "server CPU a get, 32 clients", "µs"},
			},
			Loads: []loadSpec{{"put1", false, 1, 1, putsFromOne}, {"put32", false, 32, 32, putsFromMany}, {"get1", true, 1, 1, getsFromOne}, {"get32", true, 32, 32, getsFromMany}},
			Run:   loadsRun,
		},
		{
			Name:    "disk",
			Servers: []serverSpec{file, fsync},
			Figures: []figure{
				{"put1_rps", "puts a second, 1 client", "/s"}, {"put1_cpu_us", "server CPU a put, 1 client", "µs"},
				{"put32_rps", "puts a second, 32 clients", "/s"}, {"put32_cpu_us", "server CPU a put, 32 clients", "µs"},
			},
			Loads: []loadSpec{{"put1", false, 1, 1, diskPutsOne}, {"put32", false, 32, 32, diskPutsMany}},
			Run:   loadsRun,
		},
		{
			Name:    "tenant",
			Servers: []serverSpec{memory, file, fsync},
			Figures: []figure{
				{"rss_empty_mib", "resident memory, empty", "MiB"}, {"rss_load_mib", "resident memory, after the keys", "MiB"},
				{"rss_writes_mib", "resident memory, after the writes", "MiB"}, {"rss_compact_mib", "resident memory, 10 s after the compaction", "MiB"},
				{"writes_cpu_s", "server CPU for the writes", "s"},
				{"journal_get", "journal requests, get", ""}, {"journal_create", "journal requests, create", ""}, {"journal_replace", "journal requests, replace", ""},
				{"journal_list", "journal requests, list", ""}, {"journal_delete", "journal requests, delete", ""}, {"journal_append", "journal requests, append", ""},
				{"journal_read", "journal requests, read", ""}, {"journal_trim", "journal requests, trim", ""},
			},
			Run: tenantRun,
		},
		{
			Name:    "rest",
			Servers: []serverSpec{mem},
			Figures: []figure{
				{"puts", "puts before the rest", ""}, {"appends", "appends after them", ""},
				{"other_requests", "journal requests but gets while it rests", ""}, {"gets", "gets while it rests", ""}, {"gets_allowed", "gets allowed: one every -lock-renew and two over", ""},
			},
			Loads: []loadSpec{{"puts", false, 1, 1, restPuts}},
			Run:   restRun,
			Count: true,
		},
		{
			Name:    "crowd",
			Servers: []serverSpec{mem, noFsync},
			Figures: []figure{
				{"put_rps", "puts a second, 1,000 clients", "/s"}, {"put_cpu_us", "server CPU a put", "µs"},
				{"get_rps", "gets a second, 1,000 clients", "/s"}, {"get_cpu_us", "server CPU a get", "µs"},
			},
			Loads: []loadSpec{{"put", false, crowdClients, crowdConns, crowdPuts}, {"get", true, crowdClients, crowdConns, crowdGets}},
			Run:   loadsRun,
		},
	}
}

func readGetKey(ctx context.Context, kv clientv3.KV) error {
	resp, err := kv.Get(ctx, getKey)
	if err != nil {
		return err
	}
	if len(resp.Kvs) != 1 {
		return fmt.Errorf("the key %s has %d values after the gets, want 1", getKey, len(resp.Kvs))
	}
	if n := len(resp.Kvs[0].Value); n != valueBytes {
		return fmt.Errorf("the key %s holds %d bytes after the gets, want %d", getKey, n, valueBytes)
	}
	return nil
}

func checkGetKey(ctx context.Context, s *server) error {
	c, err := s.dial()
	if err != nil {
		return s.failure(err)
	}
	defer c.Close()
	if err := readGetKey(ctx, c); err != nil {
		return s.failure(err)
	}
	return nil
}

func seedGetKey(ctx context.Context, s *server) error {
	c, err := s.dial()
	if err != nil {
		return s.failure(err)
	}
	defer c.Close()
	_, err = c.Put(ctx, getKey, string(make([]byte, valueBytes)))
	if err != nil {
		return s.failure(err)
	}
	return nil
}

func (e *env) loads(ctx context.Context, s *server, f map[string]float64, l loadSpec) error {
	m, err := newMeter(s.pid)
	if err != nil {
		return err
	}
	rps, cpu, err := e.load(ctx, s, m, l.total, l.args(s))
	if err != nil {
		return err
	}
	f[l.name+"_rps"], f[l.name+"_cpu_us"] = rps, cpu
	return nil
}

func loadsRun(ctx context.Context, e *env, w workload, s *server) (map[string]float64, error) {
	f := map[string]float64{}
	seeded := false
	for _, l := range w.Loads {
		if l.get && !seeded {
			if err := seedGetKey(ctx, s); err != nil {
				return nil, err
			}
			seeded = true
		}
		if err := e.loads(ctx, s, f, l); err != nil {
			return nil, err
		}
	}
	if seeded {
		if err := checkGetKey(ctx, s); err != nil {
			return nil, err
		}
	}
	return f, s.alive()
}

func restRun(ctx context.Context, e *env, w workload, s *server) (map[string]float64, error) {
	m, err := newMeter(s.pid)
	if err != nil {
		return nil, err
	}
	started, err := journalRequests(ctx, s.admin)
	if err != nil {
		return nil, s.failure(err)
	}
	if _, _, err := e.load(ctx, s, m, w.Loads[0].total, w.Loads[0].args(s)); err != nil {
		return nil, err
	}
	before, err := journalRequests(ctx, s.admin)
	if err != nil {
		return nil, s.failure(err)
	}
	select {
	case <-time.After(e.cfg.restFor):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	after, err := journalRequests(ctx, s.admin)
	if err != nil {
		return nil, s.failure(err)
	}
	return restFigures(started, before, after, e.cfg.restFor), s.alive()
}

// restFigures takes the appends of the puts between the counts at the start and after the puts, and the gets and the other requests of the rest between those and the counts at its end.
func restFigures(started, before, after map[string]float64, rest time.Duration) map[string]float64 {
	f := map[string]float64{
		"puts":           restPuts,
		"appends":        before["append"] - started["append"],
		"gets":           after["get"] - before["get"],
		"gets_allowed":   float64(rest/restRenew + 2),
		"other_requests": 0,
	}
	for op, n := range after {
		if op != "get" {
			f["other_requests"] += n - before[op]
		}
	}
	return f
}

func (e *env) runRound(ctx context.Context, w workload, index int) (Round, error) {
	r := Round{Workload: w.Name, Index: index, Order: rotate(w.keys(), index), Figures: map[string]map[string]float64{}}
	for _, key := range r.Order {
		spec := w.spec(key)
		s, err := e.begin(ctx, key, spec.Kind)
		if err != nil {
			return r, fmt.Errorf("%s, round %d: %w", w.Name, index, err)
		}
		f, err := w.Run(ctx, e, w, s)
		if err := errors.Join(err, s.stop()); err != nil {
			return r, fmt.Errorf("%s, round %d: %w", w.Name, index, err)
		}
		r.Figures[key] = f
		e.logf("%s, round %d: %s: %s", w.Name, index, spec.Label, summary(f))
	}
	return r, nil
}

func (e *env) measure(ctx context.Context, w workload, bounds []Bound) result {
	res := result{workload: w}
	rounds, retry := w.plan(e.cfg)
	res.rounds, res.verdicts, res.err = settle(w.Name, bounds, rounds, retry, func(from, n int) ([]Round, error) {
		return e.runRounds(ctx, w, from, n)
	})
	return res
}

func (e *env) runRounds(ctx context.Context, w workload, from, n int) ([]Round, error) {
	var rounds []Round
	for i := from; i < from+n; i++ {
		r, err := e.runRound(ctx, w, i)
		if err != nil {
			return rounds, err
		}
		rounds = append(rounds, r)
	}
	return rounds, nil
}
