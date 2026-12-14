package bench

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTheRestCountsTheAppendsOfThePutsAndTheRequestsOfTheRestApart(t *testing.T) {
	started := map[string]float64{"append": 3, "get": 20, "create": 1}
	before := map[string]float64{"append": 2003, "get": 25, "create": 1}
	after := map[string]float64{"append": 2003, "get": 55, "create": 1, "replace": 2, "trim": 0}
	f := restFigures(started, before, after, time.Minute)
	for name, want := range map[string]float64{"puts": 2000, "appends": 2000, "gets": 30, "gets_allowed": 32, "other_requests": 2} {
		if f[name] != want {
			t.Errorf("%s is %v, want %v", name, f[name], want)
		}
	}
}

func TestTheRestAllowsOneGetEveryLockRenewAndTwoOver(t *testing.T) {
	for rest, want := range map[time.Duration]float64{time.Minute: 32, 10 * time.Minute: 302} {
		if got := restFigures(nil, nil, nil, rest)["gets_allowed"]; got != want {
			t.Errorf("%v allows %v gets, want %v", rest, got, want)
		}
	}
}
func TestEveryBoundNamesAWorkloadAServerAndAFigureThatExist(t *testing.T) {
	byName := map[string]workload{}
	for _, w := range workloads() {
		byName[w.Name] = w
	}
	has := func(w workload, server, figure string) bool {
		for _, s := range w.Servers {
			if s.Key != server {
				continue
			}
			for _, f := range w.Figures {
				if f.Name == figure {
					return true
				}
			}
		}
		return false
	}
	names := map[string]bool{}
	for _, b := range Bounds {
		w, ok := byName[b.Workload]
		if !ok || !has(w, b.Server, b.Figure) {
			t.Errorf("%q: %s has no figure %s of %s", b.Name, b.Workload, b.Figure, b.Server)
			continue
		}
		if b.Ref.Figure != "" {
			server := b.Ref.Server
			if server == "" {
				server = b.Server
			}
			if !has(w, server, b.Ref.Figure) {
				t.Errorf("%q: %s has no figure %s of %s to hold it to", b.Name, b.Workload, b.Ref.Figure, server)
			}
		}
		if names[b.Name] {
			t.Errorf("two bounds are named %q", b.Name)
		}
		names[b.Name] = true
	}
}

func TestTheRestRunsOneRoundWhateverTheConfigurationAndTheOthersRunItsRounds(t *testing.T) {
	for name, env := range map[string]func(string) string{
		"a pull request": environ("KITVA_BENCH", "all"),
		"a night":        environ("KITVA_BENCH", "all", "KITVA_BENCH_NIGHTLY", "1"),
		"rounds named":   environ("KITVA_BENCH", "all", "KITVA_BENCH_ROUNDS", "7"),
	} {
		cfg, _, err := configFrom(env)
		if err != nil {
			t.Fatal(err)
		}
		var counting []string
		for _, w := range workloads() {
			rounds, again := w.plan(cfg)
			switch {
			case w.Count && (rounds != 1 || again):
				t.Errorf("%s, %s: counts and runs %d rounds, measures again %v", name, w.Name, rounds, again)
			case !w.Count && (rounds != cfg.rounds || !again):
				t.Errorf("%s, %s: runs %d rounds of %d, measures again %v", name, w.Name, rounds, cfg.rounds, again)
			}
			if w.Count {
				counting = append(counting, w.Name)
			}
		}
		if !slices.Equal(counting, []string{"rest"}) {
			t.Errorf("%s: the workloads that count are %v, want rest", name, counting)
		}
	}
}

func TestEachWorkloadStartsTheServersAndSendsTheLoadsItIsOwed(t *testing.T) {
	want := map[string]struct{ servers, loads []string }{
		"software": {
			[]string{"kitva-memory: " + memoryCommand, "kitva-mem: " + memCommand, "etcd: " + noFsyncCommand},
			[]string{"put1: puts 10000, clients 1, connections 1", "put32: puts 50000, clients 32, connections 32", "get1: gets 10000, clients 1, connections 1", "get32: gets 100000, clients 32, connections 32"},
		},
		"disk": {
			[]string{"kitva-file: " + fileCommand, "etcd: " + etcdCommand},
			[]string{"put1: puts 2000, clients 1, connections 1", "put32: puts 20000, clients 32, connections 32"},
		},
		"tenant": {
			[]string{"kitva-memory: " + memoryCommand, "kitva-file: " + fileCommand, "etcd: " + etcdCommand},
			nil,
		},
		"rest": {
			[]string{"kitva-mem: " + memCommand},
			[]string{"puts: puts 2000, clients 1, connections 1"},
		},
		"crowd": {
			[]string{"kitva-mem: " + memCommand, "etcd: " + noFsyncCommand},
			[]string{"put: puts 100000, clients 1000, connections 100", "get: gets 200000, clients 1000, connections 100"},
		},
	}
	seen := 0
	for _, w := range workloads() {
		seen++
		owed, ok := want[w.Name]
		if !ok {
			t.Errorf("the workload %s is not in the table", w.Name)
			continue
		}
		var servers, loads []string
		for _, spec := range w.Servers {
			servers = append(servers, spec.Key+": "+commandOf(spec.Kind))
		}
		for _, l := range w.Loads {
			op := "puts"
			if l.get {
				op = "gets"
			}
			loads = append(loads, fmt.Sprintf("%s: %s %d, clients %d, connections %d", l.name, op, l.total, l.clients, l.conns))
		}
		if !slices.Equal(servers, owed.servers) {
			t.Errorf("%s starts\n%s\nwant\n%s", w.Name, strings.Join(servers, "\n"), strings.Join(owed.servers, "\n"))
		}
		if !slices.Equal(loads, owed.loads) {
			t.Errorf("%s sends\n%s\nwant\n%s", w.Name, strings.Join(loads, "\n"), strings.Join(owed.loads, "\n"))
		}
	}
	if seen != len(want) {
		t.Errorf("%d workloads, the table has %d", seen, len(want))
	}
}

func TestALoadSendsPutsOrGetsOfTheKeyTheGetsSeed(t *testing.T) {
	s := &server{endpoint: "127.0.0.1:1"}
	put := strings.Join(loadSpec{"p", false, 2, 3, 40}.args(s), " ")
	if !strings.Contains(put, "--clients 2 --conns 3") || !strings.Contains(put, " put --total 40 ") {
		t.Errorf("got %q", put)
	}
	get := strings.Join(loadSpec{"g", true, 2, 3, 40}.args(s), " ")
	if !strings.Contains(get, "--clients 2 --conns 3") || !strings.HasSuffix(get, " range "+getKey+" --total 40") {
		t.Errorf("got %q", get)
	}
}

func fakeEnv(t *testing.T, mode string, started *[]string) *env {
	t.Helper()
	e := &env{logf: t.Logf, cfg: config{rounds: 2}}
	e.begin = func(_ context.Context, key string, k kind) (*server, error) {
		s := helper(t, mode)
		ready(t, s)
		s.key = key
		*started = append(*started, fmt.Sprintf("%s/%d", key, k))
		return s, nil
	}
	return e
}

func fakeWorkload(keys ...string) workload {
	w := workload{
		Name: "w",
		Run: func(context.Context, *env, workload, *server) (map[string]float64, error) {
			return map[string]float64{"x": 9}, nil
		},
	}
	for i, k := range keys {
		w.Servers = append(w.Servers, serverSpec{k, k, kind(i)})
	}
	return w
}

func TestEachRoundStartsItsServersInTheOrderThatTurnsWithTheRound(t *testing.T) {
	var started []string
	e := fakeEnv(t, "ends", &started)
	rounds, err := e.runRounds(t.Context(), fakeWorkload("a", "b", "c"), 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a", "b", "c", "b", "c", "a", "c", "a", "b"}
	wantStarted := []string{"a/0", "b/1", "c/2", "b/1", "c/2", "a/0", "c/2", "a/0", "b/1"}
	if !slices.Equal(started, wantStarted) {
		t.Errorf("the servers started as %v, want %v", started, wantStarted)
	}
	for i, r := range rounds {
		if r.Index != i || !slices.Equal(r.Order, want[3*i:3*i+3]) {
			t.Errorf("round %d is %+v, want the order %v", i, r, want[3*i:3*i+3])
		}
	}
}

func TestAnErrorOfStopFailsTheRound(t *testing.T) {
	var started []string
	if _, err := fakeEnv(t, "ends", &started).runRound(t.Context(), fakeWorkload("a"), 0); err != nil {
		t.Errorf("a server that ends in order failed the round: %v", err)
	}
	old := stopWithin
	stopWithin = 300 * time.Millisecond
	t.Cleanup(func() { stopWithin = old })
	_, err := fakeEnv(t, "ignores", &started).runRound(t.Context(), fakeWorkload("a"), 0)
	if err == nil || !strings.Contains(err.Error(), "w, round 0") || !strings.Contains(err.Error(), "did not end 300ms after SIGTERM") {
		t.Errorf("got %v", err)
	}
}

func TestAWorkloadThatCountsIsMeasuredInOneRoundAndTheOthersAgainWhenABoundBreaks(t *testing.T) {
	bounds := []Bound{{"x at most 5", "w", "a", "x", AtMost, constant(5)}}
	for _, c := range []struct {
		name          string
		count         bool
		rounds, calls int
	}{{"counts", true, 1, 1}, {"measures", false, 4, 4}} {
		var started []string
		w := fakeWorkload("a")
		w.Count = c.count
		res := fakeEnv(t, "ends", &started).measure(t.Context(), w, bounds)
		if res.err != nil || len(res.rounds) != c.rounds || len(started) != c.calls || len(res.verdicts) != 1 || res.verdicts[0].Held || res.verdicts[0].Rounds != c.rounds {
			t.Errorf("%s: got %d rounds, %d servers started, %+v, %v", c.name, len(res.rounds), len(started), res.verdicts, res.err)
		}
	}
}

func TestTheRunAndItsServersLieUnderKitvaBenchDir(t *testing.T) {
	base := t.TempDir()
	cfg, _, err := configFrom(environ("KITVA_BENCH", "all", "KITVA_BENCH_DIR", base))
	if err != nil {
		t.Fatal(err)
	}
	e, err := newEnv(cfg, binaries{})
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Dir(e.dir) != base {
		t.Errorf("the run's directory is %s, want one under %s", e.dir, base)
	}
}
