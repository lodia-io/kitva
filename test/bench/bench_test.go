package bench

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestBench(t *testing.T) {
	cfg, run, err := configFrom(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	if !run {
		t.Skip("KITVA_BENCH names the workloads to run, or all; make bench sets it")
	}
	repo := filepath.Join("..", "..")
	commit, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatalf("git rev-parse HEAD: %v", err)
	}
	built := time.Now()
	bins, err := build(t.Context(), repo, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("built Kitva, etcd and its benchmark in %v", time.Since(built).Round(time.Second))
	dir, err := os.MkdirTemp(cfg.dir, "kitva-bench-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	e := &env{bins: bins, cfg: cfg, dir: dir}
	var results []result
	for _, w := range workloads() {
		if !slices.Contains(cfg.workloads, w.Name) {
			continue
		}
		res := result{workload: w}
		t.Run(w.Name, func(t *testing.T) {
			e.logf = t.Logf
			start := time.Now()
			var err error
			rounds, again := w.plan(cfg)
			res.rounds, res.verdicts, err = settle(w.Name, Bounds, rounds, again, func(from, n int) ([]Round, error) {
				return e.runRounds(t.Context(), w, from, n)
			})
			t.Logf("%s took %v", w.Name, time.Since(start).Round(time.Second))
			if err != nil {
				t.Fatal(err)
			}
			for _, v := range res.verdicts {
				if v.Held {
					t.Log(v)
				} else {
					t.Error(v)
				}
			}
		})
		results = append(results, res)
	}
	text, err := writeReport(cfg.out, os.Getenv("GITHUB_STEP_SUMMARY"), strings.TrimSpace(string(commit)), cfg.nightly, results)
	t.Logf("\n%s", text)
	if err != nil {
		t.Fatal(err)
	}
}
