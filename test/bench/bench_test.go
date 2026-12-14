package bench

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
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
	commit, err := commitOf(t.Context(), cfg, repo)
	if err != nil {
		t.Fatal(err)
	}
	built := time.Now()
	bins, err := build(t.Context(), repo, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("built Kitva, etcd and its benchmark in %v", time.Since(built).Round(time.Second))
	e, err := newEnv(cfg, bins)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(e.dir) })

	var results []result
	for _, w := range workloads() {
		if !slices.Contains(cfg.workloads, w.Name) {
			continue
		}
		t.Run(w.Name, func(t *testing.T) {
			e.logf = t.Logf
			start := time.Now()
			res := e.measure(t.Context(), w, boundsOn(runtime.GOOS))
			t.Logf("%s took %v", w.Name, time.Since(start).Round(time.Second))
			results = append(results, res)
			t.Logf("\n%s", markdown(results[len(results)-1:]))
			if err := publish(cfg.out, os.Getenv("GITHUB_STEP_SUMMARY"), commit, cfg.nightly, results); err != nil {
				t.Error(err)
			}
			if res.err != nil {
				t.Fatal(res.err)
			}
			for _, v := range res.verdicts {
				if v.Held {
					t.Log(v)
				} else {
					t.Error(v)
				}
			}
		})
	}
}
