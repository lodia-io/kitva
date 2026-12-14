package bench

import (
	"context"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

type config struct {
	nightly   bool
	rounds    int
	restFor   time.Duration
	workloads []string
	dir       string
	out       string
	commit    string
}

// restRenew is the -lock-renew the idle Kitva runs with, which the rest workload's allowance of gets counts in.
const restRenew = 2 * time.Second

// configFrom returns false when KITVA_BENCH is unset, so that go test of the module does not run the benchmark.
func configFrom(getenv func(string) string) (cfg config, run bool, err error) {
	names := getenv("KITVA_BENCH")
	if names == "" {
		return cfg, false, nil
	}
	cfg = config{rounds: 3, restFor: time.Minute, dir: getenv("KITVA_BENCH_DIR"), out: getenv("KITVA_BENCH_OUT"), commit: getenv("KITVA_BENCH_COMMIT")}
	switch v := getenv("KITVA_BENCH_NIGHTLY"); v {
	case "", "0":
	case "1":
		cfg.nightly, cfg.rounds, cfg.restFor = true, 5, 10*time.Minute
	default:
		return cfg, true, fmt.Errorf("KITVA_BENCH_NIGHTLY=%q: want 1", v)
	}
	if v := getenv("KITVA_BENCH_ROUNDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return cfg, true, fmt.Errorf("KITVA_BENCH_ROUNDS=%q: want a number of rounds, one or more", v)
		}
		cfg.rounds = n
	}
	if cfg.out == "" {
		cfg.out = "../../work/bench"
	}
	known := workloadNames(cfg.nightly)
	if names == "all" {
		cfg.workloads = known
		return cfg, true, nil
	}
	for name := range strings.SplitSeq(names, ",") {
		if !slices.Contains(workloadNames(true), name) {
			return cfg, true, fmt.Errorf("KITVA_BENCH names %q, want one of %s", name, strings.Join(workloadNames(true), ", "))
		}
		if !slices.Contains(known, name) {
			return cfg, true, fmt.Errorf("KITVA_BENCH names %q, which runs only with KITVA_BENCH_NIGHTLY=1", name)
		}
		cfg.workloads = append(cfg.workloads, name)
	}
	if dup := duplicate(cfg.workloads); dup != "" {
		return cfg, true, fmt.Errorf("KITVA_BENCH names %q twice", dup)
	}
	return cfg, true, nil
}

// commitOf is the commit the report names: the pull request's head, which the workflow passes, since the runner checks out a merge of it.
func commitOf(ctx context.Context, cfg config, repo string) (string, error) {
	if cfg.commit != "" {
		return cfg.commit, nil
	}
	out, err := exec.CommandContext(ctx, "git", "-C", repo, "rev-parse", "HEAD").Output() //nolint:gosec // repo is the checkout this run was started in
	if err != nil {
		return "", fmt.Errorf("git rev-parse HEAD: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func duplicate(names []string) string {
	seen := map[string]bool{}
	for _, n := range names {
		if seen[n] {
			return n
		}
		seen[n] = true
	}
	return ""
}
