package bench

import (
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

func environ(pairs ...string) func(string) string {
	m := map[string]string{}
	for i := 0; i < len(pairs); i += 2 {
		m[pairs[i]] = pairs[i+1]
	}
	return func(k string) string { return m[k] }
}

func TestWithoutKitvaBenchTheBenchmarkDoesNotRun(t *testing.T) {
	if _, run, err := configFrom(environ("KITVA_BENCH_NIGHTLY", "1")); run || err != nil {
		t.Errorf("run %v, %v", run, err)
	}
}

func TestAPullRequestRunsThreeRoundsAndRestsAMinute(t *testing.T) {
	cfg, run, err := configFrom(environ("KITVA_BENCH", "all"))
	if !run || err != nil {
		t.Fatal(run, err)
	}
	if cfg.rounds != 3 || cfg.restFor != time.Minute || cfg.nightly {
		t.Errorf("got %+v", cfg)
	}
	if want := []string{"software", "disk", "tenant", "rest"}; !slices.Equal(cfg.workloads, want) {
		t.Errorf("got the workloads %v, want %v", cfg.workloads, want)
	}
}

func TestANightRunsFiveRoundsRestsTenMinutesAndAddsTheCrowd(t *testing.T) {
	cfg, _, err := configFrom(environ("KITVA_BENCH", "all", "KITVA_BENCH_NIGHTLY", "1"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.rounds != 5 || cfg.restFor != 10*time.Minute || !cfg.nightly {
		t.Errorf("got %+v", cfg)
	}
	if want := []string{"software", "disk", "tenant", "rest", "crowd"}; !slices.Equal(cfg.workloads, want) {
		t.Errorf("got the workloads %v, want %v", cfg.workloads, want)
	}
}

func TestKitvaBenchRoundsOverridesTheRounds(t *testing.T) {
	cfg, _, err := configFrom(environ("KITVA_BENCH", "all", "KITVA_BENCH_NIGHTLY", "1", "KITVA_BENCH_ROUNDS", "2"))
	if err != nil || cfg.rounds != 2 {
		t.Errorf("got %+v, %v", cfg, err)
	}
}

func TestKitvaBenchPicksWorkloadsByName(t *testing.T) {
	cfg, _, err := configFrom(environ("KITVA_BENCH", "software,rest"))
	if err != nil || !slices.Equal(cfg.workloads, []string{"software", "rest"}) {
		t.Errorf("got %v, %v", cfg.workloads, err)
	}
}

func TestTheCrowdRunsOnlyAtNight(t *testing.T) {
	_, _, err := configFrom(environ("KITVA_BENCH", "crowd"))
	if err == nil || !strings.Contains(err.Error(), "KITVA_BENCH_NIGHTLY=1") {
		t.Errorf("got %v", err)
	}
	cfg, _, err := configFrom(environ("KITVA_BENCH", "crowd", "KITVA_BENCH_NIGHTLY", "1"))
	if err != nil || !slices.Equal(cfg.workloads, []string{"crowd"}) {
		t.Errorf("got %v, %v", cfg.workloads, err)
	}
}

func TestAnEnvironmentThatMeansNothingIsRefused(t *testing.T) {
	for name, e := range map[string]func(string) string{
		"unknown workload":  environ("KITVA_BENCH", "software,fast"),
		"workload twice":    environ("KITVA_BENCH", "software,software"),
		"nightly not 1":     environ("KITVA_BENCH", "all", "KITVA_BENCH_NIGHTLY", "yes"),
		"rounds not number": environ("KITVA_BENCH", "all", "KITVA_BENCH_ROUNDS", "many"),
		"no rounds":         environ("KITVA_BENCH", "all", "KITVA_BENCH_ROUNDS", "0"),
	} {
		if cfg, _, err := configFrom(e); err == nil {
			t.Errorf("%s: got %+v with no error", name, cfg)
		}
	}
}

func TestTheNamesOfTheWorkloadsAreTheOnesThatRun(t *testing.T) {
	var names []string
	for _, w := range workloads() {
		names = append(names, w.Name)
	}
	if want := workloadNames(true); !slices.Equal(names, want) {
		t.Errorf("workloads() are %v, workloadNames(true) %v", names, want)
	}
}

func TestTheReportNamesTheCommitTheWorkflowPassesAndOtherwiseTheCheckedOutOne(t *testing.T) {
	cfg, _, err := configFrom(environ("KITVA_BENCH", "all", "KITVA_BENCH_COMMIT", "abc123"))
	if err != nil || cfg.commit != "abc123" {
		t.Fatalf("got %+v, %v", cfg, err)
	}
	if got, err := commitOf(t.Context(), cfg, filepath.Join(t.TempDir(), "no git here")); got != "abc123" || err != nil {
		t.Errorf("with a commit passed: got %q, %v", got, err)
	}
	got, err := commitOf(t.Context(), config{}, filepath.Join("..", ".."))
	if err != nil || !regexp.MustCompile(`^[0-9a-f]{40}$`).MatchString(got) {
		t.Errorf("without one: got %q, %v", got, err)
	}
	if got, err := commitOf(t.Context(), config{}, t.TempDir()); err == nil {
		t.Errorf("outside a repository: got %q with no error", got)
	}
}

func TestKitvaBenchDirAndOutAreTheDirectoriesOfTheServersAndTheReport(t *testing.T) {
	cfg, _, err := configFrom(environ("KITVA_BENCH", "all", "KITVA_BENCH_DIR", "/fast", "KITVA_BENCH_OUT", "/report"))
	if err != nil || cfg.dir != "/fast" || cfg.out != "/report" {
		t.Errorf("got %+v, %v", cfg, err)
	}
}
