package bench

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func madeUp() result {
	w := workload{
		Name:    "w",
		Servers: []serverSpec{{"kitva", "Kitva", kitvaMemory}, {"etcd", "etcd", etcdNoFsync}},
		Figures: []figure{{"cpu", "CPU a put", "µs"}, {"rss", "memory", "MiB"}},
	}
	rounds := []Round{
		both(map[string]float64{"cpu": 40, "rss": 70}, map[string]float64{"cpu": 100, "rss": 110}),
		both(map[string]float64{"cpu": 60, "rss": 72}, map[string]float64{"cpu": 120, "rss": 112}),
		both(map[string]float64{"cpu": 50, "rss": 71}, map[string]float64{"cpu": 110, "rss": 111}),
	}
	for i := range rounds {
		rounds[i].Workload, rounds[i].Index, rounds[i].Order = "w", i, rotate([]string{"kitva", "etcd"}, i)
	}
	bounds := []Bound{{"CPU no more than etcd's", "w", "kitva", "cpu", AtMost, etcd("cpu", 1)}}
	verdicts, _ := Evaluate("w", bounds, rounds)
	return result{workload: w, rounds: rounds, verdicts: verdicts}
}

func TestTheTableHoldsEachFigureWithItsMedianAndRangeEtcdsBesideItAndTheRatio(t *testing.T) {
	text := markdown([]result{madeUp()})
	for _, want := range []string{
		"### w",
		"3 rounds",
		"| CPU a put, µs | Kitva | 50 | 40 | 60 | 110 | 100 | 120 | 0.45 |",
		"| CPU a put, µs | etcd | 110 | 100 | 120 | | | | |",
		"| memory, MiB | Kitva | 71 | 70 | 72 | 111 | 110 | 112 | 0.64 |",
		"| CPU no more than etcd's | 3 | 50 | at most | 110 | yes |",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the report lacks %q:\n%s", want, text)
		}
	}
}

func TestABrokenBoundIsMarkedInTheTable(t *testing.T) {
	r := madeUp()
	r.verdicts[0].Held = false
	if text := markdown([]result{r}); !strings.Contains(text, "**NO**") {
		t.Errorf("the report does not mark the broken bound:\n%s", text)
	}
}

func TestAWorkloadWithoutBoundsSaysSo(t *testing.T) {
	r := madeUp()
	r.verdicts = nil
	if text := markdown([]result{r}); !strings.Contains(text, "No bound yet.") {
		t.Errorf("got:\n%s", text)
	}
}

func TestTheReportIsWrittenAsMarkdownAndJSONAndAppendedToTheStepSummary(t *testing.T) {
	dir, summary := filepath.Join(t.TempDir(), "bench"), filepath.Join(t.TempDir(), "summary.md")
	if err := os.WriteFile(summary, []byte("earlier\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	text, err := writeReport(dir, summary, "0f98b3a", true, []result{madeUp()})
	if err != nil {
		t.Fatal(err)
	}
	md, err := os.ReadFile(filepath.Join(dir, "report.md"))
	if err != nil || string(md) != text {
		t.Errorf("report.md is %q, %v, want the report", md, err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "rounds.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc document
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Commit != "0f98b3a" || doc.Cores != runtime.NumCPU() || doc.OS != runtime.GOOS || !doc.Nightly || len(doc.Rounds) != 3 {
		t.Errorf("rounds.json holds %+v", doc)
	}
	if got := doc.Rounds[1]; got.Index != 1 || got.Order[0] != "etcd" || got.Figures["kitva"]["cpu"] != 60 || got.Figures["etcd"]["rss"] != 112 {
		t.Errorf("round 1 is %+v", got)
	}
	appended, err := os.ReadFile(summary)
	if err != nil || !strings.HasPrefix(string(appended), "earlier\n## Benchmark\n\n### w") || !strings.HasSuffix(string(appended), text) {
		t.Errorf("the step summary is %q, %v", appended, err)
	}
}

func TestWithoutAStepSummaryNothingIsAppended(t *testing.T) {
	dir := t.TempDir()
	if _, err := writeReport(dir, "", "x", false, []result{madeUp()}); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 2 {
		t.Errorf("%d files written, want report.md and rounds.json", len(entries))
	}
}

func TestFiguresAreWrittenWithTheDigitsTheirSizeIsWorth(t *testing.T) {
	for v, want := range map[float64]string{2000: "2000", 19401.12345: "19401", 1291.5: "1292", 676.64: "676.6", 55.78: "55.78", 0.37: "0.37", 0: "0", 57.0: "57", 120.04: "120", 47.4: "47.4"} {
		if got := num(v); got != want {
			t.Errorf("num(%v) = %q, want %q", v, got, want)
		}
	}
}
