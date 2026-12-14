package bench

import (
	"encoding/json"
	"errors"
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

func TestAWorkloadThatEndedWithAnErrorSaysSoAndNotNoBoundYet(t *testing.T) {
	r := madeUp()
	r.verdicts, r.err = nil, errors.New("kitva-mem: ended: exit status 2\nthe end of its log:\npanic: x")
	text := markdown([]result{r})
	if !strings.Contains(text, "The workload ended with an error: kitva-mem: ended: exit status 2\n") {
		t.Errorf("the report does not say it ended with an error:\n%s", text)
	}
	if strings.Contains(text, "No bound yet.") || strings.Contains(text, "panic: x") {
		t.Errorf("the report says there is no bound, or holds the server's log:\n%s", text)
	}
}

func TestTheReportIsWrittenAsMarkdownAndJSON(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bench")
	if err := writeReport(dir, "0f98b3a", true, []result{madeUp()}); err != nil {
		t.Fatal(err)
	}
	md, err := os.ReadFile(filepath.Join(dir, "report.md"))
	if err != nil || string(md) != markdown([]result{madeUp()}) {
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
}

func TestEachWorkloadIsInTheReportAndTheStepSummaryAsSoonAsItEnds(t *testing.T) {
	dir, summary := filepath.Join(t.TempDir(), "bench"), filepath.Join(t.TempDir(), "summary.md")
	if err := os.WriteFile(summary, []byte("earlier\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	first, second := madeUp(), madeUp()
	second.workload.Name = "v"
	read := func(name string) string {
		t.Helper()
		text, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		return string(text)
	}

	if err := publish(dir, summary, "x", false, []result{first}); err != nil {
		t.Fatal(err)
	}
	if report := read(filepath.Join(dir, "report.md")); !strings.Contains(report, "### w") || strings.Contains(report, "### v") {
		t.Errorf("after the first workload the report is:\n%s", report)
	}
	if got := read(summary); !strings.HasPrefix(got, "earlier\n## Benchmark\n\n### w") || strings.Contains(got, "### v") {
		t.Errorf("after the first workload the step summary is:\n%s", got)
	}

	if err := publish(dir, summary, "x", false, []result{first, second}); err != nil {
		t.Fatal(err)
	}
	report, got := read(filepath.Join(dir, "report.md")), read(summary)
	if !strings.Contains(report, "### w") || !strings.Contains(report, "### v") {
		t.Errorf("after the second workload the report is:\n%s", report)
	}
	if got != "earlier\n## Benchmark\n\n"+markdown([]result{first})+markdown([]result{second}) {
		t.Errorf("after the second workload the step summary is:\n%s", got)
	}
	var doc document
	if err := json.Unmarshal([]byte(read(filepath.Join(dir, "rounds.json"))), &doc); err != nil || len(doc.Rounds) != 6 {
		t.Errorf("rounds.json holds %d rounds, %v", len(doc.Rounds), err)
	}
}

func TestWithoutAStepSummaryNothingIsAppended(t *testing.T) {
	dir := t.TempDir()
	if err := publish(dir, "", "x", false, []result{madeUp()}); err != nil {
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
