package bench

import (
	"slices"
	"strings"
	"testing"
)

func kitvaOnly(values map[string]float64) Round {
	return Round{Figures: map[string]map[string]float64{"kitva": values}}
}

func both(kitva, etcd map[string]float64) Round {
	return Round{Figures: map[string]map[string]float64{"kitva": kitva, "etcd": etcd}}
}

func series(figure string, kitva, etcd []float64) []Round {
	var rounds []Round
	for i := range kitva {
		rounds = append(rounds, both(map[string]float64{figure: kitva[i]}, map[string]float64{figure: etcd[i]}))
	}
	return rounds
}

func one(t *testing.T, b Bound, rounds []Round) Verdict {
	t.Helper()
	verdicts, err := Evaluate("w", []Bound{b}, rounds)
	if err != nil {
		t.Fatal(err)
	}
	if len(verdicts) != 1 {
		t.Fatalf("%d verdicts for one bound", len(verdicts))
	}
	return verdicts[0]
}

func TestAnAtMostBoundHoldsWhileTheMedianIsNoMoreThanEtcdsAndNotAboveIt(t *testing.T) {
	b := Bound{"cpu", "w", "kitva", "cpu", AtMost, etcd("cpu", 1)}
	for _, c := range []struct {
		name         string
		kitva, etcd  []float64
		held         bool
		value, limit float64
	}{
		{"below", []float64{50, 52, 51}, []float64{100, 110, 90}, true, 51, 100},
		{"equal", []float64{100, 100, 100}, []float64{100, 100, 100}, true, 100, 100},
		{"just above", []float64{100.01, 100.01, 100.01}, []float64{100, 100, 100}, false, 100.01, 100},
		{"one slow round does not break the median", []float64{50, 500, 51}, []float64{100, 100, 100}, true, 51, 100},
		{"two slow rounds do", []float64{500, 500, 51}, []float64{100, 100, 100}, false, 500, 100},
		{"etcd's one fast round does not lower the limit", []float64{60, 60, 60}, []float64{10, 100, 100}, true, 60, 100},
	} {
		v := one(t, b, series("cpu", c.kitva, c.etcd))
		if v.Held != c.held || v.Value != c.value || v.Limit != c.limit {
			t.Errorf("%s: got %+v, want held %v, median %v against %v", c.name, v, c.held, c.value, c.limit)
		}
	}
}

func TestAnAtLeastBoundBreaksBelowEtcdsMedianAndHoldsAtIt(t *testing.T) {
	b := Bound{"rps", "w", "kitva", "rps", AtLeast, etcd("rps", 1)}
	for _, c := range []struct {
		name        string
		kitva, etcd []float64
		held        bool
	}{
		{"above", []float64{200, 190, 210}, []float64{100, 100, 100}, true},
		{"equal", []float64{100, 100, 100}, []float64{100, 100, 100}, true},
		{"below", []float64{99.9, 99.9, 99.9}, []float64{100, 100, 100}, false},
	} {
		if v := one(t, b, series("rps", c.kitva, c.etcd)); v.Held != c.held {
			t.Errorf("%s: got %+v, want held %v", c.name, v, c.held)
		}
	}
}

func TestABoundHoldsAFigureToItsFactorTimesEtcdsMedian(t *testing.T) {
	atMost := Bound{"cpu", "w", "kitva", "cpu", AtMost, etcd("cpu", 0.75)}
	atLeast := Bound{"rps", "w", "kitva", "rps", AtLeast, etcd("rps", 1.2)}
	for _, c := range []struct {
		name  string
		bound Bound
		kitva float64
		held  bool
		limit float64
	}{
		{"at most, at the factor", atMost, 75, true, 75},
		{"at most, above the factor", atMost, 75.5, false, 75},
		{"at most, well below it", atMost, 50, true, 75},
		{"at least, at the factor", atLeast, 120, true, 120},
		{"at least, below the factor", atLeast, 119, false, 120},
		{"at least, well above it", atLeast, 200, true, 120},
	} {
		figure := c.bound.Figure
		v := one(t, c.bound, series(figure, []float64{c.kitva, c.kitva, c.kitva}, []float64{100, 100, 100}))
		if v.Held != c.held || v.Limit != c.limit {
			t.Errorf("%s: got %+v, want held %v against %v", c.name, v, c.held, c.limit)
		}
	}
}

func TestABoundHoldsAFigureToItsFactorTimesAnotherFigureOfTheSameServer(t *testing.T) {
	b := Bound{"after", "w", "kitva", "after", AtMost, own("empty", 2)}
	for _, c := range []struct {
		after float64
		held  bool
	}{{44, true}, {44.5, false}, {22, true}} {
		v := one(t, b, []Round{kitvaOnly(map[string]float64{"after": c.after, "empty": 22})})
		if v.Held != c.held || v.Limit != 44 {
			t.Errorf("%v after 22 when empty: got %+v, want held %v against 44", c.after, v, c.held)
		}
	}
}

func TestAnEqualBoundHoldsOnlyOnTheSameMedian(t *testing.T) {
	b := Bound{"appends", "w", "kitva", "appends", Equal, own("puts", 1)}
	for _, c := range []struct {
		appends float64
		held    bool
	}{{2000, true}, {2001, false}, {1999, false}} {
		v := one(t, b, []Round{kitvaOnly(map[string]float64{"appends": c.appends, "puts": 2000})})
		if v.Held != c.held {
			t.Errorf("%v appends of 2000 puts: got %+v", c.appends, v)
		}
	}
}

func TestABoundAgainstAConstantComparesWithTheConstant(t *testing.T) {
	b := Bound{"none", "w", "kitva", "other", AtMost, constant(0)}
	for _, c := range []struct {
		other float64
		held  bool
	}{{0, true}, {1, false}} {
		if v := one(t, b, []Round{kitvaOnly(map[string]float64{"other": c.other})}); v.Held != c.held || v.Limit != 0 {
			t.Errorf("%v against 0: got %+v", c.other, v)
		}
	}
}

func TestTheMedianOfAnEvenNumberOfRoundsIsTheMeanOfTheMiddleTwo(t *testing.T) {
	b := Bound{"cpu", "w", "kitva", "cpu", AtMost, constant(55)}
	v := one(t, b, series("cpu", []float64{10, 50, 60, 1000}, []float64{0, 0, 0, 0}))
	if v.Value != 55 || !v.Held {
		t.Errorf("got %+v, want the median 55", v)
	}
}

func TestEvaluateTakesOnlyTheBoundsOfItsWorkload(t *testing.T) {
	bounds := []Bound{
		{"a", "w", "kitva", "cpu", AtMost, constant(1)},
		{"b", "other", "kitva", "cpu", AtMost, constant(1)},
	}
	verdicts, err := Evaluate("w", bounds, []Round{kitvaOnly(map[string]float64{"cpu": 5})})
	if err != nil || len(verdicts) != 1 || verdicts[0].Bound.Name != "a" {
		t.Errorf("got %+v, %v", verdicts, err)
	}
}

func TestABoundWithAMissingOrMisspeltFigureServerOrFactorIsAnErrorAndNotAPass(t *testing.T) {
	rounds := []Round{both(map[string]float64{"cpu": 1}, map[string]float64{"cpu": 1})}
	for name, b := range map[string]Bound{
		"figure of the server":   {"x", "w", "kitva", "typo", AtMost, constant(1)},
		"server":                 {"x", "w", "nobody", "cpu", AtMost, constant(1)},
		"figure of the ref":      {"x", "w", "kitva", "cpu", AtMost, etcd("typo", 1)},
		"server of the ref":      {"x", "w", "kitva", "cpu", AtMost, Ref{Server: "nobody", Figure: "cpu", Factor: 1}},
		"a server and no figure": {"x", "w", "kitva", "cpu", AtMost, Ref{Server: "etcd"}},
		"a figure and no factor": {"x", "w", "kitva", "cpu", AtLeast, Ref{Server: "etcd", Figure: "cpu"}},
		"a negative factor":      {"x", "w", "kitva", "cpu", AtMost, etcd("cpu", -1)},
	} {
		verdicts, err := Evaluate("w", []Bound{b}, rounds)
		if err == nil || !strings.Contains(err.Error(), `bound "x"`) {
			t.Errorf("%s: got %+v, %v", name, verdicts, err)
		}
	}
}

func TestVerdictsNameTheMedianTheRoundsAndWhatBrokeIt(t *testing.T) {
	b := Bound{"CPU a put", "w", "kitva", "cpu", AtMost, etcd("cpu", 1)}
	v := one(t, b, series("cpu", []float64{150, 150, 150}, []float64{100, 100, 100}))
	got := v.String()
	for _, want := range []string{"BROKEN", "CPU a put", "median 150 over 3 rounds", "at most 100"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q lacks %q", got, want)
		}
	}
}

type shape struct {
	workload, server, figure string
	cmp                      Cmp
	refServer, refFigure     string
	factor, value            float64
}

func TestTheBoundsAreTheseAndNoOthersAtTheseFactors(t *testing.T) {
	const kitvaMemory, kitvaMem, kitvaFile = "kitva-memory", "kitva-mem", "kitva-file"
	want := []shape{
		{"software", kitvaMemory, "put1_cpu_us", AtMost, "etcd", "put1_cpu_us", 0.75, 0},
		{"software", kitvaMemory, "put32_cpu_us", AtMost, "etcd", "put32_cpu_us", 0.65, 0},
		{"software", kitvaMemory, "get1_cpu_us", AtMost, "etcd", "get1_cpu_us", 0.8, 0},
		{"software", kitvaMemory, "get32_cpu_us", AtMost, "etcd", "get32_cpu_us", 0.7, 0},
		{"software", kitvaMemory, "put1_rps", AtLeast, "etcd", "put1_rps", 1.2, 0},
		{"software", kitvaMemory, "put32_rps", AtLeast, "etcd", "put32_rps", 1.4, 0},
		{"software", kitvaMemory, "get1_rps", AtLeast, "etcd", "get1_rps", 1.1, 0},
		{"software", kitvaMemory, "get32_rps", AtLeast, "etcd", "get32_rps", 1.2, 0},
		{"software", kitvaMem, "put1_cpu_us", AtMost, "etcd", "put1_cpu_us", 0.85, 0},
		{"software", kitvaMem, "put32_cpu_us", AtMost, "etcd", "put32_cpu_us", 1, 0},
		{"software", kitvaMem, "get1_cpu_us", AtMost, "etcd", "get1_cpu_us", 0.85, 0},
		{"software", kitvaMem, "get32_cpu_us", AtMost, "etcd", "get32_cpu_us", 0.7, 0},
		{"software", kitvaMem, "put1_rps", AtLeast, "etcd", "put1_rps", 1.1, 0},
		{"software", kitvaMem, "put32_rps", AtLeast, "etcd", "put32_rps", 1, 0},
		{"software", kitvaMem, "get1_rps", AtLeast, "etcd", "get1_rps", 1.1, 0},
		{"software", kitvaMem, "get32_rps", AtLeast, "etcd", "get32_rps", 1.2, 0},
		{"disk", kitvaFile, "put1_rps", AtLeast, "etcd", "put1_rps", 0.75, 0},
		{"tenant", kitvaMemory, "rss_writes_mib", AtMost, "etcd", "rss_writes_mib", 0.75, 0},
		{"tenant", kitvaMemory, "rss_compact_mib", AtMost, "etcd", "rss_compact_mib", 0.75, 0},
		{"tenant", kitvaFile, "rss_writes_mib", AtMost, "etcd", "rss_writes_mib", 0.75, 0},
		{"tenant", kitvaFile, "rss_compact_mib", AtMost, "etcd", "rss_compact_mib", 0.75, 0},
		{"tenant", kitvaMemory, "rss_compact_mib", AtMost, "", "rss_empty_mib", 2, 0},
		{"tenant", kitvaFile, "rss_compact_mib", AtMost, "", "rss_empty_mib", 2, 0},
		{"rest", kitvaMem, "other_requests", AtMost, "", "", 0, 0},
		{"rest", kitvaMem, "gets", AtMost, "", "gets_allowed", 1, 0},
		{"rest", kitvaMem, "appends", Equal, "", "puts", 1, 0},
	}
	var got []shape
	for _, b := range Bounds {
		got = append(got, shape{b.Workload, b.Server, b.Figure, b.Cmp, b.Ref.Server, b.Ref.Figure, b.Ref.Factor, b.Ref.Value})
	}
	if !slices.Equal(got, want) {
		t.Errorf("the bounds are not the table: %d bounds, want %d\n got %+v\nwant %+v", len(got), len(want), got, want)
	}
}

func TestOnlyMacOSIsSparedTheBoundsOnMemoryGivenBack(t *testing.T) {
	if got := boundsOn("linux"); len(got) != len(Bounds) {
		t.Errorf("%d bounds on Linux, want all %d", len(got), len(Bounds))
	}
	mac := boundsOn("darwin")
	for _, b := range Bounds {
		want := b.Workload != "tenant" || b.Ref.Server == "etcd"
		if got := slices.Contains(mac, b); got != want {
			t.Errorf("%q on macOS: %v, want %v", b.Name, got, want)
		}
	}
}

func TestABoundToItsOwnFigureSaysItsFactor(t *testing.T) {
	for _, b := range Bounds {
		if b.Ref.Server != "" || b.Ref.Figure == "" || b.Ref.Factor == 1 {
			continue
		}
		if want := b.Cmp.String() + " " + num(b.Ref.Factor) + " of its own"; !strings.Contains(b.Name, want) {
			t.Errorf("%q does not say %q", b.Name, want)
		}
	}
}

func TestABoundsNameSaysItsFactor(t *testing.T) {
	for _, b := range Bounds {
		if b.Ref.Server != "etcd" {
			continue
		}
		if want := b.Cmp.String() + " " + num(b.Ref.Factor) + " of etcd's"; !strings.Contains(b.Name, want) {
			t.Errorf("%q does not say %q", b.Name, want)
		}
	}
}
