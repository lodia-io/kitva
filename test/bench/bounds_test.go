package bench

import (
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
	b := Bound{"cpu", "w", "kitva", "cpu", AtMost, etcd("cpu")}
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
	b := Bound{"rps", "w", "kitva", "rps", AtLeast, etcd("rps")}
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

func TestAnEqualBoundHoldsOnlyOnTheSameMedian(t *testing.T) {
	b := Bound{"appends", "w", "kitva", "appends", Equal, own("puts")}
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

func TestABoundNamingAFigureNoRoundHasIsAnErrorAndNotAPass(t *testing.T) {
	rounds := []Round{both(map[string]float64{"cpu": 1}, map[string]float64{"cpu": 1})}
	for name, b := range map[string]Bound{
		"figure of the server": {"x", "w", "kitva", "typo", AtMost, constant(1)},
		"server":               {"x", "w", "nobody", "cpu", AtMost, constant(1)},
		"figure of the ref":    {"x", "w", "kitva", "cpu", AtMost, etcd("typo")},
		"server of the ref":    {"x", "w", "kitva", "cpu", AtMost, Ref{Server: "nobody", Figure: "cpu"}},
	} {
		verdicts, err := Evaluate("w", []Bound{b}, rounds)
		if err == nil || !strings.Contains(err.Error(), `bound "x"`) {
			t.Errorf("%s: got %+v, %v", name, verdicts, err)
		}
	}
}

func TestVerdictsNameTheMedianTheRoundsAndWhatBrokeIt(t *testing.T) {
	b := Bound{"CPU a put", "w", "kitva", "cpu", AtMost, etcd("cpu")}
	v := one(t, b, series("cpu", []float64{150, 150, 150}, []float64{100, 100, 100}))
	got := v.String()
	for _, want := range []string{"BROKEN", "CPU a put", "median 150 over 3 rounds", "at most 100"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q lacks %q", got, want)
		}
	}
}
