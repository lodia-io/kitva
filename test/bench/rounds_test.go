package bench

import (
	"errors"
	"slices"
	"testing"
)

func TestEachRoundStartsWithTheNextServer(t *testing.T) {
	servers := []string{"a", "b", "c"}
	want := [][]string{{"a", "b", "c"}, {"b", "c", "a"}, {"c", "a", "b"}, {"a", "b", "c"}}
	for round, w := range want {
		if got := rotate(servers, round); !slices.Equal(got, w) {
			t.Errorf("round %d: got %v, want %v", round, got, w)
		}
	}
	if !slices.Equal(servers, []string{"a", "b", "c"}) {
		t.Errorf("rotate changed its argument: %v", servers)
	}
}

type script struct {
	calls  [][2]int
	values func(round int) float64
	err    error
}

func (s *script) run(from, n int) ([]Round, error) {
	s.calls = append(s.calls, [2]int{from, n})
	if s.err != nil {
		return nil, s.err
	}
	var rounds []Round
	for i := from; i < from+n; i++ {
		rounds = append(rounds, kitvaOnly(map[string]float64{"cpu": s.values(i)}))
	}
	return rounds, nil
}

var cpuAtMost100 = []Bound{{"cpu", "w", "kitva", "cpu", AtMost, constant(100)}}

func TestARoundsetThatHoldsIsNotMeasuredAgain(t *testing.T) {
	s := &script{values: func(int) float64 { return 90 }}
	rounds, verdicts, err := settle("w", cpuAtMost100, 3, true, s.run)
	if err != nil || len(rounds) != 3 || len(verdicts) != 1 || !verdicts[0].Held {
		t.Fatalf("got %d rounds, %+v, %v", len(rounds), verdicts, err)
	}
	if !slices.Equal(s.calls, [][2]int{{0, 3}}) {
		t.Errorf("run was called %v", s.calls)
	}
}

func TestABrokenBoundIsMeasuredOverAsManyRoundsMoreAndHoldsIfTheMedianOfAllDoes(t *testing.T) {
	s := &script{values: func(i int) float64 {
		if i < 3 {
			return 120
		}
		return 80
	}}
	rounds, verdicts, err := settle("w", cpuAtMost100, 3, true, s.run)
	if err != nil || len(rounds) != 6 {
		t.Fatalf("got %d rounds, %v", len(rounds), err)
	}
	if !slices.Equal(s.calls, [][2]int{{0, 3}, {3, 3}}) {
		t.Errorf("run was called %v", s.calls)
	}
	if v := verdicts[0]; v.Value != 100 || !v.Held || v.Rounds != 6 {
		t.Errorf("got %+v, want the median 100 of six rounds to hold", v)
	}
}

func TestABoundBrokenByTheMedianOfAllTheRoundsIsBroken(t *testing.T) {
	s := &script{values: func(int) float64 { return 120 }}
	_, verdicts, err := settle("w", cpuAtMost100, 3, true, s.run)
	if err != nil || verdicts[0].Held || verdicts[0].Rounds != 6 {
		t.Errorf("got %+v, %v", verdicts, err)
	}
}

func TestABoundThatHeldIsNotBrokenByTheRoundsMeasuredForAnother(t *testing.T) {
	bounds := []Bound{
		{"cpu", "w", "kitva", "cpu", AtMost, constant(100)},
		{"slow", "w", "kitva", "slow", AtMost, constant(100)},
	}
	run := func(from, n int) ([]Round, error) {
		var rounds []Round
		for i := from; i < from+n; i++ {
			cpu := 50.0
			if i >= 3 {
				cpu = 250
			}
			rounds = append(rounds, kitvaOnly(map[string]float64{"cpu": cpu, "slow": 150}))
		}
		return rounds, nil
	}
	_, verdicts, err := settle("w", bounds, 3, true, run)
	if err != nil {
		t.Fatal(err)
	}
	if !verdicts[0].Held || verdicts[0].Rounds != 3 {
		t.Errorf("the bound that held was judged again: %+v", verdicts[0])
	}
	if verdicts[1].Held {
		t.Errorf("the bound that was broken held: %+v", verdicts[1])
	}
}

func TestAFailedRunStopsTheMeasureWithItsError(t *testing.T) {
	boom := errors.New("a server died")
	s := &script{err: boom}
	_, _, err := settle("w", cpuAtMost100, 3, true, s.run)
	if !errors.Is(err, boom) || len(s.calls) != 1 {
		t.Errorf("got %v after %v", err, s.calls)
	}

	second := &script{values: func(i int) float64 { return 120 }}
	failing := func(from, n int) ([]Round, error) {
		if from > 0 {
			return nil, boom
		}
		return second.run(from, n)
	}
	if _, _, err := settle("w", cpuAtMost100, 3, true, failing); !errors.Is(err, boom) {
		t.Errorf("an error of the second set was lost: %v", err)
	}
}

func TestABoundThatCountsIsJudgedOnItsOneRoundAndNotMeasuredAgain(t *testing.T) {
	s := &script{values: func(int) float64 { return 120 }}
	rounds, verdicts, err := settle("w", cpuAtMost100, 1, false, s.run)
	if err != nil || len(rounds) != 1 || verdicts[0].Held || verdicts[0].Rounds != 1 {
		t.Errorf("got %d rounds, %+v, %v", len(rounds), verdicts, err)
	}
	if !slices.Equal(s.calls, [][2]int{{0, 1}}) {
		t.Errorf("run was called %v", s.calls)
	}
}
