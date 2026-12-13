package sim

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
)

var searches = map[string]struct {
	opts     Options
	scenario func(*Run)
}{
	"passes": {Options{Depth: 1, Steps: 4, Schedules: []int{1, 31}}, func(r *Run) { pair(r) }},
	"short":  {Options{Depth: 1, Steps: 5}, func(r *Run) { pair(r) }},
	"few":    {Options{Depth: 1, Schedules: []int{1, 32}}, func(r *Run) { pair(r) }},
	"deeper": {Options{Depth: 2, Schedules: []int{1, 1000}}, func(r *Run) { pair(r) }},
	"fails": {Options{Depth: 1}, func(r *Run) {
		if errors.Is(pair(r).errs["a"], ErrLost) {
			r.Errorf("a was lost")
		}
	}},
	"changes": {Options{Depth: 1}, func() func(*Run) {
		var runs atomic.Int32
		return func(r *Run) {
			key := "a"
			if runs.Add(1) > 1 {
				key = "b"
			}
			_ = get(r.Process("A", func() {}).Gate(mem.New(), ""), key)
		}
	}()},
	"panics": {Options{Depth: 1}, func(r *Run) {
		if errors.Is(pair(r).errs["a"], ErrLost) {
			panic("the code under test")
		}
	}},
	"races": {Options{Depth: 1}, func(r *Run) {
		if o := pair(r); errors.Is(o.errs["a"], ErrLost) {
			shared := 0
			go func() { shared++ }()
			shared++
		}
	}},
}

func TestTheSearchAnotherTestStarts(t *testing.T) {
	s, ok := searches[os.Getenv("KITVA_SIM_SEARCH")]
	if !ok {
		t.Skip("KITVA_SIM_SEARCH names no search")
	}
	Explore(t, s.opts, s.scenario)
}

func explore(t *testing.T, name string, env ...string) (string, bool) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(self, "-test.run=^TestTheSearchAnotherTestStarts$", "-test.v", "-test.timeout=2m")
	cmd.Env = slices.DeleteFunc(os.Environ(), func(v string) bool { return strings.HasPrefix(v, "KITVA_SIM_") })
	cmd.Env = append(append(cmd.Env, "KITVA_SIM_SEARCH="+name), env...)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return string(out), err == nil
}

func TestExploreFailsItsTestOnAFailingScheduleAndOnASearchThatIsTooSmall(t *testing.T) {
	for _, c := range []struct {
		search string
		env    []string
		passes bool
		says   []string
	}{
		{"passes", nil, true, []string{"the default schedule: 4 steps, 4 of them before the heal with 30 choices", "31 schedules within 1 departures"}},
		{"passes", []string{"KITVA_SIM_DEPTH=0", "KITVA_SIM_TWICE=1"}, true, []string{"1 schedules within 0 departures", "1 pairs of traces the same, 0 different"}},
		{"passes", []string{"KITVA_SIM_SCHEDULE=1:lose"}, true, []string{"schedule 1:lose passed; its trace:", "A1:create:a lose ok"}},
		{"fails", nil, false, []string{"schedule 1:lose failed", "a was lost", "KITVA_SIM_SCHEDULE='1:lose'", "A1:create:a lose ok"}},
		{"fails", []string{"KITVA_SIM_DEPTH=2", "KITVA_SIM_ALL=1"}, false, []string{"schedule 1:lose failed", "schedule 1:call=B1:create:c,2:lose failed"}},
		{"fails", []string{"KITVA_SIM_SCHEDULE=1:lose"}, false, []string{"schedule 1:lose failed", "a was lost", "A1:create:a lose ok"}},
		{"fails", []string{"KITVA_SIM_SCHEDULE=1:fail"}, true, []string{"schedule 1:fail passed"}},
		{"short", nil, false, []string{"the default schedule makes 4 steps, fewer than 5"}},
		{"few", nil, false, []string{"31 schedules within 1 departures of the default, fewer than 32"}},
		{"deeper", nil, false, []string{"schedules within 2 departures of the default, fewer than 1000"}},
		{"passes", []string{"KITVA_SIM_PART=2/4"}, true, []string{"part 2/4: 9 schedules within 1 departures of the default ran in"}},
		{"passes", []string{"KITVA_SIM_PART=31/31"}, false, []string{"part 31/31: 1 schedules within 1 departures of the default, fewer than 2"}},
		{"passes", []string{"KITVA_SIM_DEPTH=0", "KITVA_SIM_PART=31/31"}, true, []string{"part 31/31: 1 schedules within 0 departures"}},
		{"passes", []string{"KITVA_SIM_SCHEDULE=1:lose", "KITVA_SIM_PART=5/4"}, true, []string{"schedule 1:lose passed; its trace:"}},
		{"few", []string{"KITVA_SIM_PART=1/2"}, false, []string{"part 1/2: 16 schedules within 1 departures of the default, fewer than 17"}},
		{"fails", []string{"KITVA_SIM_PART=3/4"}, false, []string{"schedule 1:lose failed"}},
		{"fails", []string{"KITVA_SIM_PART=1/4"}, true, []string{"part 1/4: 9 schedules"}},
		{"changes", nil, false, []string{"the run departs from the run it extends"}},
		{"changes", []string{"KITVA_SIM_SCHEDULE=1:fail"}, false, []string{"schedule 1:fail failed", "the run departs from the run it extends"}},
	} {
		out, passed := explore(t, c.search, c.env...)
		verdict := "--- FAIL: TestTheSearchAnotherTestStarts"
		if c.passes {
			verdict = "--- PASS: TestTheSearchAnotherTestStarts"
		}
		for _, want := range append(c.says, verdict) {
			if !strings.Contains(out, want) {
				t.Errorf("the search %s under %q does not say %q:\n%s", c.search, c.env, want, out)
			}
		}
		if passed != c.passes {
			t.Errorf("the search %s under %q passed: %v", c.search, c.env, passed)
		}
	}
}

func TestAPartThatIsNoneFailsTheSearch(t *testing.T) {
	for _, part := range []string{"2", "/", "1/", "/4", "0/4", "5/4", "-1/4", "0/0", "1/-4", "a/4", "1/b", "1/4/2", "1/4,2/4", " 1/4", "1/99999999999999999999"} {
		out, passed := explore(t, "passes", "KITVA_SIM_PART="+part)
		if passed || !strings.Contains(out, `KITVA_SIM_PART="`+part+`" is not a part of a search, <part>/<parts>`) {
			t.Errorf("the search under KITVA_SIM_PART=%q passed: %v\n%s", part, passed, out)
		}
	}
}

func TestAPanicNamesAScheduleThatPanicsAgain(t *testing.T) {
	label := regexp.MustCompile(`\[running, synctest bubble \d+\] \{schedule: "([^"]+)"\}:`)
	out, passed := explore(t, "panics")
	named := label.FindStringSubmatch(out)
	if passed || !strings.Contains(out, "panic: the code under test") || named == nil {
		t.Fatalf("the search passed: %v, and its output names no schedule:\n%s", passed, out)
	}
	out, passed = explore(t, "panics", "KITVA_SIM_SCHEDULE="+named[1])
	if passed || !strings.Contains(out, "panic: the code under test") {
		t.Errorf("schedule %s run alone passed: %v\n%s", named[1], passed, out)
	}
}

func TestARunThatFailsItsTestIsReportedWithItsSchedule(t *testing.T) {
	info, _ := debug.ReadBuildInfo()
	if !slices.ContainsFunc(info.Settings, func(s debug.BuildSetting) bool { return s.Key == "-race" && s.Value == "true" }) {
		t.Skip("only the race detector fails a run's test")
	}
	out, passed := explore(t, "races")
	if passed || !strings.Contains(out, "the run ended its worker: it failed its test") || !regexp.MustCompile(`schedule 1:nth=\d+ failed`).MatchString(out) {
		t.Errorf("the search passed: %v\n%s", passed, out)
	}
}

func TestAPanicOfTheBubbleItselfIsNotSwallowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer func() {
			if v, _ := recover().(string); !strings.HasPrefix(v, "sim: schedule 3:fail: ") {
				t.Errorf("a bubble inside a bubble panicked with %q", v)
			}
		}()
		run(t, Options{}, mustParse(t, "3:fail"), nil, func(*Run) {})
	})
}

func TestTheObserverSeesWhatEachStepLeft(t *testing.T) {
	var seen []int
	res := run(t, Options{}, nil, nil, func(r *Run) {
		j := mem.New()
		a := r.Process("A", nil).Gate(j, "")
		r.Observe(func() {
			keys, _ := j.List(context.Background(), "")
			seen = append(seen, len(keys))
		})
		for _, k := range []string{"a", "b", "c"} {
			_ = create(a, k)
		}
		time.Sleep(time.Second)
	})
	if len(res.failures) > 0 {
		t.Fatal(res.failures)
	}
	if got := slices.Compact(seen); !slices.Equal(got, []int{0, 1, 2, 3}) {
		t.Errorf("the observer saw %v objects", got)
	}
}

func TestTwoRunsOfAScheduleThatDifferOrFailAreReported(t *testing.T) {
	for _, c := range []struct {
		name, schedule string
		says           string
		scenario       func(r *Run, second bool)
	}{
		{"another call", "", "made two traces", func(r *Run, second bool) {
			key := "a"
			if second {
				key = "b"
			}
			_ = get(r.Process("A", nil).Gate(mem.New(), ""), key)
		}},
		{"one call more", "", "made two traces", func(r *Run, second bool) {
			a := r.Process("A", nil).Gate(mem.New(), "")
			_ = get(a, "a")
			if second {
				_ = get(a, "a")
			}
		}},
		{"another result", "", "made two traces", func(r *Run, second bool) {
			j := mem.New()
			if second {
				_, _ = j.Create(context.Background(), "a", nil)
			}
			_ = create(r.Process("A", nil).Gate(j, ""), "a")
		}},
		{"another time", "", "made two traces", func(r *Run, second bool) {
			if second {
				time.Sleep(time.Nanosecond)
			}
			_ = get(r.Process("A", nil).Gate(mem.New(), ""), "a")
		}},
		{"another result of a landing at the heal", "1:hold", "made two traces", func(r *Run, second bool) {
			j := mem.New()
			_ = create(r.Process("A", nil).Gate(j, ""), "a")
			if second {
				_, _ = j.Create(context.Background(), "a", nil)
			}
			r.Heal()
			time.Sleep(time.Second)
		}},
		{"a failure of the second run alone", "", "its second run: an acknowledged write is lost", func(r *Run, second bool) {
			_ = get(r.Process("A", nil).Gate(mem.New(), ""), "a")
			if second {
				r.Errorf("an acknowledged write is lost")
			}
		}},
	} {
		var runs atomic.Int32
		e := &explorer{opts: Options{Twice: true}}
		res := e.one(t, mustParse(t, c.schedule), nil, func(r *Run) { c.scenario(r, runs.Add(1) == 2) })
		if len(res.failures) != 1 || !strings.Contains(res.failures[0], c.says) {
			t.Errorf("%s: the two runs were reported as %q", c.name, res.failures)
		}
	}
}

func TestARunIsComparedWithItsParentByEverythingBeforeItsDeparture(t *testing.T) {
	faults := []choice{{kind: fail}, {kind: hold}}
	trace := func(change func(first, landing, second *Step)) []Step {
		first := Step{N: 1, At: time.Millisecond, Call: "A1:get:a", Did: choice{kind: answer}, Result: "ok", Choices: faults}
		landing := Step{Note: "stall", At: 2 * time.Millisecond, Call: "B1:get:a", Did: choice{kind: land}, Result: "ok"}
		second := Step{N: 2, At: 2 * time.Millisecond, Call: "A1:get:b", Did: choice{kind: answer}, Result: "ok", Choices: faults}
		change(&first, &landing, &second)
		return []Step{first, landing, second}
	}
	parent := &result{marks: marks(trace(func(_, _, _ *Step) {}))}
	for _, c := range []struct {
		name    string
		departs bool
		change  func(first, landing, second *Step)
	}{
		{"nothing", false, func(_, _, _ *Step) {}},
		{"the departure itself", false, func(_, _, second *Step) { second.Did = choice{kind: fail}; second.Result = "" }},
		{"a result", true, func(first, _, _ *Step) { first.Result = "not found" }},
		{"a choice made", true, func(first, _, _ *Step) { first.Did = choice{kind: fail} }},
		{"a stall's landing", true, func(_, landing, _ *Step) { landing.Result = "not found" }},
		{"an earlier time", true, func(first, _, _ *Step) { first.At++ }},
		{"the departure's time", true, func(_, _, second *Step) { second.At++ }},
		{"the departure's call", true, func(_, _, second *Step) { second.Call = "A1:get:c" }},
		{"the departure's choices", true, func(_, _, second *Step) { second.Choices = faults[:1] }},
	} {
		res := &result{s: mustParse(t, "2:fail"), marks: marks(trace(c.change))}
		if d := res.departsFrom(parent); (d != "") != c.departs {
			t.Errorf("with %s changed the run departs from its parent: %q, want %v", c.name, d, c.departs)
		}
	}
}
