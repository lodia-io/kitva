package robustness

import (
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

var lowCheckpointSegments = []int{20, 100}

type filter struct {
	profile, failpoint string
	processes          int
}

func filterFromEnv(t *testing.T) filter {
	f := filter{profile: os.Getenv("KITVA_ROBUSTNESS_PROFILE"), failpoint: os.Getenv("KITVA_ROBUSTNESS_FAILPOINT")}
	if v := os.Getenv("KITVA_ROBUSTNESS_PROCESSES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n != 1 && n != 3 {
			t.Fatalf("KITVA_ROBUSTNESS_PROCESSES=%q: want 1 or 3", v)
		}
		f.processes = n
	}
	return f
}

// draws says whether the draw may pick fp for a cluster of the given size.
func (f filter) draws(fp Failpoint, processes int) bool {
	// @todo draw them with one process again once etcd's validator gives a failed delete that persisted a return time,
	// or once the runner holds such a validation (todo.md, the robustness harness)
	if _, ok := fp.(flaky); ok && processes == 1 && f.failpoint == "" {
		return false
	}
	return fp.Available(processes)
}

func draw(t *testing.T, rng *rand.Rand, profiles []Profile, f filter) Scenario {
	t.Helper()
	if f.profile != "" {
		profiles = slices.DeleteFunc(slices.Clone(profiles), func(p Profile) bool { return p.Name != f.profile })
	}
	var failpoints []Failpoint
	for _, fp := range Failpoints {
		if f.failpoint == "" || f.failpoint == fp.Name() {
			failpoints = append(failpoints, fp)
		}
	}
	var sizes []int
	for _, n := range []int{1, 3} {
		if f.processes == 0 || f.processes == n {
			if f.failpoint == "none" || slices.ContainsFunc(failpoints, func(fp Failpoint) bool { return f.draws(fp, n) }) {
				sizes = append(sizes, n)
			}
		}
	}
	if len(profiles) == 0 || len(sizes) == 0 {
		t.Fatalf("no scenario has profile %q, failpoint %q and %d processes", f.profile, f.failpoint, f.processes)
	}
	s := Scenario{Profile: profiles[rng.IntN(len(profiles))], Processes: sizes[rng.IntN(len(sizes))]}
	if rng.IntN(2) == 0 {
		s.CheckpointSegments = lowCheckpointSegments[rng.IntN(len(lowCheckpointSegments))]
	}
	if f.failpoint != "none" {
		available := slices.DeleteFunc(slices.Clone(failpoints), func(fp Failpoint) bool { return !f.draws(fp, s.Processes) })
		s.Failpoint = available[rng.IntN(len(available))]
	}
	return s
}

func TestTheDrawReachesEveryScenario(t *testing.T) {
	type pick struct {
		processes int
		failpoint string
	}
	profiles := Profiles(t)
	rng := rand.New(rand.NewPCG(1, 2))
	gotProfiles, gotSegments, gotPicks := map[string]bool{}, map[int]bool{}, map[pick]bool{}
	for range 2000 {
		s := draw(t, rng, profiles, filter{})
		failpoint := "NoFailpoint"
		if s.Failpoint != nil {
			failpoint = s.Failpoint.Name()
		}
		gotProfiles[s.Profile.Name] = true
		gotSegments[s.CheckpointSegments] = true
		gotPicks[pick{s.Processes, failpoint}] = true
	}
	wantProfiles, wantPicks := map[string]bool{}, map[pick]bool{}
	for _, p := range profiles {
		wantProfiles[p.Name] = true
	}
	for _, n := range []int{1, 3} {
		for _, fp := range Failpoints {
			if fp.Available(n) {
				wantPicks[pick{n, fp.Name()}] = true
			}
		}
	}
	delete(wantPicks, pick{1, "LoseTheWritersAnswers"})
	delete(wantPicks, pick{1, "RefuseTheWritersCalls"})
	require.Equal(t, wantProfiles, gotProfiles)
	require.Equal(t, map[int]bool{0: true, 20: true, 100: true}, gotSegments)
	require.Equal(t, wantPicks, gotPicks)
	require.Len(t, gotPicks, 12)
}

func TestNamingAFailpointDrawsItWithOneProcessToo(t *testing.T) {
	profiles := Profiles(t)
	rng := rand.New(rand.NewPCG(1, 2))
	for _, name := range []string{"LoseTheWritersAnswers", "RefuseTheWritersCalls"} {
		processes := map[int]bool{}
		for range 200 {
			s := draw(t, rng, profiles, filter{failpoint: name})
			require.Equal(t, name, s.Failpoint.Name())
			processes[s.Processes] = true
		}
		require.Equal(t, map[int]bool{1: true, 3: true}, processes, name)
	}
}

func TestRobustness(t *testing.T) {
	binary := kitvaBinary(t)
	profiles := Profiles(t)
	f := filterFromEnv(t)
	var bound time.Duration
	if v := os.Getenv("KITVA_ROBUSTNESS_FOR"); v != "" {
		var err error
		if bound, err = time.ParseDuration(v); err != nil {
			t.Fatalf("KITVA_ROBUSTNESS_FOR=%q: %v", v, err)
		}
	}
	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1))
	start, count := time.Now(), 0
	for count == 0 || time.Since(start) < bound {
		s := draw(t, rng, profiles, f)
		count++
		t.Logf("scenario %d at %v: %s", count, time.Since(start).Round(time.Second), s.Name())
		if !t.Run(s.Name(), func(t *testing.T) { Run(t.Context(), t, zaptest.NewLogger(t), s, binary) }) {
			t.Fatalf("scenario %d, %s, failed after %v", count, s.Name(), time.Since(start).Round(time.Second))
		}
	}
	t.Logf("%d scenarios in %v with no violation", count, time.Since(start).Round(time.Second))
}
