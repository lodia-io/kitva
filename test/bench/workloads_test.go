package bench

import (
	"testing"
	"time"
)

func TestTheRestCountsTheAppendsOfThePutsAndTheRequestsOfTheRestApart(t *testing.T) {
	started := map[string]float64{"append": 3, "get": 20, "create": 1}
	before := map[string]float64{"append": 2003, "get": 25, "create": 1}
	after := map[string]float64{"append": 2003, "get": 55, "create": 1, "replace": 2, "trim": 0}
	f := restFigures(started, before, after, time.Minute)
	for name, want := range map[string]float64{"puts": 2000, "appends": 2000, "gets": 30, "gets_allowed": 32, "other_requests": 2} {
		if f[name] != want {
			t.Errorf("%s is %v, want %v", name, f[name], want)
		}
	}
}

func TestTheRestAllowsOneGetEveryLockRenewAndTwoOver(t *testing.T) {
	for rest, want := range map[time.Duration]float64{time.Minute: 32, 10 * time.Minute: 302} {
		if got := restFigures(nil, nil, nil, rest)["gets_allowed"]; got != want {
			t.Errorf("%v allows %v gets, want %v", rest, got, want)
		}
	}
}
func TestEveryBoundNamesAWorkloadAServerAndAFigureThatExist(t *testing.T) {
	byName := map[string]workload{}
	for _, w := range workloads() {
		byName[w.Name] = w
	}
	has := func(w workload, server, figure string) bool {
		for _, s := range w.Servers {
			if s.Key != server {
				continue
			}
			for _, f := range w.Figures {
				if f.Name == figure {
					return true
				}
			}
		}
		return false
	}
	names := map[string]bool{}
	for _, b := range Bounds {
		w, ok := byName[b.Workload]
		if !ok || !has(w, b.Server, b.Figure) {
			t.Errorf("%q: %s has no figure %s of %s", b.Name, b.Workload, b.Figure, b.Server)
			continue
		}
		if b.Ref.Figure != "" {
			server := b.Ref.Server
			if server == "" {
				server = b.Server
			}
			if !has(w, server, b.Ref.Figure) {
				t.Errorf("%q: %s has no figure %s of %s to hold it to", b.Name, b.Workload, b.Ref.Figure, server)
			}
		}
		if names[b.Name] {
			t.Errorf("two bounds are named %q", b.Name)
		}
		names[b.Name] = true
	}
}
