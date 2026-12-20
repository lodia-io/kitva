package storage

import (
	"fmt"
	"slices"
	"testing"
)

const (
	etcd3  = "k8s.io/apiserver/pkg/storage/etcd3"
	cacher = "k8s.io/apiserver/pkg/storage/cacher"
	other  = "k8s.io/apiserver/pkg/registry/generic/registry"
)

func passing() []Run {
	var runs []Run
	for _, pin := range Packages {
		r := Run{Package: pin.Package}
		for i := range pin.Tests {
			name := fmt.Sprintf("Test%d", i)
			r.Listed = append(r.Listed, name)
			r.Events = append(r.Events, Event{Action: "pass", Test: name})
		}
		for _, s := range Skips {
			if s.Package == pin.Package {
				r.Events = append(r.Events, Event{Action: "skip", Test: s.Name})
			}
		}
		runs = append(runs, r)
	}
	return runs
}

func of(runs []Run, pkg string) *Run {
	return &runs[slices.IndexFunc(runs, func(r Run) bool { return r.Package == pkg })]
}

func setAction(r *Run, test, action string) {
	r.Events[slices.IndexFunc(r.Events, func(e Event) bool { return e.Test == test })].Action = action
}

func TestCheck(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(runs []Run) []Run
		want   []string
	}{
		{name: "a run as pinned", change: func(runs []Run) []Run { return runs }},
		{name: "no package ran", change: func([]Run) []Run { return nil }, want: []string{
			etcd3 + " did not run", cacher + " did not run", cacher + "/delegator did not run",
			"k8s.io/apiserver/pkg/storage/storagebackend/factory did not run", other + " did not run",
		}},
		{name: "a pinned package that did not run", change: func(runs []Run) []Run {
			return slices.DeleteFunc(runs, func(r Run) bool { return r.Package == cacher })
		}, want: []string{cacher + " did not run"}},
		{name: "a package that ran and is not pinned", change: func(runs []Run) []Run {
			return append(runs, Run{Package: "example.com/other"})
		}, want: []string{"example.com/other ran and is not expected to"}},
		{name: "a package that lists fewer tests than pinned", change: func(runs []Run) []Run {
			r := of(runs, etcd3)
			r.Listed = r.Listed[1:]
			return runs
		}, want: []string{etcd3 + " lists 77 tests, expected 78"}},
		{name: "a package that lists more tests than pinned", change: func(runs []Run) []Run {
			r := of(runs, etcd3)
			r.Listed = append(r.Listed, "TestExtra")
			r.Events = append(r.Events, Event{Action: "pass", Test: "TestExtra"})
			return runs
		}, want: []string{etcd3 + " lists 79 tests, expected 78"}},
		{name: "a listed test with no result", change: func(runs []Run) []Run {
			r := of(runs, etcd3)
			r.Events = slices.DeleteFunc(r.Events, func(e Event) bool { return e.Test == "Test0" })
			return runs
		}, want: []string{etcd3 + " Test0 has no result"}},
		{name: "a test that started and has no result", change: func(runs []Run) []Run {
			setAction(of(runs, etcd3), "Test0", "run")
			return runs
		}, want: []string{etcd3 + " Test0 has no result"}},
		{name: "a subtest's result in place of its parent's", change: func(runs []Run) []Run {
			r := of(runs, etcd3)
			r.Events = slices.DeleteFunc(r.Events, func(e Event) bool { return e.Test == "Test0" })
			r.Events = append(r.Events, Event{Action: "pass", Test: "Test0/sub"})
			return runs
		}, want: []string{etcd3 + " Test0 has no result"}},
		{name: "a test that fails and a binary that exits 1", change: func(runs []Run) []Run {
			r := of(runs, etcd3)
			setAction(r, "Test3", "fail")
			r.Status = 1
			return runs
		}, want: []string{etcd3 + " Test3 failed"}},
		{name: "a test that fails and a binary that exits 0", change: func(runs []Run) []Run {
			setAction(of(runs, etcd3), "Test3", "fail")
			return runs
		}, want: []string{etcd3 + " exited 0 with 1 failed tests", etcd3 + " Test3 failed"}},
		{name: "a binary that exits 1 with no test failed", change: func(runs []Run) []Run {
			of(runs, etcd3).Status = 1
			return runs
		}, want: []string{etcd3 + " exited 1 and no test failed"}},
		{name: "a binary that exits 2 once every test has a result", change: func(runs []Run) []Run {
			of(runs, etcd3).Status = 2
			return runs
		}, want: []string{etcd3 + "'s test binary crashed: exit status 2"}},
		{name: "a binary killed by a signal", change: func(runs []Run) []Run {
			of(runs, etcd3).Status = -1
			return runs
		}, want: []string{etcd3 + "'s test binary crashed: exit status -1"}},
		{name: "a test that skips and is not pinned", change: func(runs []Run) []Run {
			setAction(of(runs, etcd3), "Test5", "skip")
			return runs
		}, want: []string{etcd3 + " Test5 skipped and is not expected to"}},
		{name: "a pinned skip in another package", change: func(runs []Run) []Run {
			r := of(runs, other)
			r.Events = append(r.Events, Event{Action: "skip", Test: Skips[0].Name})
			return runs
		}, want: []string{other + " " + Skips[0].Name + " skipped and is not expected to"}},
		{name: "a pinned skip that does not skip", change: func(runs []Run) []Run {
			r := of(runs, Skips[0].Package)
			r.Events = slices.DeleteFunc(r.Events, func(e Event) bool { return e.Test == Skips[0].Name })
			return runs
		}, want: []string{Skips[0].Package + " " + Skips[0].Name + " is expected to skip and did not"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Check(tc.change(passing())); !slices.Equal(got, tc.want) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
