package storage

import (
	"fmt"
	"slices"
)

type Event struct {
	Action string
	Test   string
	Output string
}

type Run struct {
	Package string
	// Listed are the top-level tests the binary lists, benchmarks left out.
	Listed []string
	Events []Event
	Status int
}

func Check(runs []Run) []string {
	var problems []string
	ran := map[string]Run{}
	for _, r := range runs {
		ran[r.Package] = r
		if !slices.ContainsFunc(Packages, func(p Pin) bool { return p.Package == r.Package }) {
			problems = append(problems, r.Package+" ran and is not expected to")
		}
	}
	for _, pin := range Packages {
		r, ok := ran[pin.Package]
		if !ok {
			problems = append(problems, pin.Package+" did not run")
			continue
		}
		if len(r.Listed) != pin.Tests {
			problems = append(problems, fmt.Sprintf("%s lists %d tests, expected %d", r.Package, len(r.Listed), pin.Tests))
		}
	}

	skipped := map[Test]bool{}
	var failed []Test
	var missing []string
	for _, r := range runs {
		results := map[string]bool{}
		var failures int
		for _, e := range r.Events {
			if e.Test == "" {
				continue
			}
			switch e.Action {
			case "pass", "fail", "skip":
				results[e.Test] = true
			}
			switch e.Action {
			case "skip":
				skipped[Test{r.Package, e.Test}] = true
			case "fail":
				failures++
				failed = append(failed, Test{r.Package, e.Test})
			}
		}
		switch {
		case r.Status == 0 && failures > 0:
			problems = append(problems, fmt.Sprintf("%s exited 0 with %d failed tests", r.Package, failures))
		case r.Status == 1 && failures == 0:
			problems = append(problems, r.Package+" exited 1 and no test failed")
		case r.Status != 0 && r.Status != 1:
			problems = append(problems, fmt.Sprintf("%s's test binary crashed: exit status %d", r.Package, r.Status))
		}
		for _, name := range r.Listed {
			if !results[name] {
				missing = append(missing, r.Package+" "+name+" has no result")
			}
		}
	}
	slices.Sort(missing)
	problems = append(problems, missing...)

	var unexpected, unseen []string
	for s := range skipped {
		if !slices.Contains(Skips, s) {
			unexpected = append(unexpected, s.Package+" "+s.Name+" skipped and is not expected to")
		}
	}
	for _, s := range Skips {
		if _, ok := ran[s.Package]; ok && !skipped[s] {
			unseen = append(unseen, s.Package+" "+s.Name+" is expected to skip and did not")
		}
	}
	slices.Sort(unexpected)
	slices.Sort(unseen)
	problems = append(problems, unexpected...)
	problems = append(problems, unseen...)

	var failures []string
	for _, f := range failed {
		failures = append(failures, f.Package+" "+f.Name+" failed")
	}
	slices.Sort(failures)
	return append(problems, failures...)
}
