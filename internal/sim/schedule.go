package sim

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

type kind uint8

const (
	answer kind = iota
	instead
	fail
	lose
	strand
	rot
	garble
	outage
	hold
	drop
	stall
	kill
	pause
	land
	resume
	nth
)

var kinds = [...]string{answer: "answer", instead: "call", fail: "fail", lose: "lose", strand: "strand", rot: "rot", garble: "garble", outage: "outage", hold: "hold", drop: "drop", stall: "stall", kill: "kill", pause: "pause", land: "land", resume: "resume", nth: "nth"}

// choice is what a step does: answer is the default; instead and land name a call, as <process>:<operation>:<key>,
// and resume a process. nth is the choice of that number, from 1, among those the step turns out to have besides the
// default: the search names a run's children so before they run, and the run puts the choice itself in its place.
type choice struct {
	kind   kind
	target string
}

func (c choice) String() string {
	if c.target == "" {
		return kinds[c.kind]
	}
	return kinds[c.kind] + "=" + c.target
}

type departure struct {
	step   int
	choice choice
}

// schedule is a run's departures from the default, in the order of their steps, written as 12:lose,40:pause.
type schedule []departure

func (s schedule) String() string {
	parts := make([]string, len(s))
	for i, d := range s {
		parts[i] = strconv.Itoa(d.step) + ":" + d.choice.String()
	}
	return strings.Join(parts, ",")
}

func (s schedule) at(step int) *departure {
	for i := range s {
		if s[i].step == step {
			return &s[i]
		}
	}
	return nil
}

func (s schedule) last() int {
	if len(s) == 0 {
		return 0
	}
	return s[len(s)-1].step
}

func (s schedule) with(step int, c choice) schedule {
	return append(slices.Clip(s), departure{step: step, choice: c})
}

func parse(text string) (schedule, error) {
	var s schedule
	for part := range strings.SplitSeq(text, ",") {
		at, what, ok := strings.Cut(strings.TrimSpace(part), ":")
		step, err := strconv.Atoi(at)
		if !ok || err != nil || step < 1 {
			return nil, fmt.Errorf("sim: %q is not a departure, <step>:<choice>", part)
		}
		name, target, _ := strings.Cut(what, "=")
		k := slices.Index(kinds[:], name)
		switch {
		case k <= int(answer):
			return nil, fmt.Errorf("sim: %q names no departure", what)
		case (kind(k) == instead || kind(k) == land || kind(k) == resume || kind(k) == nth) != (target != ""):
			return nil, fmt.Errorf("sim: %q: call, land, resume and nth name what they act on, and only they", what)
		case len(s) > 0 && step <= s.last():
			return nil, fmt.Errorf("sim: the departures of %q are not in the order of their steps", text)
		}
		s = append(s, departure{step: step, choice: choice{kind: kind(k), target: target}})
	}
	return s, nil
}
