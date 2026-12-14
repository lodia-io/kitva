package bench

import (
	"fmt"
	"slices"
)

type Cmp int

const (
	AtMost Cmp = iota
	AtLeast
	Equal
)

func (c Cmp) String() string {
	switch c {
	case AtMost:
		return "at most"
	case AtLeast:
		return "at least"
	default:
		return "equal to"
	}
}

// Ref is what a bound holds a figure against: the same figure of another server, another figure of the bound's own server when Server is empty, or Value when Figure is empty.
type Ref struct {
	Server string
	Figure string
	Value  float64
}

// Bound holds the median over the rounds of a server's figure, by Cmp, to that of its Ref.
type Bound struct {
	Name     string
	Workload string
	Server   string
	Figure   string
	Cmp      Cmp
	Ref      Ref
}

func etcd(figure string) Ref { return Ref{Server: "etcd", Figure: figure} }

func own(figure string) Ref { return Ref{Figure: figure} }

func constant(v float64) Ref { return Ref{Value: v} }

var Bounds []Bound

type Verdict struct {
	Bound        Bound
	Rounds       int
	Value, Limit float64
	Held         bool
}

func (v Verdict) String() string {
	state := "held"
	if !v.Held {
		state = "BROKEN"
	}
	return fmt.Sprintf("%s: %s: median %s over %d rounds, want %s %s", state, v.Bound.Name, num(v.Value), v.Rounds, v.Bound.Cmp, num(v.Limit))
}

// Evaluate checks the bounds of workload against the medians of its rounds.
// A bound that names a server or a figure no round has is an error, not a pass.
func Evaluate(workload string, bounds []Bound, rounds []Round) ([]Verdict, error) {
	var verdicts []Verdict
	for _, b := range bounds {
		if b.Workload != workload {
			continue
		}
		value, err := median(rounds, b.Server, b.Figure)
		if err != nil {
			return nil, fmt.Errorf("bound %q: %w", b.Name, err)
		}
		limit := b.Ref.Value
		if b.Ref.Figure != "" {
			server := b.Ref.Server
			if server == "" {
				server = b.Server
			}
			if limit, err = median(rounds, server, b.Ref.Figure); err != nil {
				return nil, fmt.Errorf("bound %q: %w", b.Name, err)
			}
		}
		v := Verdict{Bound: b, Rounds: len(rounds), Value: value, Limit: limit}
		switch b.Cmp {
		case AtMost:
			v.Held = value <= limit
		case AtLeast:
			v.Held = value >= limit
		case Equal:
			v.Held = value == limit
		}
		verdicts = append(verdicts, v)
	}
	return verdicts, nil
}

func broken(verdicts []Verdict) []Verdict {
	return slices.DeleteFunc(slices.Clone(verdicts), func(v Verdict) bool { return v.Held })
}

func median(rounds []Round, server, figure string) (float64, error) {
	values := figureOf(rounds, server, figure)
	if len(values) == 0 {
		return 0, fmt.Errorf("no round has the figure %q of %q", figure, server)
	}
	slices.Sort(values)
	n := len(values)
	if n%2 == 1 {
		return values[n/2], nil
	}
	return (values[n/2-1] + values[n/2]) / 2, nil
}

func figureOf(rounds []Round, server, figure string) []float64 {
	var values []float64
	for _, r := range rounds {
		if v, ok := r.Figures[server][figure]; ok {
			values = append(values, v)
		}
	}
	return values
}
