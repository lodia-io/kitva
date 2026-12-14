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

// Ref is what a bound holds a figure against: Factor times the same figure of another server, or another figure of the bound's own server when Server is empty, or Value when Figure is empty.
type Ref struct {
	Server string
	Figure string
	Factor float64
	Value  float64
}

// Bound holds the median over the rounds of a server's figure, by Cmp, to that of its Ref.
// Its Name says its factor.
type Bound struct {
	Name     string
	Workload string
	Server   string
	Figure   string
	Cmp      Cmp
	Ref      Ref
}

func etcd(figure string, factor float64) Ref {
	return Ref{Server: "etcd", Figure: figure, Factor: factor}
}

func own(figure string, factor float64) Ref { return Ref{Figure: figure, Factor: factor} }

func constant(v float64) Ref { return Ref{Value: v} }

var Bounds = []Bound{
	{"-memory: CPU a put from 1 client at most 0.75 of etcd's", "software", "kitva-memory", "put1_cpu_us", AtMost, etcd("put1_cpu_us", 0.75)},
	{"-memory: CPU a put from 32 clients at most 0.65 of etcd's", "software", "kitva-memory", "put32_cpu_us", AtMost, etcd("put32_cpu_us", 0.65)},
	{"-memory: CPU a get from 1 client at most 0.8 of etcd's", "software", "kitva-memory", "get1_cpu_us", AtMost, etcd("get1_cpu_us", 0.8)},
	{"-memory: CPU a get from 32 clients at most 0.7 of etcd's", "software", "kitva-memory", "get32_cpu_us", AtMost, etcd("get32_cpu_us", 0.7)},
	{"-memory: puts a second from 1 client at least 1.2 of etcd's", "software", "kitva-memory", "put1_rps", AtLeast, etcd("put1_rps", 1.2)},
	{"-memory: puts a second from 32 clients at least 1.4 of etcd's", "software", "kitva-memory", "put32_rps", AtLeast, etcd("put32_rps", 1.4)},
	{"-memory: gets a second from 1 client at least 1.1 of etcd's", "software", "kitva-memory", "get1_rps", AtLeast, etcd("get1_rps", 1.1)},
	{"-memory: gets a second from 32 clients at least 1.2 of etcd's", "software", "kitva-memory", "get32_rps", AtLeast, etcd("get32_rps", 1.2)},
	{"mem://: CPU a put from 1 client at most 0.85 of etcd's", "software", "kitva-mem", "put1_cpu_us", AtMost, etcd("put1_cpu_us", 0.85)},
	{"mem://: CPU a put from 32 clients at most 1 of etcd's", "software", "kitva-mem", "put32_cpu_us", AtMost, etcd("put32_cpu_us", 1)},
	{"mem://: CPU a get from 1 client at most 0.85 of etcd's", "software", "kitva-mem", "get1_cpu_us", AtMost, etcd("get1_cpu_us", 0.85)},
	{"mem://: CPU a get from 32 clients at most 0.7 of etcd's", "software", "kitva-mem", "get32_cpu_us", AtMost, etcd("get32_cpu_us", 0.7)},
	{"mem://: puts a second from 1 client at least 1.1 of etcd's", "software", "kitva-mem", "put1_rps", AtLeast, etcd("put1_rps", 1.1)},
	{"mem://: puts a second from 32 clients at least 1 of etcd's", "software", "kitva-mem", "put32_rps", AtLeast, etcd("put32_rps", 1)},
	{"mem://: gets a second from 1 client at least 1.1 of etcd's", "software", "kitva-mem", "get1_rps", AtLeast, etcd("get1_rps", 1.1)},
	{"mem://: gets a second from 32 clients at least 1.2 of etcd's", "software", "kitva-mem", "get32_rps", AtLeast, etcd("get32_rps", 1.2)},
	{"file://: puts a second from 1 client at least 0.75 of etcd's", "disk", "kitva-file", "put1_rps", AtLeast, etcd("put1_rps", 0.75)},
	{"-memory: resident memory after the writes at most 0.75 of etcd's", "tenant", "kitva-memory", "rss_writes_mib", AtMost, etcd("rss_writes_mib", 0.75)},
	{"-memory: resident memory after the compaction at most 0.75 of etcd's", "tenant", "kitva-memory", "rss_compact_mib", AtMost, etcd("rss_compact_mib", 0.75)},
	{"file://: resident memory after the writes at most 0.75 of etcd's", "tenant", "kitva-file", "rss_writes_mib", AtMost, etcd("rss_writes_mib", 0.75)},
	{"file://: resident memory after the compaction at most 0.75 of etcd's", "tenant", "kitva-file", "rss_compact_mib", AtMost, etcd("rss_compact_mib", 0.75)},
	{"-memory: resident memory after the compaction at most 2 of its own when empty", "tenant", "kitva-memory", "rss_compact_mib", AtMost, own("rss_empty_mib", 2)},
	{"file://: resident memory after the compaction at most 2 of its own when empty", "tenant", "kitva-file", "rss_compact_mib", AtMost, own("rss_empty_mib", 2)},
	{"at rest: no request but a get", "rest", "kitva-mem", "other_requests", AtMost, constant(0)},
	{"at rest: no more gets than one every -lock-renew and two over", "rest", "kitva-mem", "gets", AtMost, own("gets_allowed", 1)},
	{"at rest: one append for each put before it", "rest", "kitva-mem", "appends", Equal, own("puts", 1)},
}

// boundsOn returns the bounds that say something on the system goos.
// On macOS what Go has given back still counts as resident, so a server's memory is not held to its own when empty there.
func boundsOn(goos string) []Bound {
	if goos != "darwin" {
		return Bounds
	}
	return slices.DeleteFunc(slices.Clone(Bounds), func(b Bound) bool { return b.Workload == "tenant" && b.Ref.Server == "" })
}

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
// A bound that names a server or a figure no round has, a server without a figure, or a figure without a factor is an error, not a pass.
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
		limit, err := limitOf(b, rounds)
		if err != nil {
			return nil, fmt.Errorf("bound %q: %w", b.Name, err)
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

func limitOf(b Bound, rounds []Round) (float64, error) {
	ref := b.Ref
	if ref.Figure == "" {
		if ref.Server != "" {
			return 0, fmt.Errorf("the ref names the server %q and no figure", ref.Server)
		}
		return ref.Value, nil
	}
	if ref.Factor <= 0 {
		return 0, fmt.Errorf("the ref to %q has the factor %v, want more than 0", ref.Figure, ref.Factor)
	}
	server := ref.Server
	if server == "" {
		server = b.Server
	}
	m, err := median(rounds, server, ref.Figure)
	return m * ref.Factor, err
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
