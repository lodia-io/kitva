package bench

// Round is one pass of every server of a workload through its loads.
type Round struct {
	Workload string                        `json:"workload"`
	Index    int                           `json:"index"`
	Order    []string                      `json:"order"`
	Figures  map[string]map[string]float64 `json:"figures"`
}

// rotate turns servers left by n places, so that each round starts with another one.
func rotate(servers []string, n int) []string {
	out := make([]string, len(servers))
	for i := range servers {
		out[i] = servers[(i+n)%len(servers)]
	}
	return out
}

// settle checks the bounds on the medians of rounds rounds.
// With retry, a bound that is broken is measured again over as many rounds more, and stays broken only if the median of all the rounds breaks it too, as CockroachDB's gate retries.
// run runs n rounds, the first numbered from.
func settle(workload string, bounds []Bound, rounds int, retry bool, run func(from, n int) ([]Round, error)) ([]Round, []Verdict, error) {
	all, err := run(0, rounds)
	if err != nil {
		return all, nil, err
	}
	first, err := Evaluate(workload, bounds, all)
	if err != nil || !retry || len(broken(first)) == 0 {
		return all, first, err
	}
	more, err := run(rounds, rounds)
	all = append(all, more...)
	if err != nil {
		return all, nil, err
	}
	again, err := Evaluate(workload, bounds, all)
	if err != nil {
		return all, nil, err
	}
	for i, v := range first {
		if v.Held {
			again[i] = v
		}
	}
	return all, again, nil
}
