package bench

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
)

type result struct {
	workload workload
	rounds   []Round
	verdicts []Verdict
	err      error
}

func num(v float64) string {
	if math.Abs(v) >= 1000 {
		return fmt.Sprintf("%.0f", v)
	}
	return strconv.FormatFloat(v, 'g', 4, 64)
}

func summary(f map[string]float64) string {
	var parts []string
	for name, v := range f {
		parts = append(parts, name+"="+num(v))
	}
	slices.Sort(parts)
	return strings.Join(parts, " ")
}

func stats(rounds []Round, server, figure string) (med, low, high float64, ok bool) {
	values := figureOf(rounds, server, figure)
	if len(values) == 0 {
		return 0, 0, 0, false
	}
	med, _ = median(rounds, server, figure)
	return med, slices.Min(values), slices.Max(values), true
}

func markdown(results []result) string {
	var b strings.Builder
	for _, r := range results {
		fmt.Fprintf(&b, "### %s\n\n%d rounds, medians with the lowest and highest round.\n\n", r.workload.Name, len(r.rounds))
		b.WriteString("| figure | server | median | lowest | highest | etcd median | etcd lowest | etcd highest | ratio |\n|---|---|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, f := range r.workload.Figures {
			for _, s := range r.workload.Servers {
				med, low, high, ok := stats(r.rounds, s.Key, f.Name)
				if !ok {
					continue
				}
				label := f.Label
				if f.Unit != "" {
					label += ", " + f.Unit
				}
				fmt.Fprintf(&b, "| %s | %s | %s | %s | %s |", label, s.Label, num(med), num(low), num(high))
				if em, el, eh, ok := stats(r.rounds, "etcd", f.Name); ok && s.Key != "etcd" {
					ratio := "-"
					if em != 0 {
						ratio = fmt.Sprintf("%.2f", med/em)
					}
					fmt.Fprintf(&b, " %s | %s | %s | %s |\n", num(em), num(el), num(eh), ratio)
				} else {
					b.WriteString(" | | | |\n")
				}
			}
		}
		b.WriteString("\n")
		if r.err != nil {
			fmt.Fprintf(&b, "The workload ended with an error: %s\n\n", firstLine(r.err))
			continue
		}
		if len(r.verdicts) == 0 {
			b.WriteString("No bound yet.\n\n")
			continue
		}
		b.WriteString("| bound | rounds | median | | held to | held |\n|---|---:|---:|---|---:|---|\n")
		for _, v := range r.verdicts {
			held := "yes"
			if !v.Held {
				held = "**NO**"
			}
			fmt.Fprintf(&b, "| %s | %d | %s | %s | %s | %s |\n", v.Bound.Name, v.Rounds, num(v.Value), v.Bound.Cmp, num(v.Limit), held)
		}
		b.WriteString("\n")
	}
	return b.String()
}

func firstLine(err error) string {
	line, _, _ := strings.Cut(err.Error(), "\n")
	return line
}

type document struct {
	Commit  string  `json:"commit"`
	Cores   int     `json:"cores"`
	OS      string  `json:"os"`
	Arch    string  `json:"arch"`
	Nightly bool    `json:"nightly"`
	Rounds  []Round `json:"rounds"`
}

// publish writes the report of the results so far and appends the last of them to the step summary, so that a run that ends before its last workload keeps what it measured.
func publish(dir, stepSummary, commit string, nightly bool, results []result) error {
	if err := writeReport(dir, commit, nightly, results); err != nil {
		return err
	}
	if stepSummary == "" {
		return nil
	}
	f, err := os.OpenFile(stepSummary, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600) //nolint:gosec // GITHUB_STEP_SUMMARY names a file of the runner
	if err != nil {
		return err
	}
	defer f.Close()
	text := markdown(results[len(results)-1:])
	if len(results) == 1 {
		text = "## Benchmark\n\n" + text
	}
	_, err = f.WriteString(text)
	return err
}

func writeReport(dir, commit string, nightly bool, results []result) error {
	doc := document{Commit: commit, Cores: runtime.NumCPU(), OS: runtime.GOOS, Arch: runtime.GOARCH, Nightly: nightly}
	for _, r := range results {
		doc.Rounds = append(doc.Rounds, r.rounds...)
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "report.md"), []byte(markdown(results)), 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "rounds.json"), append(raw, '\n'), 0o600)
}
