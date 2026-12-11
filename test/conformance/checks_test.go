package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"sigs.k8s.io/yaml"
)

// A check reads the artifacts of a run in dir and returns what it found, when it holds, and the problems it found.
type check func(dir string) (found string, problems []string)

var checks = []check{
	checkList,
	checkNodes,
	checkHydrophone,
	checkSpecs,
	checkFlags,
	checkKitvaLog,
	checkContainer,
	checkJournal,
	checkMetrics,
}

func firstLine(dir, name string) string {
	data, _ := os.ReadFile(filepath.Join(dir, name))
	line, _, _ := strings.Cut(string(data), "\n")
	return line
}

func lines(data []byte) []string {
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

func codenames(dir string) ([]string, error) {
	data, err := os.ReadFile(filepath.Join(dir, "conformance.yaml"))
	if err != nil {
		return nil, err
	}
	var specs []struct {
		Codename string `json:"codename"`
	}
	if err := yaml.Unmarshal(data, &specs); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(specs))
	for _, s := range specs {
		names = append(names, s.Codename)
	}
	return names, nil
}

func checkList(dir string) (string, []string) {
	data, err := os.ReadFile(filepath.Join(dir, "conformance.yaml"))
	if sum := sha256.Sum256(data); err != nil || hex.EncodeToString(sum[:]) != conformanceSHA256 {
		return "", []string{fmt.Sprintf("conformance.yaml is missing or is not the file of %s (SHA-256 %s)", kubernetesVersion, conformanceSHA256)}
	}
	names, err := codenames(dir)
	if err != nil || len(names) == 0 {
		return "", []string{fmt.Sprintf("conformance.yaml holds no codenames: %v", err)}
	}
	return fmt.Sprintf("%d specs on the conformance list of %s", len(names), kubernetesVersion), nil
}

func checkNodes(dir string) (string, []string) {
	data, _ := os.ReadFile(filepath.Join(dir, "nodes.txt"))
	versions := lines(data)
	if len(versions) != 3 || slices.ContainsFunc(versions, func(v string) bool { return v != kubernetesVersion }) {
		return "", []string{fmt.Sprintf("the nodes are not three at %s: %q", kubernetesVersion, versions)}
	}
	return "three nodes at " + kubernetesVersion, nil
}

func checkHydrophone(dir string) (string, []string) {
	if status := firstLine(dir, "hydrophone.exit"); status != "0" {
		return "", []string{fmt.Sprintf("hydrophone did not exit 0: hydrophone.exit is %q", status)}
	}
	return "hydrophone exited 0", nil
}

type junitReport struct {
	Failures string       `xml:"failures,attr"`
	Errors   string       `xml:"errors,attr"`
	Suites   []junitSuite `xml:"testsuite"`
}

type junitSuite struct {
	Properties []struct {
		Name  string `xml:"name,attr"`
		Value string `xml:"value,attr"`
	} `xml:"properties>property"`
	Cases []junitCase `xml:"testcase"`
}

type junitCase struct {
	Name    string    `xml:"name,attr"`
	Status  string    `xml:"status,attr"`
	Failure *struct{} `xml:"failure"`
	Error   *struct{} `xml:"error"`
	Skipped *struct {
		Message string `xml:"message,attr"`
	} `xml:"skipped"`
}

const shown = 5

func someOf(specs map[string]int) string {
	names := slices.Sorted(maps.Keys(specs))
	if len(names) <= shown {
		return strings.Join(names, "; ")
	}
	return fmt.Sprintf("%s; and %d more", strings.Join(names[:shown], "; "), len(names)-shown)
}

// checkSpecs requires the specs that passed in ginkgo's JUnit report to be the conformance list's, each once, and no spec
// to have failed, errored or been skipped at run time; a spec off the list that ginkgo skipped by the focus is no problem.
func checkSpecs(dir string) (string, []string) {
	names, err := codenames(dir)
	if err != nil || len(names) == 0 {
		return "", nil
	}
	reports, _ := filepath.Glob(filepath.Join(dir, "junit_*.xml"))
	if len(reports) != 1 {
		return "", []string{fmt.Sprintf("expected one JUnit report junit_*.xml, found %d", len(reports))}
	}
	data, err := os.ReadFile(reports[0])
	var report junitReport
	if err == nil {
		err = xml.Unmarshal(data, &report)
	}
	if err != nil {
		return "", []string{fmt.Sprintf("%s cannot be read: %v", filepath.Base(reports[0]), err)}
	}

	var problems []string
	for _, suite := range report.Suites {
		for _, p := range suite.Properties {
			if p.Name == "SuiteSucceeded" && p.Value != "true" {
				problems = append(problems, "ginkgo's SuiteSucceeded is not true")
			}
		}
	}
	if report.Failures != "0" || report.Errors != "0" {
		problems = append(problems, fmt.Sprintf("the report counts %q failures and %q errors", report.Failures, report.Errors))
	}
	passed := map[string]int{}
	for _, suite := range report.Suites {
		for _, c := range suite.Cases {
			switch {
			case c.Failure != nil || c.Error != nil:
				problems = append(problems, "failed: "+c.Name)
			case c.Skipped != nil && c.Skipped.Message != "skipped":
				problems = append(problems, fmt.Sprintf("skipped at run time (%s): %s", c.Skipped.Message, c.Name))
			case c.Skipped != nil && strings.Contains(c.Name, "[Conformance]"):
				problems = append(problems, "a conformance spec did not run: "+c.Name)
			case c.Skipped != nil:
			case c.Status != "passed":
				problems = append(problems, fmt.Sprintf("status %s: %s", c.Status, c.Name))
			default:
				if spec, ok := strings.CutPrefix(c.Name, "[It] "); ok {
					passed[spec]++
				}
			}
		}
	}

	missing, extra := map[string]int{}, maps.Clone(passed)
	for _, name := range names {
		if extra[name] > 0 {
			extra[name]--
		} else {
			missing[name]++
		}
	}
	maps.DeleteFunc(extra, func(_ string, n int) bool { return n == 0 })
	if n := sum(missing); n > 0 {
		problems = append(problems, fmt.Sprintf("%d specs of the list did not pass: %s", n, someOf(missing)))
	}
	if n := sum(extra); n > 0 {
		problems = append(problems, fmt.Sprintf("%d specs passed that are not on the list or passed twice: %s", n, someOf(extra)))
	}
	if len(problems) > 0 {
		return "", problems
	}
	return fmt.Sprintf("the %d specs that passed are the %d of the list, none failed or was skipped at run time", sum(passed), len(names)), nil
}

func sum(counts map[string]int) int {
	n := 0
	for _, c := range counts {
		n += c
	}
	return n
}

func checkFlags(dir string) (string, []string) {
	endpoint := firstLine(dir, "endpoint.txt")
	manifest, _ := os.ReadFile(filepath.Join(dir, "kube-apiserver.yaml"))
	switch {
	case len(manifest) == 0 || endpoint == "":
		return "", []string{"kube-apiserver's manifest or Kitva's endpoint was not saved"}
	case bytes.Contains(manifest, []byte("--etcd-servers-overrides")):
		return "", []string{"kube-apiserver has --etcd-servers-overrides"}
	}
	var flags []string
	for _, line := range lines(manifest) {
		if strings.Contains(line, "--etcd-servers") {
			flags = append(flags, strings.TrimLeft(line, " \t"))
		}
	}
	if want := "- --etcd-servers=" + endpoint; len(flags) != 1 || flags[0] != want {
		return "", []string{fmt.Sprintf("kube-apiserver's --etcd-servers is not %s alone: %q", endpoint, flags)}
	}
	return fmt.Sprintf("kube-apiserver has --etcd-servers=%s alone", endpoint), nil
}

var slogInfo = regexp.MustCompile(`^time=[^ ]+ level=INFO `)

func checkKitvaLog(dir string) (string, []string) {
	data, _ := os.ReadFile(filepath.Join(dir, "kitva.log"))
	if len(data) == 0 {
		return "", []string{"kitva.log is missing or empty"}
	}
	var problems, other, taken []string
	for _, line := range lines(data) {
		if !slogInfo.MatchString(line) {
			other = append(other, line)
		}
		if strings.Contains(line, `msg="the lock is taken"`) {
			taken = append(taken, line)
		}
	}
	if len(other) > 0 {
		problems = append(problems, fmt.Sprintf("Kitva's log has a line that is not slog's at INFO: %q", other[:min(len(other), 3)]))
	}
	if len(taken) != 1 || !strings.Contains(taken[0], `msg="the lock is taken" term=1 `) {
		problems = append(problems, fmt.Sprintf("Kitva did not take the lock exactly once at term 1: %q", taken))
	}
	if len(problems) > 0 {
		return "", problems
	}
	return "Kitva's log holds slog's lines at INFO alone, and Kitva took the lock once, at term 1", nil
}

var running = regexp.MustCompile(`^running=true restarting=false restarts=0 exit=0 started=[0-9][0-9TZ:.+-]*$`)

func checkContainer(dir string) (string, []string) {
	start, end := firstLine(dir, "container-start.txt"), firstLine(dir, "container-end.txt")
	switch {
	case !running.MatchString(start):
		return "", []string{fmt.Sprintf("the container did not run when it was started: %q", start)}
	case end != start:
		return "", []string{fmt.Sprintf("the container restarted or stopped: %q at the start, %q at the end", start, end)}
	}
	return "the container ran from its start to the end of the run, never restarted", nil
}

func checkJournal(dir string) (string, []string) {
	const prefix, suffix = "cmd=run -journal file:///data?", " mounts=volume:/data "
	config := firstLine(dir, "container-config.txt")
	if len(config) < len(prefix)+len(suffix) || !strings.HasPrefix(config, prefix) || !strings.HasSuffix(config, suffix) {
		return "", []string{fmt.Sprintf("Kitva's journal is not file:///data in a volume mounted at /data alone: %q", config)}
	}
	return "Kitva's journal is file:///data, in a volume mounted at /data", nil
}

func checkMetrics(dir string) (string, []string) {
	served, err := servedCalls(dir)
	if err != nil || served["Range"] == 0 || served["Txn"] == 0 {
		return "", []string{fmt.Sprintf("Kitva's metrics count no Range or no Txn call served: %v Range, %v Txn, %v", served["Range"], served["Txn"], err)}
	}
	return fmt.Sprintf("Kitva served %.0f Range and %.0f Txn calls", served["Range"], served["Txn"]), nil
}

func servedCalls(dir string) (map[string]float64, error) {
	data, err := os.ReadFile(filepath.Join(dir, "metrics.txt"))
	if err != nil {
		return nil, err
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	served := map[string]float64{}
	for _, m := range families["grpc_server_handled_total"].GetMetric() {
		labels := map[string]string{}
		for _, l := range m.GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		if labels["grpc_code"] == "OK" && labels["grpc_service"] == "etcdserverpb.KV" {
			served[labels["grpc_method"]] += m.GetCounter().GetValue()
		}
	}
	return served, nil
}

func TestCheck(t *testing.T) {
	dir := os.Getenv("KITVA_CONFORMANCE_CHECK")
	if dir == "" {
		t.Skip("KITVA_CONFORMANCE_CHECK names no directory of a run's artifacts")
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		t.Fatalf("%s is not a directory: %v", dir, err)
	}
	reportAll(t, dir)
}
