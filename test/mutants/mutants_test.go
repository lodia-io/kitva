//go:build mutants

package mutants

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
)

const (
	moduleRoot  = "../.."
	patchesDir  = "patches"
	slots       = 2
	childBudget = "5m"
)

type group struct {
	pkg   string
	tests []string
	race  bool
}

type patch struct {
	breaks string
	fails  []group
}

var testName = regexp.MustCompile(`^Test[A-Za-z0-9_]+$`)

func parse(data []byte) (*patch, error) {
	p := &patch{}
	diff := false
	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.HasPrefix(line, "diff ") || strings.HasPrefix(line, "--- ") {
			diff = true
			break
		}
		if strings.HasPrefix(line, "+++ ") || strings.HasPrefix(line, "@@") {
			return nil, fmt.Errorf("a header line starts like a diff: %q", line)
		}
		rest, race := strings.CutPrefix(line, "Fails:")
		rest, plain := strings.CutPrefix(rest, "Fails without -race:")
		switch {
		case race || plain:
			fields := strings.Fields(rest)
			if len(fields) < 2 || !strings.HasPrefix(fields[0], "./") {
				return nil, fmt.Errorf("a Fails line wants a package of the form ./dir and a test: %q", line)
			}
			for _, test := range fields[1:] {
				if !testName.MatchString(test) {
					return nil, fmt.Errorf("%q is not a test name", test)
				}
			}
			p.fails = append(p.fails, group{pkg: fields[0], tests: fields[1:], race: race})
		case strings.TrimSpace(line) == "":
		case p.breaks != "":
			return nil, fmt.Errorf("a header holds one line of what it breaks and Fails lines, and has a second: %q", line)
		default:
			p.breaks = strings.TrimSpace(line)
		}
	}
	switch {
	case !diff:
		return nil, errors.New("no diff follows the header")
	case p.breaks == "":
		return nil, errors.New("the header does not say what the patch breaks")
	case len(p.fails) == 0:
		return nil, errors.New("the header names no test that must fail")
	}
	return p, nil
}

type outcome int

const (
	notRun outcome = iota
	passes
	skips
	fails
	ends
	hangs
	killed
)

var (
	started  = regexp.MustCompile(`(?m)^=== RUN +(Test[^\s/]*)$`)
	result   = regexp.MustCompile(`(?m)^--- (FAIL|PASS|SKIP): (Test[^\s/]*) \(`)
	timedOut = regexp.MustCompile(`(?m)^(panic: test timed out after |\*\*\* Test killed)`)
	crashed  = regexp.MustCompile(`(?m)^(panic|fatal error): `)
)

func verdicts(out string, exit int, tests []string) map[string]outcome {
	got := map[string]outcome{}
	for _, test := range tests {
		got[test] = notRun
	}
	unfinished := killed
	switch {
	case timedOut.MatchString(out):
		unfinished = hangs
	case crashed.MatchString(out):
		unfinished = ends
	}
	for _, m := range started.FindAllStringSubmatch(out, -1) {
		if _, ok := got[m[1]]; ok {
			got[m[1]] = unfinished
		}
	}
	for _, m := range result.FindAllStringSubmatch(out, -1) {
		if _, ok := got[m[2]]; !ok {
			continue
		}
		switch m[1] {
		case "FAIL":
			got[m[2]] = fails
		case "PASS":
			got[m[2]] = passes
		default:
			got[m[2]] = skips
		}
	}
	if exit == 0 {
		for test, o := range got {
			if o == unfinished {
				got[test] = passes
			}
		}
	}
	return got
}

func (o outcome) String() string {
	switch o {
	case passes:
		return "passes"
	case skips:
		return "is skipped"
	case fails:
		return "fails"
	case ends:
		return "ended the run"
	case hangs:
		return "timed out"
	case killed:
		return "was cut short, and not by a panic"
	case notRun:
	}
	return "did not run"
}

func tail(out string, n int) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}

// goTest runs tests of pkg, under -race with a budget of its own, or without either: a line without -race runs the
// simulation, whose search runs to its end under a mutant it misses, and a budget would report that as a timeout.
func goTest(dir string, g group, tests []string, env []string) (string, int, error) {
	args := []string{"test", "-race", "-timeout", childBudget}
	if !g.race {
		args = []string{"test", "-timeout", "0"}
	}
	cmd := exec.Command("go", append(args, "-count=1", "-v", "-p", "4", "-run", "^("+strings.Join(tests, "|")+")$", g.pkg)...)
	cmd.Dir = dir
	cmd.Env = env
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return out.String(), 0, nil
	case errors.As(err, &exit):
		return out.String(), exit.ExitCode(), nil
	}
	return out.String(), -1, err
}

func settle(t *testing.T, dir string, g group, env []string) (map[string]outcome, string) {
	final := map[string]outcome{}
	remaining := g.tests
	for len(remaining) > 0 {
		out, exit, err := goTest(dir, g, remaining, env)
		if err != nil {
			t.Fatalf("%s: go test: %v", g.pkg, err)
		}
		if strings.Contains(out, "[build failed]") || strings.Contains(out, "[setup failed]") {
			return nil, tail(out, 15)
		}
		got := verdicts(out, exit, remaining)
		var again []string
		for _, test := range remaining {
			final[test] = got[test]
			if got[test] == notRun {
				again = append(again, test)
			}
		}
		if len(again) == len(remaining) {
			break
		}
		remaining = again
	}
	return final, ""
}

func (p *patch) run(t *testing.T, dir string, env []string) {
	for _, g := range p.fails {
		final, built := settle(t, dir, g, env)
		if final == nil {
			t.Errorf("%s does not build:\n%s", g.pkg, built)
			continue
		}
		var caught, missed []string
		for _, test := range g.tests {
			switch o := final[test]; o {
			case fails:
				caught = append(caught, test)
			case ends:
				caught = append(caught, test+" (ended the run)")
			case passes, skips, hangs, killed, notRun:
				missed = append(missed, fmt.Sprintf("%s %s", test, o))
			}
		}
		if len(caught) > 0 {
			t.Logf("%s: %s", g.pkg, strings.Join(caught, " "))
		}
		if len(missed) > 0 {
			t.Errorf("%s: %s", g.pkg, strings.Join(missed, "; "))
		}
	}
}

func listed(t *testing.T, root string) []string {
	cmd := exec.Command("git", "ls-files", "--cached", "--others", "--exclude-standard", "-z")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("git ls-files: %v", err)
	}
	var files []string
	for f := range strings.SplitSeq(string(out), "\x00") {
		if f != "" {
			files = append(files, f)
		}
	}
	return files
}

func copyTree(root, dir string, files []string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	for _, f := range files {
		from := filepath.Join(root, f)
		info, err := os.Lstat(from)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		to := filepath.Join(dir, f)
		if err := os.MkdirAll(filepath.Dir(to), 0o755); err != nil {
			return err
		}
		if info.Mode()&fs.ModeSymlink != 0 {
			target, err := os.Readlink(from)
			if err != nil {
				return err
			}
			if err := os.Symlink(target, to); err != nil {
				return err
			}
			continue
		}
		data, err := os.ReadFile(from)
		if err != nil {
			return err
		}
		if err := os.WriteFile(to, data, info.Mode().Perm()); err != nil {
			return err
		}
	}
	return nil
}

func names(t *testing.T) []string {
	entries, err := os.ReadDir(patchesDir)
	if err != nil {
		t.Fatal(err)
	}
	var all []string
	for _, e := range entries {
		if name, ok := strings.CutSuffix(e.Name(), ".patch"); ok {
			all = append(all, name)
		}
	}
	if len(all) == 0 {
		t.Fatal("no patches")
	}
	want := os.Getenv("KITVA_MUTANTS")
	if want == "" {
		return all
	}
	var picked []string
	for name := range strings.SplitSeq(want, ",") {
		if !slices.Contains(all, name) {
			t.Fatalf("KITVA_MUTANTS names no patch: %s", name)
		}
		picked = append(picked, name)
	}
	return picked
}

func TestMutants(t *testing.T) {
	root, err := filepath.Abs(moduleRoot)
	if err != nil {
		t.Fatal(err)
	}
	files := listed(t, root)
	base := t.TempDir()
	free := make(chan string, slots)
	for i := range slots {
		free <- filepath.Join(base, fmt.Sprintf("tree%d", i))
	}
	env := append(slices.DeleteFunc(os.Environ(), func(v string) bool { return strings.HasPrefix(v, "KITVA_") }),
		"KUBECONFIG="+filepath.Join(base, "no-kubeconfig"),
		fmt.Sprintf("GOMAXPROCS=%d", max(1, runtime.NumCPU()/slots)),
		"KITVA_SIM_DEPTH=2",
	)
	for _, name := range names(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			file, err := filepath.Abs(filepath.Join(patchesDir, name+".patch"))
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			p, err := parse(data)
			if err != nil {
				t.Fatal(err)
			}
			dir := <-free
			defer func() {
				_ = os.RemoveAll(dir)
				free <- dir
			}()
			if err := copyTree(root, dir, files); err != nil {
				t.Fatal(err)
			}
			apply := exec.Command("git", "apply", file)
			apply.Dir = dir
			if out, err := apply.CombinedOutput(); err != nil {
				t.Fatalf("does not apply: %v\n%s", err, out)
			}
			t.Logf("breaks: %s", p.breaks)
			p.run(t, dir, env)
		})
	}
}

func TestTheVerdictOfAGoTestRun(t *testing.T) {
	run := func(lines ...string) string { return strings.Join(lines, "\n") + "\n" }
	tests := []string{"TestA", "TestB", "TestC", "TestD"}
	for _, c := range []struct {
		name string
		out  string
		exit int
		want map[string]outcome
	}{
		{"a failure and a pass", run(
			"=== RUN   TestA", "    a_test.go:9: wrong", "--- FAIL: TestA (0.00s)",
			"=== RUN   TestB", "--- PASS: TestB (0.00s)",
			"=== RUN   TestC", "--- SKIP: TestC (0.00s)",
			"FAIL"), 1, map[string]outcome{"TestA": fails, "TestB": passes, "TestC": skips, "TestD": notRun}},
		{"a failure of a subtest alone", run(
			"=== RUN   TestA", "=== RUN   TestA/x", "    --- FAIL: TestA/x (0.00s)", "--- FAIL: TestA (0.00s)", "FAIL"), 1,
			map[string]outcome{"TestA": fails, "TestB": notRun, "TestC": notRun, "TestD": notRun}},
		{"a panic after the report of a failure", run(
			"=== RUN   TestA", "--- FAIL: TestA (0.00s)", "panic: boom", "FAIL"), 2,
			map[string]outcome{"TestA": fails, "TestB": notRun, "TestC": notRun, "TestD": notRun}},
		{"a goroutine's panic", run(
			"=== RUN   TestA", "--- PASS: TestA (0.00s)", "=== RUN   TestB", "panic: boom", "goroutine 9 [running]:", "FAIL"), 2,
			map[string]outcome{"TestA": passes, "TestB": ends, "TestC": notRun, "TestD": notRun}},
		{"a fatal error of the runtime", run(
			"=== RUN   TestA", "fatal error: concurrent map writes", "goroutine 9 [running]:", "FAIL"), 2,
			map[string]outcome{"TestA": ends, "TestB": notRun, "TestC": notRun, "TestD": notRun}},
		{"a test binary killed from outside", run(
			"=== RUN   TestA", "--- PASS: TestA (0.00s)", "=== RUN   TestB", "signal: killed", "FAIL"), 1,
			map[string]outcome{"TestA": passes, "TestB": killed, "TestC": notRun, "TestD": notRun}},
		{"a timeout", run(
			"=== RUN   TestA", "=== RUN   TestB", "--- PASS: TestB (0.00s)", "panic: test timed out after 5m0s", "\trunning tests:", "\t\tTestA (5m0s)", "FAIL"), 2,
			map[string]outcome{"TestA": hangs, "TestB": passes, "TestC": notRun, "TestD": notRun}},
		{"a failure before a timeout", run(
			"=== RUN   TestA", "--- FAIL: TestA (0.00s)", "=== RUN   TestB", "panic: test timed out after 5m0s", "\trunning tests:", "\t\tTestB (4m59s)", "FAIL"), 2,
			map[string]outcome{"TestA": fails, "TestB": hangs, "TestC": notRun, "TestD": notRun}},
		{"a test binary that go test killed past its timeout", run(
			"=== RUN   TestA", "SIGQUIT: quit", "*** Test killed with quit: ran too long (6m0s).", "FAIL"), 1,
			map[string]outcome{"TestA": hangs, "TestB": notRun, "TestC": notRun, "TestD": notRun}},
		{"a run that passes", run(
			"=== RUN   TestA", "--- PASS: TestA (0.00s)", "PASS"), 0,
			map[string]outcome{"TestA": passes, "TestB": notRun, "TestC": notRun, "TestD": notRun}},
		{"a pass whose line follows output with no newline", run(
			"=== RUN   TestA", "out--- PASS: TestA (0.00s)", "PASS"), 0,
			map[string]outcome{"TestA": passes, "TestB": notRun, "TestC": notRun, "TestD": notRun}},
		{"a test no name selects", run("testing: warning: no tests to run", "PASS"), 0,
			map[string]outcome{"TestA": notRun, "TestB": notRun, "TestC": notRun, "TestD": notRun}},
		{"a test that is not among those asked for", run(
			"=== RUN   TestZ", "--- FAIL: TestZ (0.00s)", "FAIL"), 1,
			map[string]outcome{"TestA": notRun, "TestB": notRun, "TestC": notRun, "TestD": notRun}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := verdicts(c.out, c.exit, tests); !maps.Equal(got, c.want) {
				t.Errorf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestAPatchHeaderNamesWhatItBreaksAndWhatMustFail(t *testing.T) {
	ok := "Begin without its check\nFails: ./internal/ledger TestA TestB\nFails: ./internal/server TestC\nFails without -race: ./internal/server TestD\ndiff --git a/x b/x\n"
	p, err := parse([]byte(ok))
	if err != nil {
		t.Fatal(err)
	}
	if p.breaks != "Begin without its check" || len(p.fails) != 3 || p.fails[0].pkg != "./internal/ledger" || !slices.Equal(p.fails[1].tests, []string{"TestC"}) || !p.fails[1].race || p.fails[2].race || !slices.Equal(p.fails[2].tests, []string{"TestD"}) {
		t.Errorf("parsed %+v", p)
	}
	for name, text := range map[string]string{
		"no diff":              "Begin without its check\nFails: ./internal/ledger TestA\n",
		"no what it breaks":    "Fails: ./internal/ledger TestA\n--- a/x\n",
		"no test":              "Begin without its check\n--- a/x\n",
		"a second line":        "Begin\nwithout\nFails: ./internal/ledger TestA\n--- a/x\n",
		"no package":           "Begin\nFails: TestA\n--- a/x\n",
		"a hunk in the header": "Begin\nFails: ./internal/ledger TestA\n@@ -1 +1 @@\n--- a/x\n",
		"not a test":           "Begin\nFails: ./internal/ledger Helper\n--- a/x\n",
		"no package, no race":  "Begin\nFails without -race: TestA\n--- a/x\n",
	} {
		if _, err := parse([]byte(text)); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}
}
