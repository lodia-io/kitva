package conformance

import (
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	fixtureMode = "KITVA_CONFORMANCE_FIXTURE"
	fixtureDir  = "KITVA_CONFORMANCE_FIXTURE_DIR"
)

func TestConformanceFixture(t *testing.T) {
	mode, dir := os.Getenv(fixtureMode), os.Getenv(fixtureDir)
	if mode == "" {
		t.Skip("a process that other tests start and stop")
	}
	mark := func(name, content string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Error(err)
		}
	}
	child := exec.Command("sleep", "300")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = child.Process.Kill()
		_ = child.Wait()
	}()
	mark("child", strconv.Itoa(child.Process.Pid))
	interrupted := make(chan os.Signal, 1)
	switch mode {
	case "cleans":
		signal.Notify(interrupted, os.Interrupt)
		mark("started", "")
		<-interrupted
		mark("interrupted", "")
		time.Sleep(300 * time.Millisecond)
		mark("cleaned", "")
	case "ignores":
		signal.Ignore(os.Interrupt, syscall.SIGTERM)
		mark("started", "")
		select {}
	}
}

type fixture struct {
	pid, child int
	markers    string
	done       chan struct{}
}

func (f *fixture) marked(name string) bool {
	_, err := os.Stat(filepath.Join(f.markers, name))
	return err == nil
}

func (f *fixture) ended() bool {
	select {
	case <-f.done:
		return true
	default:
		return false
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen within 30 s", what)
		}
	}
}

func startFixture(t *testing.T, mode, outputDir string, reaped bool) *fixture {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	named := filepath.Join(t.TempDir(), "conformance.test")
	if err := os.Symlink(self, named); err != nil {
		t.Fatal(err)
	}
	f := &fixture{markers: t.TempDir(), done: make(chan struct{})}
	cmd := exec.Command(named, "-test.run=^TestConformanceFixture$", "-test.count=1", "-test.outputdir="+outputDir)
	cmd.Env = append(os.Environ(), fixtureMode+"="+mode, fixtureDir+"="+f.markers)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	f.pid = cmd.Process.Pid
	if reaped {
		go func() {
			_ = cmd.Wait()
			close(f.done)
		}()
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		if reaped {
			<-f.done
		} else {
			_ = cmd.Wait()
		}
	})
	eventually(t, "the fixture's start", func() bool { return f.marked("started") && f.marked("child") })
	f.child, err = strconv.Atoi(read(t, filepath.Join(f.markers, "child")))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func called(t *testing.T, calls, what string) bool {
	t.Helper()
	data, err := os.ReadFile(calls)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return strings.Contains(string(data), what)
}

func plantRun(t *testing.T, outputDir string, pid int) string {
	t.Helper()
	dir := filepath.Join(outputDir, "_artifacts", "TestConformance", "1")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	write("run-id", "00000001\n")(t, dir)
	write("run-pid", strconv.Itoa(pid)+"\n")(t, dir)
	return dir
}

func TestTheStopOfARunSignalsOnlyTheTestOfThatRun(t *testing.T) {
	foreign := t.TempDir()
	for _, c := range []struct {
		name, mode string
		grace      time.Duration
		other      bool
		unreaped   bool
		signalled  bool
		killed     bool
		cleaned    bool
	}{
		{name: "a test that cleans up after itself", mode: "cleans", grace: time.Minute, signalled: true, cleaned: true},
		{name: "a test that ignores SIGINT", mode: "ignores", grace: time.Second, signalled: true, killed: true, cleaned: true},
		{name: "a test that ends and is not waited for", mode: "cleans", grace: time.Minute, unreaped: true, signalled: true, cleaned: true},
		{name: "a run whose process lives, when it is not asked to stop it", mode: "cleans"},
		{name: "a conformance test of another output directory", mode: "cleans", grace: time.Minute, other: true, cleaned: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			outputDir := t.TempDir()
			given := outputDir
			if c.other {
				given = foreign
			}
			f := startFixture(t, c.mode, given, !c.unreaped)
			plantRun(t, outputDir, f.pid)
			fake, calls := fakeTools(t, `"docker ps "*) if [ -e '`+filepath.Join(f.markers, "cleaned")+`' ]; then : > '`+filepath.Join(f.markers, "ps-after-cleaned")+`'; fi ;;
"kind get clusters") echo kind ;;`)

			began := time.Now()
			cleanUpRuns(t.Context(), t, outputDir, fake, c.grace)

			if c.unreaped && time.Since(began) > 10*time.Second {
				t.Errorf("the cleanup waited %s for a test that had ended", time.Since(began).Round(time.Second))
			}
			if got := f.marked("interrupted"); got != (c.signalled && c.mode == "cleans") {
				t.Errorf("the test was interrupted: %v", got)
			}
			if got := f.marked("cleaned") && f.marked("ps-after-cleaned"); got != (c.signalled && c.mode == "cleans") {
				t.Errorf("the test cleaned up after itself before the cleanup: %v", got)
			}
			if got := f.ended(); !c.unreaped && got != c.signalled {
				t.Errorf("the test has ended: %v, want %v", got, c.signalled)
			}
			childLives := lives(f.child)
			if c.killed && childLives {
				t.Error("the test's child lives")
			}
			if !c.signalled && !childLives {
				t.Error("the test's child was killed")
			}
			if cleaned := called(t, calls, "docker ps"); cleaned != c.cleaned {
				t.Errorf("the run is cleaned: %v, want %v", cleaned, c.cleaned)
			}
		})
	}
}

func TestARunIsNotCleanedWhenItsProcessCannotBeInspected(t *testing.T) {
	outputDir := t.TempDir()
	f := startFixture(t, "cleans", outputDir, true)
	plantRun(t, outputDir, f.pid)
	fake, calls := fakeTools(t, `"kind get clusters") echo kind ;;`)
	t.Setenv("PATH", t.TempDir())
	rec := &recorder{TB: t}

	cleanUpRuns(t.Context(), rec, outputDir, fake, time.Minute)

	if len(rec.errors) != 1 || !strings.Contains(rec.errors[0], "ps") {
		t.Errorf("the errors are %q, want the one of ps", rec.errors)
	}
	if f.marked("interrupted") || f.ended() {
		t.Error("a process that could not be identified was signalled")
	}
	if called(t, calls, "docker ps") {
		t.Error("the run of a process that could not be identified was cleaned")
	}
}

func TestTheStopOfARunSignalsNoProcessThatIsNotItsTest(t *testing.T) {
	outputDir := t.TempDir()
	other := exec.Command("sleep", "300")
	if err := other.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = other.Process.Kill()
		_ = other.Wait()
	})
	plantRun(t, outputDir, other.Process.Pid)
	fake, calls := fakeTools(t, `"kind get clusters") echo kind ;;`)

	cleanUpRuns(t.Context(), t, outputDir, fake, time.Second)

	if err := other.Process.Signal(syscall.Signal(0)); err != nil {
		t.Errorf("the process that is not the run's test was signalled: %v", err)
	}
	if !called(t, calls, "docker ps") {
		t.Error("the run whose process id was reused was not cleaned")
	}
}

func TestAProcessIsTheTestOfARunByItsBinaryItsPatternAndItsOutputDirectory(t *testing.T) {
	const run = "/w/work/conformance/_artifacts/TestConformance/123"
	flags := func(pattern, outputDir string) string {
		return "-test.paniconexit0 -test.count=1 -test.v=true " + pattern + " -test.timeout=1h15m0s -test.artifacts=true " + outputDir
	}
	for _, c := range []struct {
		name, args string
		want       bool
	}{
		{"the conformance test of the run", "/tmp/go-build1/b001/conformance.test " + flags("-test.run=^TestConformance$", "-test.outputdir=/w/work/conformance"), true},
		{"an output directory with a slash", "/tmp/go-build1/b001/conformance.test " + flags("-test.run=^TestConformance$", "-test.outputdir=/w/work/conformance/"), true},
		{"another binary", "/tmp/go-build1/b001/storage.test " + flags("-test.run=^TestConformance$", "-test.outputdir=/w/work/conformance"), false},
		{"the cleanup", "/tmp/go-build1/b001/conformance.test " + flags("-test.run=^TestCleanup$", "-test.outputdir=/w/work/conformance"), false},
		{"the check", "/tmp/go-build1/b001/conformance.test " + flags("-test.run=^TestCheck$", "-test.outputdir=/w/work/conformance"), false},
		{"no pattern", "/tmp/go-build1/b001/conformance.test -test.count=1 -test.outputdir=/w/work/conformance", false},
		{"another checkout", "/tmp/go-build1/b001/conformance.test " + flags("-test.run=^TestConformance$", "-test.outputdir=/v/work/conformance"), false},
		{"a directory that only starts like the output directory", "/tmp/go-build1/b001/conformance.test " + flags("-test.run=^TestConformance$", "-test.outputdir=/w/work/conf"), false},
		{"no output directory", "/tmp/go-build1/b001/conformance.test -test.run=^TestConformance$", false},
		{"something else", "sleep 300", false},
		{"nothing", "", false},
	} {
		if got := isRunOf(c.args, run); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}
