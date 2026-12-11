package conformance

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func extract(t *testing.T, archive string) string {
	t.Helper()
	f, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	files := tar.NewReader(z)
	for {
		h, err := files.Next()
		if errors.Is(err, io.EOF) {
			return dir
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Typeflag != tar.TypeReg {
			continue
		}
		if !filepath.IsLocal(h.Name) {
			t.Fatalf("%s holds %s", archive, h.Name)
		}
		data, err := io.ReadAll(files)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, h.Name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func problemsIn(dir string) []string {
	var all []string
	for _, c := range checks {
		_, problems := c(dir)
		all = append(all, problems...)
	}
	return all
}

type plant func(t *testing.T, dir string)

func read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func write(name, content string) plant {
	return func(t *testing.T, dir string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func appendLine(name, line string) plant {
	return func(t *testing.T, dir string) {
		write(name, read(t, filepath.Join(dir, name))+line+"\n")(t, dir)
	}
}

func sub(name, pattern, replacement string) plant {
	return func(t *testing.T, dir string) {
		re := regexp.MustCompile("(?m)" + pattern)
		content := read(t, filepath.Join(dir, name))
		if !re.MatchString(content) {
			t.Fatalf("%s does not match %s", name, pattern)
		}
		write(name, re.ReplaceAllString(content, replacement))(t, dir)
	}
}

func remove(name string) plant {
	return func(t *testing.T, dir string) {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
}

func both(a, b plant) plant {
	return func(t *testing.T, dir string) {
		a(t, dir)
		b(t, dir)
	}
}

func sameState(line string) plant {
	return both(write("container-start.txt", line+"\n"), write("container-end.txt", line+"\n"))
}

var (
	passedLine      = regexp.MustCompile(`status="passed"`)
	conformanceLine = regexp.MustCompile(`name="\[It\] .*\[Conformance\]"`)
)

func firstSpec(edit func(line string) []string) plant {
	return func(t *testing.T, dir string) {
		lines := strings.Split(read(t, filepath.Join(dir, "junit_01.xml")), "\n")
		for i, line := range lines {
			if passedLine.MatchString(line) && conformanceLine.MatchString(line) {
				edited := append(append(lines[:i:i], edit(line)...), lines[i+1:]...)
				write("junit_01.xml", strings.Join(edited, "\n"))(t, dir)
				return
			}
		}
		t.Fatal("the JUnit report holds no conformance spec that passed")
	}
}

func specSub(pattern, replacement string) func(string) []string {
	re := regexp.MustCompile(pattern)
	return func(line string) []string { return []string{re.ReplaceAllString(line, replacement)} }
}

const passedCase = `status="passed" time="[^"]*"></testcase>`

func TestEachBrokenArtifactFailsTheChecks(t *testing.T) {
	passing := extract(t, filepath.Join("testdata", "passing.tar.gz"))
	if problems := problemsIn(passing); len(problems) > 0 {
		t.Fatalf("the artifacts of a passing run fail the checks: %q", problems)
	}
	kitvaLine := "time=2026-12-10T14:40:00.000Z level=INFO "
	started := "running=true restarting=false restarts=0 exit=0 started=2026-12-10T17:47:23.868580011Z"
	for _, c := range []struct {
		name  string
		plant plant
		want  string
	}{
		{"another conformance list", appendLine("conformance.yaml", "# changed"), "is not the file of v1.37.0"},
		{"no conformance list", remove("conformance.yaml"), "is not the file of v1.37.0"},

		{"a node at another version", sub("nodes.txt", `\Av1.37.0`, "v1.37.4"), "nodes are not three"},
		{"two nodes", write("nodes.txt", "v1.37.0\nv1.37.0\n"), "nodes are not three"},
		{"four nodes", appendLine("nodes.txt", "v1.37.0"), "nodes are not three"},
		{"no nodes listed", remove("nodes.txt"), "nodes are not three"},

		{"hydrophone that exited 1", write("hydrophone.exit", "1\n"), "did not exit 0"},
		{"no exit of hydrophone", remove("hydrophone.exit"), "did not exit 0"},

		{"a manifest of kube-apiserver that was not saved", write("kube-apiserver.yaml", ""), "was not saved"},
		{"no endpoint of Kitva", remove("endpoint.txt"), "was not saved"},
		{"a second --etcd-servers entry", sub("kube-apiserver.yaml", `^(\s*- --etcd-servers=).*$`, "${0}\n${1}http://127.0.0.1:2379"), "--etcd-servers is not"},
		{"--etcd-servers with two addresses", sub("kube-apiserver.yaml", `^(\s*- --etcd-servers=.*)$`, "${1},http://127.0.0.1:2379"), "--etcd-servers is not"},
		{"--etcd-servers at another address", sub("kube-apiserver.yaml", `--etcd-servers=.*$`, "--etcd-servers=http://127.0.0.1:2379"), "--etcd-servers is not"},
		{"an overrides flag", sub("kube-apiserver.yaml", `^(\s*- )(--etcd-servers=.*)$`, "${0}\n${1}--etcd-servers-overrides=/events#http://127.0.0.1:2379"), "has --etcd-servers-overrides"},
		{"no --etcd-servers", sub("kube-apiserver.yaml", `^.*--etcd-servers.*\n`, ""), "--etcd-servers is not"},

		{"a warning in Kitva's log", appendLine("kitva.log", `time=2026-12-10T14:40:00.000Z level=WARN msg="x"`), "not slog's at INFO"},
		{"an error in Kitva's log", appendLine("kitva.log", `time=2026-12-10T14:40:00.000Z level=ERROR msg="x"`), "not slog's at INFO"},
		{"an error of grpc-go in Kitva's log", appendLine("kitva.log", "2026/12/10 14:40:00 ERROR: [transport] Closing: connection error"), "not slog's at INFO"},
		{"a panic of the admin server in Kitva's log", appendLine("kitva.log", "2026/12/10 14:40:00 http: panic serving 172.18.0.1:51234: runtime error: invalid memory address or nil pointer dereference"), "not slog's at INFO"},
		{"a warning with an attribute named level", appendLine("kitva.log", `time=2026-12-10T14:40:00.000Z level=WARN msg="x" level=INFO more=1`), "not slog's at INFO"},
		{"a line of another logger that holds a slog line", appendLine("kitva.log", "2026/12/10 14:40:00 ERROR: [core] "+kitvaLine+`msg="x"`), "not slog's at INFO"},
		{"a second term", appendLine("kitva.log", kitvaLine+`msg="the lock is taken" term=2 after="" released=false`), "exactly once at term 1"},
		{"a lock taken at term 2", sub("kitva.log", `msg="the lock is taken" term=1 `, `msg="the lock is taken" term=2 `), "exactly once at term 1"},
		{"a lock taken at term 10", sub("kitva.log", `msg="the lock is taken" term=1 `, `msg="the lock is taken" term=10 `), "exactly once at term 1"},
		{"no take of the lock", sub("kitva.log", `^.*the lock is taken.*\n`, ""), "exactly once at term 1"},
		{"no log of Kitva", remove("kitva.log"), "kitva.log is missing"},

		{"a restarted container", sub("container-end.txt", `restarts=0`, "restarts=1"), "restarted or stopped"},
		{"a container started again", sub("container-end.txt", `started=.*`, "started=2026-12-10T16:00:00.000000000Z"), "restarted or stopped"},
		{"a stopped container", sub("container-end.txt", `running=true`, "running=false"), "restarted or stopped"},
		{"no state of the container", remove("container-start.txt"), "did not run when it was started"},
		{"a container that did not run from its start", sameState(strings.Replace(started, "running=true", "running=false", 1)), "did not run when it was started"},
		{"a container restarting from its start", sameState(strings.Replace(started, "restarting=false", "restarting=true", 1)), "did not run when it was started"},
		{"a container restarted before its start state", sameState(strings.Replace(started, "restarts=0", "restarts=1", 1)), "did not run when it was started"},
		{"a container with an exit code from its start", sameState(strings.Replace(started, "exit=0", "exit=1", 1)), "did not run when it was started"},
		{"a state of the container with no start time", sameState("running=true restarting=false restarts=0 exit=0 started="), "did not run when it was started"},
		{"a state of the container with more after its start time", sameState(started + " more"), "did not run when it was started"},
		{"a state of the container with more before it", sameState("more " + started), "did not run when it was started"},

		{"a journal outside the volume", sub("container-config.txt", `file:///data`, "file:///tmp"), "journal is not file:///data"},
		{"a journal beside the volume's directory", sub("container-config.txt", `file:///data\?`, "file:///data2?"), "journal is not file:///data"},
		{"a volume that is not mounted", sub("container-config.txt", `mounts=volume:/data `, "mounts= "), "journal is not file:///data"},
		{"a bind mount for the journal", sub("container-config.txt", `mounts=volume:`, "mounts=bind:"), "journal is not file:///data"},
		{"a second mount beside the journal's", sub("container-config.txt", `mounts=volume:/data `, "mounts=volume:/data volume:/tmp "), "journal is not file:///data"},
		{"a second mount before the journal's", sub("container-config.txt", `mounts=volume:/data `, "mounts=volume:/tmp volume:/data "), "journal is not file:///data"},
		{"no configuration of the container", remove("container-config.txt"), "journal is not file:///data"},

		{"no Range served", sub("metrics.txt", `^(.*grpc_method="Range".*\}) .*$`, "${1} 0"), "no Range or no Txn"},
		{"no Txn served", sub("metrics.txt", `^(.*grpc_method="Txn".*\}) .*$`, "${1} 0"), "no Range or no Txn"},
		{"no metrics", remove("metrics.txt"), "no Range or no Txn"},
		{"Range and Txn calls that were not served OK", both(
			sub("metrics.txt", `^.*grpc_code="OK".*grpc_method="(Range|Txn)".*\n`, ""),
			sub("metrics.txt", `^(.*grpc_code="Unavailable".*grpc_method="(Range|Txn)".*\}) .*$`, "${1} 5"),
		), "no Range or no Txn"},
		{"Range and Txn calls of another service", sub("metrics.txt", `^(.*grpc_method="(Range|Txn)".*)grpc_service="etcdserverpb.KV"`, `${1}grpc_service="etcdserverpb.Lease"`), "no Range or no Txn"},
		{"Range calls of another series", both(
			sub("metrics.txt", `^(.*grpc_method="Range".*\}) .*$`, "${1} 0"),
			appendLine("metrics.txt", "# TYPE grpc_client_handled_total counter\n"+
				`grpc_client_handled_total{grpc_code="OK",grpc_method="Range",grpc_service="etcdserverpb.KV",grpc_type="unary"} 7`),
		), "no Range or no Txn"},

		{"a missing spec", firstSpec(func(string) []string { return nil }), "1 specs of the list did not pass"},
		{"a spec passed twice", firstSpec(func(line string) []string { return []string{line, line} }), "passed twice"},
		{"a spec that is not on the list", firstSpec(specSub(`\[Conformance\]"`, `[Conformance] unlisted"`)), "not on the list"},
		{"a spec skipped at run time", firstSpec(specSub(passedCase, `status="skipped" time="0"><skipped message="skipped - needs a feature" /></testcase>`)), "skipped at run time (skipped - needs a feature)"},
		{"a spec of the list that did not run", firstSpec(specSub(passedCase, `status="skipped" time="0"><skipped message="skipped" /></testcase>`)), "a conformance spec did not run"},
		{"a spec with another status", firstSpec(specSub(`status="passed"`, `status="aborted"`)), "status aborted: "},
		{"a failed spec", firstSpec(specSub(passedCase, `status="failed" time="1"><failure message="boom" type="Failed" /></testcase>`)), "failed: [It] "},
		{"an errored spec", firstSpec(specSub(passedCase, `status="passed" time="1"><error message="boom" type="Errored" /></testcase>`)), "failed: [It] "},
		{"a failure counted in the report", sub("junit_01.xml", `(<testsuites [^>]*)failures="0"`, `${1}failures="1"`), `counts "1" failures`},
		{"an error counted in the report", sub("junit_01.xml", `(<testsuites [^>]*)errors="0"`, `${1}errors="1"`), `and "1" errors`},
		{"a suite that did not succeed", sub("junit_01.xml", `name="SuiteSucceeded" value="true"`, `name="SuiteSucceeded" value="false"`), "SuiteSucceeded"},
		{"no JUnit report", remove("junit_01.xml"), "expected one JUnit report"},
		{"two JUnit reports", func(t *testing.T, dir string) {
			write("junit_02.xml", read(t, filepath.Join(dir, "junit_01.xml")))(t, dir)
		}, "expected one JUnit report"},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.CopyFS(dir, os.DirFS(passing)); err != nil {
				t.Fatal(err)
			}
			c.plant(t, dir)
			problems := problemsIn(dir)
			if !strings.Contains(strings.Join(problems, "\n"), c.want) {
				t.Fatalf("the problems found do not say %q: %q", c.want, problems)
			}
		})
	}
}

func TestNoCheckHoldsOnAnEmptyDirectory(t *testing.T) {
	dir := t.TempDir()
	for i, c := range checks {
		if found, _ := c(dir); found != "" {
			t.Errorf("check %d finds %q in an empty directory", i, found)
		}
	}
	if len(problemsIn(dir)) == 0 {
		t.Error("an empty directory passes the checks")
	}
}

func TestTheJUnitCheck(t *testing.T) {
	const (
		a = "[sig-a] A [Conformance]"
		b = "[sig-b] B [Conformance]"
	)
	spec := func(name, rest string) string { return `<testcase name="[It] ` + name + `" ` + rest + `</testcase>` }
	passed := func(name string) string { return spec(name, `status="passed">`) }
	report := func(cases ...string) string {
		return `<testsuites failures="0" errors="0"><testsuite><properties><property name="SuiteSucceeded" value="true"></property></properties>` +
			strings.Join(cases, "") + `</testsuite></testsuites>`
	}
	var many []string
	for i := range 7 {
		many = append(many, "- codename: '[sig-c] C"+strconv.Itoa(i)+" [Conformance]'")
	}
	for _, c := range []struct {
		name, list, report string
		want               string
	}{
		{"every spec of the list passed once", "- codename: '" + a + "'\n- codename: '" + b + "'\n", report(passed(a), passed(b)), ""},
		{"a spec ginkgo's focus skipped, and the suite's own nodes",
			"- codename: '" + a + "'\n",
			report(passed(a), spec("[sig-d] D", `status="skipped"><skipped message="skipped"></skipped>`),
				`<testcase name="[SynchronizedBeforeSuite]" status="passed"></testcase>`), ""},
		{"a spec the list holds twice, passed twice", "- codename: '" + a + "'\n- codename: '" + a + "'\n", report(passed(a), passed(a)), ""},
		{"a spec the list holds twice, passed once", "- codename: '" + a + "'\n- codename: '" + a + "'\n", report(passed(a)), "1 specs of the list did not pass: " + a},
		{"a pending spec", "- codename: '" + a + "'\n", report(spec(a, `status="pending"><skipped message="pending"></skipped>`)), "skipped at run time (pending): [It] " + a},
		{"a report that counts no failures", "- codename: '" + a + "'\n", `<testsuites errors="0"><testsuite>` + passed(a) + `</testsuite></testsuites>`, `counts "" failures`},
		{"more specs missing than are named", strings.Join(many, "\n") + "\n", report(), "7 specs of the list did not pass: [sig-c] C0 [Conformance]; [sig-c] C1 [Conformance]; [sig-c] C2 [Conformance]; [sig-c] C3 [Conformance]; [sig-c] C4 [Conformance]; and 2 more"},
		{"a report that is not XML", "- codename: '" + a + "'\n", "<testsuites", "junit_01.xml cannot be read"},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			write("conformance.yaml", c.list)(t, dir)
			write("junit_01.xml", c.report)(t, dir)
			found, problems := checkSpecs(dir)
			if c.want == "" {
				if len(problems) > 0 || found == "" {
					t.Fatalf("found %q, problems %q", found, problems)
				}
				return
			}
			if !strings.Contains(strings.Join(problems, "\n"), c.want) {
				t.Fatalf("the problems found do not say %q: %q", c.want, problems)
			}
		})
	}
}

func TestEachCheckFailsTestCheckWhenItsArtifactsAreBroken(t *testing.T) {
	passing := extract(t, filepath.Join("testdata", "passing.tar.gz"))
	testCheck := func(dir string) (string, error) {
		child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCheck$", "-test.count=1", "-test.v")
		child.Env = append(os.Environ(), "KITVA_CONFORMANCE_CHECK="+dir)
		out, err := child.CombinedOutput()
		return string(out), err
	}
	if out, err := testCheck(passing); err != nil || !strings.Contains(out, "--- PASS: TestCheck") {
		t.Fatalf("TestCheck on the artifacts of a passing run: %v\n%s", err, out)
	}
	rows := []struct {
		name  string
		plant plant
		want  string
	}{
		{"the list", appendLine("conformance.yaml", "# changed"), "is not the file of v1.37.0"},
		{"the nodes", write("nodes.txt", "v1.37.0\nv1.37.0\n"), "nodes are not three"},
		{"hydrophone", write("hydrophone.exit", "1\n"), "did not exit 0"},
		{"the specs", firstSpec(func(string) []string { return nil }), "1 specs of the list did not pass"},
		{"the flags", remove("endpoint.txt"), "was not saved"},
		{"Kitva's log", appendLine("kitva.log", `time=2026-12-10T14:40:00.000Z level=WARN msg="x"`), "not slog's at INFO"},
		{"the container", sub("container-end.txt", `restarts=0`, "restarts=1"), "restarted or stopped"},
		{"the journal", sub("container-config.txt", `file:///data`, "file:///tmp"), "journal is not file:///data"},
		{"the metrics", remove("metrics.txt"), "no Range or no Txn"},
	}
	if len(rows) != len(checks) {
		t.Fatalf("%d rows for %d checks: each check needs a row that breaks it", len(rows), len(checks))
	}
	for _, c := range rows {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.CopyFS(dir, os.DirFS(passing)); err != nil {
				t.Fatal(err)
			}
			c.plant(t, dir)
			out, err := testCheck(dir)
			if _, ok := errors.AsType[*exec.ExitError](err); !ok {
				t.Fatalf("TestCheck did not fail: %v\n%s", err, out)
			}
			if !strings.Contains(out, c.want) {
				t.Fatalf("TestCheck's output does not say %q:\n%s", c.want, out)
			}
		})
	}
}
