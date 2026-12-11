// Package conformance runs Kubernetes' conformance suite with hydrophone on a kind cluster whose API server's only store
// is a Kitva container, and checks what the run saved.
package conformance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"sigs.k8s.io/kind/pkg/apis/config/v1alpha4"
	"sigs.k8s.io/yaml"
)

const (
	// A bump moves kind in go.mod, this version to the tag of kind's default node image, and the list's SHA-256 together.
	kubernetesVersion = "v1.37.0"
	conformanceSHA256 = "e0d4721c3fcc3e36200638cdeda3aa11500d3dfdfba3f903602eb1864b34a1c7"
	listURL           = "https://raw.githubusercontent.com/kubernetes/kubernetes/" + kubernetesVersion + "/test/conformance/testdata/conformance.yaml"

	runLabel  = "io.kitva.conformance.run"
	network   = "kind"
	adminPort = "9090/tcp"
	manifest  = "/etc/kubernetes/manifests/kube-apiserver.yaml"

	stopPoll = 250 * time.Millisecond
	killWait = 10 * time.Second

	containerState  = "running={{.State.Running}} restarting={{.State.Restarting}} restarts={{.RestartCount}} exit={{.State.ExitCode}} started={{.State.StartedAt}}"
	containerConfig = `cmd={{join .Config.Cmd " "}} mounts={{range .Mounts}}{{.Type}}:{{.Destination}} {{end}}`
	containerIP     = `{{(index .NetworkSettings.Networks "` + network + `").IPAddress}}`
	kubeletVersions = `jsonpath={range .items[*]}{.status.nodeInfo.kubeletVersion}{"\n"}{end}`
)

// tools are the executables a run calls, which a test replaces with fakes.
type tools struct {
	docker, make, kind, hydrophone string
}

// A run makes a container, a volume, an image tag and a kind cluster, each named after its id, and saves its artifacts in dir.
type run struct {
	id         string
	dir        string
	kubeconfig string
	tools      tools
	admin      string
}

func (r *run) name() string  { return "kitva-conformance-" + r.id }
func (r *run) image() string { return "kitva:conformance-" + r.id }

func (r *run) path(name string) string { return filepath.Join(r.dir, name) }

func (r *run) save(t testing.TB, name, data string) {
	t.Helper()
	if err := os.WriteFile(r.path(name), []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
}

// record writes run-pid before run-id, by which cleanUpRuns finds a run, so that a run with an id has a process id.
func (r *run) record(t testing.TB) {
	t.Helper()
	r.save(t, "run-pid", strconv.Itoa(os.Getpid())+"\n")
	r.save(t, "run-id", r.id+"\n")
}

// output runs a command and returns what it printed on stdout; its error carries what it printed on stderr.
func output(ctx context.Context, name string, args ...string) (string, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s %s: %w\n%s", filepath.Base(name), strings.Join(args, " "), err, &stderr)
	}
	return stdout.String(), nil
}

func stream(ctx context.Context, w io.Writer, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = w, w
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s %s: %w", filepath.Base(name), strings.Join(args, " "), err)
	}
	return nil
}

func get(ctx context.Context, url string, timeout time.Duration) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return body, err
}

func networkCreateArgs() []string {
	return []string{"network", "create", "--driver", "bridge", "--opt", "com.docker.network.bridge.enable_ip_masquerade=true", network}
}

func (r *run) volumeCreateArgs() []string {
	return []string{"volume", "create", "--label", runLabel + "=" + r.id, r.name()}
}

func (r *run) kitvaRunArgs() []string {
	return []string{"run", "--detach", "--name", r.name(), "--label", runLabel + "=" + r.id, "--network", network, "--restart", "no",
		"--publish", "127.0.0.1::" + adminPort, "--volume", r.name() + ":/data",
		r.image(), "run", "-journal", "file:///data?prefix=conformance/", "-listen", ":2379", "-admin", ":9090"}
}

func kindConfig(endpoint string) ([]byte, error) {
	return yaml.Marshal(v1alpha4.Cluster{
		Kind: "Cluster", APIVersion: "kind.x-k8s.io/v1alpha4",
		Nodes: []v1alpha4.Node{{Role: v1alpha4.ControlPlaneRole}, {Role: v1alpha4.WorkerRole}, {Role: v1alpha4.WorkerRole}},
		KubeadmConfigPatches: []string{fmt.Sprintf(`kind: ClusterConfiguration
etcd:
  external:
    endpoints:
    - %s
`, endpoint)},
	})
}

// kindCreateArgs keeps the nodes of a failed create (--retain), so that the cleanup can export their logs.
func (r *run) kindCreateArgs() []string {
	return []string{"create", "cluster", "--name", r.name(), "--retain", "--config", r.path("kind.yaml"), "--kubeconfig", r.kubeconfig, "--wait", "300s"}
}

// hydrophoneArgs disable the progress status, which execs into the conformance pod every 30 s and stops hydrophone when the
// log it reads lacks the count of specs.
func (r *run) hydrophoneArgs() []string {
	return []string{"--kubeconfig", r.kubeconfig, "--conformance", "--parallel", "4", "--output-dir", r.dir, "--disable-progress-status"}
}

// runSuite runs hydrophone, and only then reads Kitva's metrics, its log and the container's end state, so that they
// cover the whole suite.
func (r *run) runSuite(ctx context.Context, t testing.TB) {
	t.Helper()
	log, err := os.Create(r.path("hydrophone.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	start := time.Now()
	err = stream(ctx, io.MultiWriter(log, t.Output()), r.tools.hydrophone, r.hydrophoneArgs()...)
	status := 0
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		status = exit.ExitCode()
	} else if err != nil {
		status = -1
		t.Error(err)
	}
	r.save(t, "hydrophone.exit", strconv.Itoa(status)+"\n")
	if ctx.Err() != nil {
		t.Fatalf("hydrophone was stopped after %s: %v", time.Since(start).Round(time.Second), ctx.Err())
	}
	t.Logf("hydrophone exited %d after %s", status, time.Since(start).Round(time.Second))

	if metrics, err := get(ctx, r.admin+"/metrics", 10*time.Second); err != nil {
		t.Logf("Kitva's metrics: %v", err)
	} else {
		r.save(t, "metrics.txt", string(metrics))
	}
	r.saveKitvaLog(ctx, t)
	state, err := output(ctx, r.tools.docker, "inspect", "--format", containerState, r.name())
	if err != nil {
		t.Error(err)
	}
	r.save(t, "container-end.txt", state)
}

func (r *run) saveKitvaLog(ctx context.Context, t testing.TB) {
	t.Helper()
	f, err := os.Create(r.path("kitva.log"))
	if err != nil {
		t.Error(err)
		return
	}
	defer f.Close()
	if err := stream(ctx, f, r.tools.docker, "logs", r.name()); err != nil {
		t.Error(err)
	}
}

var containerID = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (r *run) containersArgs() []string {
	return []string{"ps", "--all", "--quiet", "--no-trunc", "--filter", "label=" + runLabel + "=" + r.id}
}

func (r *run) volumesArgs() []string {
	return []string{"volume", "ls", "--quiet", "--filter", "label=" + runLabel + "=" + r.id}
}

// listed runs a listing command and keeps the words that wanted accepts: a warning docker prints is not a name.
func listed(ctx context.Context, name string, args []string, wanted func(string) bool) ([]string, error) {
	out, err := output(ctx, name, args...)
	return slices.DeleteFunc(strings.Fields(out), func(word string) bool { return !wanted(word) }), err
}

// cleanUp saves Kitva's log unless the run saved it, and kind's logs when the run failed, then removes the cluster, the
// container, the volume and the image tag that bear the run's id, and nothing else.
func (r *run) cleanUp(ctx context.Context, t testing.TB, failed bool) {
	t.Helper()
	containers, err := listed(ctx, r.tools.docker, r.containersArgs(), containerID.MatchString)
	if err != nil {
		t.Error(err)
	}
	if _, err := os.Stat(r.path("kitva.log")); errors.Is(err, os.ErrNotExist) && len(containers) > 0 {
		r.saveKitvaLog(ctx, t)
	}

	clusters, err := output(ctx, r.tools.kind, "get", "clusters")
	if err != nil {
		t.Error(err)
	}
	if slices.Contains(strings.Fields(clusters), r.name()) {
		if failed {
			if err := stream(ctx, t.Output(), r.tools.kind, "export", "logs", r.path("kind-logs"), "--name", r.name()); err != nil {
				t.Error(err)
			}
		}
		if err := stream(ctx, t.Output(), r.tools.kind, "delete", "cluster", "--name", r.name(), "--kubeconfig", r.kubeconfig); err != nil {
			t.Error(err)
		}
	}

	if len(containers) > 0 {
		if _, err := output(ctx, r.tools.docker, append([]string{"rm", "--force", "--volumes"}, containers...)...); err != nil {
			t.Error(err)
		}
	}
	volumes, err := listed(ctx, r.tools.docker, r.volumesArgs(), func(word string) bool { return word == r.name() })
	if err != nil {
		t.Error(err)
	}
	if len(volumes) > 0 {
		if _, err := output(ctx, r.tools.docker, append([]string{"volume", "rm", "--force"}, volumes...)...); err != nil {
			t.Error(err)
		}
	}
	images, err := output(ctx, r.tools.docker, "image", "ls", "--quiet", r.image())
	if err != nil {
		t.Error(err)
	}
	if strings.TrimSpace(images) != "" {
		if _, err := output(ctx, r.tools.docker, "image", "rm", r.image()); err != nil {
			t.Error(err)
		}
	}
}

var runID = regexp.MustCompile(`^[0-9a-f]{8}$`)

func lives(pid int) bool {
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func inspect(ctx context.Context, pid int) (state, args string, err error) {
	out, err := output(ctx, "ps", "-ww", "-o", "stat=", "-o", "args=", "-p", strconv.Itoa(pid))
	if err != nil && lives(pid) {
		return "", "", err
	}
	state, args, _ = strings.Cut(strings.TrimSpace(out), " ")
	return state, strings.TrimSpace(args), nil
}

func isRunOf(args, dir string) bool {
	fields := strings.Fields(args)
	if len(fields) == 0 || filepath.Base(fields[0]) != "conformance.test" {
		return false
	}
	var runs, holds bool
	for _, field := range fields[1:] {
		if pattern, ok := strings.CutPrefix(field, "-test.run="); ok {
			runs = strings.Contains(pattern, "TestConformance")
		}
		if outputDir, ok := strings.CutPrefix(field, "-test.outputdir="); ok {
			holds = strings.HasPrefix(dir, filepath.Clean(outputDir)+string(filepath.Separator))
		}
	}
	return runs && holds
}

// A zombie has ended: it waits only for its parent.
func ended(ctx context.Context, pid int, wait time.Duration) bool {
	for deadline := time.Now().Add(wait); ; time.Sleep(stopPoll) {
		if state, _, err := inspect(ctx, pid); err == nil && (state == "" || strings.HasPrefix(state, "Z")) {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
	}
}

// descendants returns the processes below pid, found by their parents: they are lost once pid is killed.
func descendants(ctx context.Context, pid int) ([]int, error) {
	out, err := output(ctx, "ps", "-A", "-o", "pid=", "-o", "ppid=")
	if err != nil {
		return nil, err
	}
	children := map[int][]int{}
	for line := range strings.Lines(out) {
		var child, parent int
		if _, err := fmt.Sscan(line, &child, &parent); err == nil {
			children[parent] = append(children[parent], child)
		}
	}
	var found []int
	for queue := []int{pid}; len(queue) > 0; queue = queue[1:] {
		found = append(found, children[queue[0]]...)
		queue = append(queue, children[queue[0]]...)
	}
	return found, nil
}

// stopRun sends the conformance test of the run in dir SIGINT, so that it cleans up after itself, and kills it and its
// children when it has not ended within grace. A process that is not that test is a pid that was reused: nothing is sent to
// it. It returns whether the run's process is gone.
func stopRun(ctx context.Context, t testing.TB, pid int, dir string, grace time.Duration) bool {
	t.Helper()
	state, args, err := inspect(ctx, pid)
	if err != nil {
		t.Error(err)
		return false
	}
	if state == "" || strings.HasPrefix(state, "Z") {
		return true
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Error(err)
		return false
	}
	if !isRunOf(args, abs) {
		t.Logf("process %d is %q, not the test of the run in %s: not signalled", pid, args, dir)
		return true
	}
	t.Logf("process %d is the test of the run in %s: SIGINT, so that it cleans up after itself", pid, dir)
	if err := syscall.Kill(pid, syscall.SIGINT); err != nil && !errors.Is(err, syscall.ESRCH) {
		t.Error(err)
		return false
	}
	if ended(ctx, pid, grace) {
		return true
	}
	t.Logf("process %d did not end within %s of SIGINT: killed with its children", pid, grace)
	below, err := descendants(ctx, pid)
	if err != nil {
		t.Error(err)
	}
	for _, p := range append([]int{pid}, below...) {
		if err := syscall.Kill(p, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			t.Error(err)
		}
	}
	if !ended(ctx, pid, killWait) {
		t.Errorf("process %d lives after SIGKILL", pid)
		return false
	}
	return true
}

// cleanUpRuns cleans up each run under dir whose process is gone; a run with no run-pid is cleaned too. A run whose process
// lives is left alone, or stopped first when stop, the time its test has to clean up, is not 0.
func cleanUpRuns(ctx context.Context, t testing.TB, under string, tools tools, stop time.Duration) {
	t.Helper()
	err := filepath.WalkDir(under, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.Name() != "run-id" {
			return err
		}
		dir := filepath.Dir(path)
		id := strings.TrimSpace(firstLine(dir, "run-id"))
		if !runID.MatchString(id) {
			t.Errorf("%s holds no run id: %q", path, id)
			return nil
		}
		if recorded := strings.TrimSpace(firstLine(dir, "run-pid")); recorded != "" {
			pid, err := strconv.ParseInt(recorded, 10, 32)
			if err != nil || pid <= 0 {
				t.Errorf("%s holds no process id: %q", filepath.Join(dir, "run-pid"), recorded)
				return nil
			}
			if lives(int(pid)) {
				if stop == 0 {
					t.Logf("run %s, %s: its process %d lives, left alone", id, dir, pid)
					return nil
				}
				if !stopRun(ctx, t, int(pid), dir, stop) {
					return nil
				}
			}
		}
		t.Logf("run %s, %s", id, dir)
		r := &run{id: id, dir: dir, kubeconfig: filepath.Join(t.TempDir(), "kubeconfig"), tools: tools}
		r.cleanUp(ctx, t, true)
		return nil
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
}

// report runs the checks of the artifacts in dir, logs what each found and fails t with each problem, and returns whether
// none found any.
func report(t testing.TB, dir string, checks ...check) bool {
	t.Helper()
	ok := true
	for _, c := range checks {
		found, problems := c(dir)
		if len(problems) == 0 {
			t.Log(found)
		}
		for _, p := range problems {
			t.Error(p)
			ok = false
		}
	}
	return ok
}

func reportAll(t testing.TB, dir string) {
	t.Helper()
	report(t, dir, checks...)
}
