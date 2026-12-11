package conformance

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/kind/pkg/apis/config/defaults"
	"sigs.k8s.io/kind/pkg/apis/config/v1alpha4"
	"sigs.k8s.io/yaml"
)

const (
	testID   = "0123abcd"
	testName = "kitva-conformance-" + testID
)

func fakeTools(t *testing.T, cases string) (fake tools, calls string) {
	t.Helper()
	bin, calls := t.TempDir(), filepath.Join(t.TempDir(), "calls")
	path := func(name string) string {
		script := fmt.Sprintf("#!/bin/sh\necho \"K=$KUBECONFIG %s $*\" >> '%s'\ncase \"%s $*\" in\n%s\nesac\n", name, calls, name, cases)
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
		return filepath.Join(bin, name)
	}
	return tools{docker: path("docker"), make: path("make"), kind: path("kind"), hydrophone: path("hydrophone")}, calls
}

func callsIn(t *testing.T, calls string) []string {
	t.Helper()
	data, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	return lines(data)
}

func TestKitvaRunsOnKindsNetworkWithItsJournalInAVolumeOfItsRun(t *testing.T) {
	r := &run{id: testID}
	for _, c := range []struct {
		name      string
		got, want []string
	}{
		{"the network", networkCreateArgs(), []string{"network", "create", "--driver", "bridge", "--opt", "com.docker.network.bridge.enable_ip_masquerade=true", "kind"}},
		{"the volume", r.volumeCreateArgs(), []string{"volume", "create", "--label", "io.kitva.conformance.run=" + testID, testName}},
		{"the container", r.kitvaRunArgs(), []string{"run", "--detach", "--name", testName, "--label", "io.kitva.conformance.run=" + testID,
			"--network", "kind", "--restart", "no", "--publish", "127.0.0.1::9090/tcp", "--volume", testName + ":/data",
			"kitva:conformance-" + testID, "run", "-journal", "file:///data?prefix=conformance/", "-listen", ":2379", "-admin", ":9090"}},
	} {
		if !slices.Equal(c.got, c.want) {
			t.Errorf("%s is made with %q, want %q", c.name, c.got, c.want)
		}
	}
}

func TestTheClusterHasKitvaAsItsOnlyEtcd(t *testing.T) {
	const endpoint = "http://172.18.0.9:2379"
	config, err := kindConfig(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	var cluster v1alpha4.Cluster
	if err := yaml.UnmarshalStrict(config, &cluster); err != nil {
		t.Fatalf("%v:\n%s", err, config)
	}
	var roles []v1alpha4.NodeRole
	for _, n := range cluster.Nodes {
		roles = append(roles, n.Role)
	}
	if want := []v1alpha4.NodeRole{v1alpha4.ControlPlaneRole, v1alpha4.WorkerRole, v1alpha4.WorkerRole}; cluster.Kind != "Cluster" || cluster.APIVersion != "kind.x-k8s.io/v1alpha4" || !slices.Equal(roles, want) {
		t.Errorf("the cluster is %s %s with nodes %q, want Cluster kind.x-k8s.io/v1alpha4 with %q", cluster.Kind, cluster.APIVersion, roles, want)
	}
	if len(cluster.KubeadmConfigPatches) != 1 {
		t.Fatalf("the cluster has %d kubeadm patches, want 1", len(cluster.KubeadmConfigPatches))
	}
	var patch struct {
		Kind string `json:"kind"`
		Etcd struct {
			External struct {
				Endpoints []string `json:"endpoints"`
			} `json:"external"`
		} `json:"etcd"`
	}
	if err := yaml.UnmarshalStrict([]byte(cluster.KubeadmConfigPatches[0]), &patch); err != nil {
		t.Fatal(err)
	}
	if patch.Kind != "ClusterConfiguration" || !slices.Equal(patch.Etcd.External.Endpoints, []string{endpoint}) {
		t.Errorf("the kubeadm patch is %+v, want a ClusterConfiguration with the external etcd %s alone", patch, endpoint)
	}

	r := &run{id: testID, dir: "/artifacts", kubeconfig: "/run/kubeconfig"}
	if got, want := r.kindCreateArgs(), []string{"create", "cluster", "--name", testName, "--retain", "--config", "/artifacts/kind.yaml", "--kubeconfig", "/run/kubeconfig", "--wait", "300s"}; !slices.Equal(got, want) {
		t.Errorf("kind is called as %q, want %q", got, want)
	}
}

func TestKindsDefaultNodeImageIsOfThePinnedVersion(t *testing.T) {
	_, tag, _ := strings.Cut(defaults.Image, ":")
	if version, _, _ := strings.Cut(tag, "@"); version != kubernetesVersion {
		t.Errorf("kind's default node image is %s, not of %s: move kubernetesVersion and conformanceSHA256 with kind", defaults.Image, kubernetesVersion)
	}
}

func TestKitvasStateIsReadAfterHydrophoneHasRunOnTheRunsCluster(t *testing.T) {
	for _, exit := range []int{0, 1} {
		t.Run(fmt.Sprintf("hydrophone exits %d", exit), func(t *testing.T) {
			fake, calls := fakeTools(t, fmt.Sprintf(`"hydrophone "*) echo out; echo err >&2; exit %d ;;
"docker logs "*) echo 'a line of Kitva' ;;
"docker inspect "*) echo 'a state' ;;`, exit))
			metrics := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				f, err := os.OpenFile(calls, os.O_APPEND|os.O_WRONLY, 0)
				if err == nil {
					_, err = fmt.Fprintf(f, "GET %s\n", req.URL.Path)
					f.Close()
				}
				if err != nil {
					t.Error(err)
				}
				fmt.Fprintln(w, "metrics")
			}))
			defer metrics.Close()
			r := &run{id: testID, dir: t.TempDir(), kubeconfig: "/run/kubeconfig", tools: fake, admin: metrics.URL}

			r.runSuite(t.Context(), t)

			want := []string{
				"K=/nonexistent hydrophone --kubeconfig /run/kubeconfig --conformance --parallel 4 --output-dir " + r.dir + " --disable-progress-status",
				"GET /metrics",
				"K=/nonexistent docker logs " + testName,
				"K=/nonexistent docker inspect --format " + containerState + " " + testName,
			}
			if got := callsIn(t, calls); !slices.Equal(got, want) {
				t.Errorf("the calls are\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			for name, want := range map[string]string{
				"hydrophone.exit":   fmt.Sprintf("%d\n", exit),
				"hydrophone.log":    "out\nerr\n",
				"metrics.txt":       "metrics\n",
				"kitva.log":         "a line of Kitva\n",
				"container-end.txt": "a state\n",
			} {
				if got := read(t, r.path(name)); got != want {
					t.Errorf("%s holds %q, want %q", name, got, want)
				}
			}
		})
	}
}

func TestTheCleanupRemovesWhatBearsTheRunsIDAlone(t *testing.T) {
	const (
		idA    = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
		idB    = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		filter = "--filter label=io.kitva.conformance.run=" + testID
	)
	everything := `"docker ps "*) echo 'WARNING: deadbeef0123 is slow'; echo ` + idA + `; echo ` + idB + ` ;;
"docker logs "*) echo 'a line of Kitva' ;;
"kind get clusters") printf 'kind\nkitva-conformance-89abcdef\n` + testName + `\n' ;;
"docker volume ls "*) printf 'WARNING: slow\n` + testName + `\n' ;;
"docker image ls "*) echo 0123456789ab ;;`
	nothing := `"kind get clusters") printf 'kind\nkitva-conformance-89abcdef\n' ;;`
	for _, c := range []struct {
		name          string
		cases         string
		failed, saved bool
		want          []string
	}{
		{"after a failed run that left everything", everything, true, false, []string{
			"docker ps --all --quiet --no-trunc " + filter,
			"docker logs " + testName,
			"kind get clusters",
			"kind export logs {dir}/kind-logs --name " + testName,
			"kind delete cluster --name " + testName + " --kubeconfig /run/kubeconfig",
			"docker rm --force --volumes " + idA + " " + idB,
			"docker volume ls --quiet " + filter,
			"docker volume rm --force " + testName,
			"docker image ls --quiet kitva:conformance-" + testID,
			"docker image rm kitva:conformance-" + testID,
		}},
		{"after a run that passed", everything, false, true, []string{
			"docker ps --all --quiet --no-trunc " + filter,
			"kind get clusters",
			"kind delete cluster --name " + testName + " --kubeconfig /run/kubeconfig",
			"docker rm --force --volumes " + idA + " " + idB,
			"docker volume ls --quiet " + filter,
			"docker volume rm --force " + testName,
			"docker image ls --quiet kitva:conformance-" + testID,
			"docker image rm kitva:conformance-" + testID,
		}},
		{"when nothing bears the id", nothing, true, false, []string{
			"docker ps --all --quiet --no-trunc " + filter,
			"kind get clusters",
			"docker volume ls --quiet " + filter,
			"docker image ls --quiet kitva:conformance-" + testID,
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake, calls := fakeTools(t, c.cases)
			r := &run{id: testID, dir: t.TempDir(), kubeconfig: "/run/kubeconfig", tools: fake}
			if c.saved {
				write("kitva.log", "saved by the run\n")(t, r.dir)
			}

			r.cleanUp(t.Context(), t, c.failed)

			var want []string
			for _, call := range c.want {
				want = append(want, "K=/nonexistent "+strings.ReplaceAll(call, "{dir}", r.dir))
			}
			if got := callsIn(t, calls); !slices.Equal(got, want) {
				t.Errorf("the calls are\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			_, err := os.Stat(r.path("kitva.log"))
			if saved, want := err == nil, c.saved || c.cases == everything; saved != want {
				t.Errorf("kitva.log is saved: %v, want %v", saved, want)
			}
		})
	}
}

func TestTheCleanupLeavesARunWhoseProcessLives(t *testing.T) {
	under := t.TempDir()
	plant := func(id string, files map[string]string) {
		dir := filepath.Join(under, id)
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		for name, content := range files {
			write(name, content)(t, dir)
		}
	}
	ended := exec.Command("sh", "-c", "exit 0")
	if err := ended.Run(); err != nil {
		t.Fatal(err)
	}
	plant("00000001", nil)
	(&run{id: "00000001", dir: filepath.Join(under, "00000001")}).record(t)
	for name, want := range map[string]string{"run-id": "00000001\n", "run-pid": strconv.Itoa(os.Getpid()) + "\n"} {
		if got := read(t, filepath.Join(under, "00000001", name)); got != want {
			t.Errorf("the run recorded %q in %s, want %q", got, name, want)
		}
	}
	plant("00000002", map[string]string{"run-id": "00000002\n", "run-pid": strconv.Itoa(ended.Process.Pid) + "\n"})
	plant("00000003", map[string]string{"run-id": "00000003\n"})
	fake, calls := fakeTools(t, `"kind get clusters") echo kind ;;`)

	cleanUpRuns(t.Context(), t, under, fake)

	var cleaned []string
	for _, call := range callsIn(t, calls) {
		if _, id, ok := strings.Cut(call, "docker ps --all --quiet --no-trunc --filter label=io.kitva.conformance.run="); ok {
			cleaned = append(cleaned, id)
		}
	}
	if want := []string{"00000002", "00000003"}; !slices.Equal(cleaned, want) {
		t.Errorf("the runs cleaned are %q, want %q: the run of this process lives and is left alone, the runs of an ended process and of none are not", cleaned, want)
	}
}

type recorder struct {
	testing.TB
	errors []string
}

func (r *recorder) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

func TestARunWhoseRecordedProcessIdCannotBeOneIsNotCleaned(t *testing.T) {
	for _, c := range []struct {
		pid            string
		valid, cleaned bool
	}{
		{pid: "abc"},
		{pid: "12 34"},
		{pid: "0"},
		{pid: "-1"},
		{pid: "2147483648"},
		{pid: "4294967295"},
		{pid: "4294967296"},
		{pid: "99999999999999999999"},
		{pid: "1", valid: true},
		{pid: "2147483647", valid: true, cleaned: true},
	} {
		t.Run(c.pid, func(t *testing.T) {
			under := t.TempDir()
			write("run-id", "00000001\n")(t, under)
			write("run-pid", c.pid+"\n")(t, under)
			fake, calls := fakeTools(t, `"kind get clusters") echo kind ;;`)
			rec := &recorder{TB: t}

			cleanUpRuns(t.Context(), rec, under, fake)

			data, err := os.ReadFile(calls)
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if cleaned := strings.Contains(string(data), "docker ps"); cleaned != c.cleaned {
				t.Errorf("the run is cleaned: %v, want %v", cleaned, c.cleaned)
			}
			if c.valid && len(rec.errors) > 0 {
				t.Errorf("a process id of %s is refused: %q", c.pid, rec.errors)
			}
			if !c.valid && (len(rec.errors) != 1 || !strings.Contains(rec.errors[0], "holds no process id")) {
				t.Errorf("a process id of %s is not refused as one: %q", c.pid, rec.errors)
			}
		})
	}
}

type failing struct {
	testing.TB
	failed bool
}

func (f *failing) Fatal(...any) {
	f.failed = true
	panic(f)
}

func TestTheProcessIdIsRecordedBeforeTheRunId(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "run-id"), 0o755); err != nil {
		t.Fatal(err)
	}
	stopped := &failing{TB: t}
	func() {
		defer func() {
			if v := recover(); v != stopped {
				panic(v)
			}
		}()
		(&run{id: testID, dir: dir}).record(stopped)
	}()
	if !stopped.failed {
		t.Fatal("recording the run id did not fail")
	}
	if _, err := os.Stat(filepath.Join(dir, "run-pid")); err != nil {
		t.Errorf("a run id that could not be written was not preceded by a process id: %v", err)
	}
}

func TestEveryCommandSeesAKubeconfigThatDoesNotExist(t *testing.T) {
	if os.Getenv("KITVA_CONFORMANCE_CHILD") != "" {
		if got := os.Getenv("KUBECONFIG"); got != "/nonexistent" {
			t.Fatalf("KUBECONFIG is %q", got)
		}
		return
	}
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEveryCommandSeesAKubeconfigThatDoesNotExist$", "-test.count=1")
	child.Env = append(os.Environ(), "KITVA_CONFORMANCE_CHILD=1", "KUBECONFIG="+filepath.Join(t.TempDir(), "current"))
	if out, err := child.CombinedOutput(); err != nil {
		t.Fatalf("the tests see the KUBECONFIG they were started with: %v\n%s", err, out)
	}
}
