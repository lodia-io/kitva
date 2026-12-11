//go:build conformance

package conformance

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestConformance(t *testing.T) {
	start := time.Now()
	ctx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r := &run{id: fmt.Sprintf("%08x", rand.Uint32()), dir: t.ArtifactDir(), kubeconfig: filepath.Join(t.TempDir(), "kubeconfig")}
	r.save(t, "run-id", r.id+"\n")
	t.Logf("run %s", r.id)
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	r.tools = tools{docker: "docker", make: "make", kind: goTool(ctx, t, "kind"), hydrophone: goTool(ctx, t, "hydrophone")}
	t.Cleanup(func() { r.cleanUp(context.Background(), t, t.Failed()) })

	r.fetchList(ctx, t)
	endpoint := r.startKitva(ctx, t, root)
	r.createCluster(ctx, t, endpoint)
	r.checkControlPlane(ctx, t)
	r.runSuite(ctx, t)
	report(t, r.dir, checks...)
	t.Logf("run %s done after %s", r.id, time.Since(start).Round(time.Second))
}

// goTool builds a tool of go.mod, once and cached, and returns its executable.
func goTool(ctx context.Context, t *testing.T, name string) string {
	t.Helper()
	path, err := output(ctx, "go", "tool", "-n", name)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(path)
}

func TestCheck(t *testing.T) {
	dir := os.Getenv("KITVA_CONFORMANCE_CHECK")
	if dir == "" {
		t.Skip("KITVA_CONFORMANCE_CHECK names no directory of a run's artifacts")
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		t.Fatalf("%s is not a directory: %v", dir, err)
	}
	report(t, dir, checks...)
}

var runID = regexp.MustCompile(`^[0-9a-f]{8}$`)

// TestCleanup removes what bears the id of each run whose artifacts are under KITVA_CONFORMANCE_CLEANUP, and saves the
// logs of what it finds there, for a run that was stopped before its own cleanup.
func TestCleanup(t *testing.T) {
	under := os.Getenv("KITVA_CONFORMANCE_CLEANUP")
	if under == "" {
		t.Skip("KITVA_CONFORMANCE_CLEANUP names no directory of runs' artifacts")
	}
	kind := goTool(t.Context(), t, "kind")
	err := filepath.WalkDir(under, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.Name() != "run-id" {
			return err
		}
		id := strings.TrimSpace(firstLine(filepath.Dir(path), "run-id"))
		if !runID.MatchString(id) {
			t.Errorf("%s holds no run id: %q", path, id)
			return nil
		}
		t.Logf("run %s, %s", id, filepath.Dir(path))
		r := &run{id: id, dir: filepath.Dir(path), kubeconfig: filepath.Join(t.TempDir(), "kubeconfig"), tools: tools{docker: "docker", kind: kind}}
		r.cleanUp(t.Context(), t, true)
		return nil
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
}

func (r *run) fetchList(ctx context.Context, t testing.TB) {
	t.Helper()
	list, err := get(ctx, listURL, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	r.save(t, "conformance.yaml", string(list))
	found, problems := checkList(r.dir)
	if len(problems) > 0 {
		t.Fatalf("the conformance list is not the one pinned: %s", strings.Join(problems, "; "))
	}
	t.Log(found)
}

func (r *run) startKitva(ctx context.Context, t testing.TB, root string) string {
	t.Helper()
	if err := stream(ctx, t.Output(), r.tools.make, "-C", root, "image", "IMAGE="+r.image()); err != nil {
		t.Fatal(err)
	}
	if _, err := output(ctx, r.tools.docker, "network", "inspect", network); err != nil {
		if _, err := output(ctx, r.tools.docker, networkCreateArgs()...); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range [][]string{r.volumeCreateArgs(), r.kitvaRunArgs()} {
		if _, err := output(ctx, r.tools.docker, args...); err != nil {
			t.Fatal(err)
		}
	}
	ports, err := output(ctx, r.tools.docker, "port", r.name(), adminPort)
	if err != nil {
		t.Fatal(err)
	}
	address, _, _ := strings.Cut(ports, "\n")
	if _, port, err := net.SplitHostPort(address); err != nil {
		t.Fatalf("docker port %s %s printed %q: %v", r.name(), adminPort, ports, err)
	} else {
		r.admin = "http://" + net.JoinHostPort("127.0.0.1", port)
	}

	start := time.Now()
	for {
		_, err := get(ctx, r.admin+"/readyz", 2*time.Second)
		if err == nil {
			break
		}
		if ctx.Err() != nil || time.Since(start) > 30*time.Second {
			t.Fatalf("Kitva was not ready after %s: %v", time.Since(start).Round(time.Second), err)
		}
		time.Sleep(time.Second)
	}
	t.Logf("Kitva %s is ready after %s", r.name(), time.Since(start).Round(time.Millisecond))

	ip, err := output(ctx, r.tools.docker, "inspect", "--format", containerIP, r.name())
	if err != nil {
		t.Fatal(err)
	}
	if ip = strings.TrimSpace(ip); ip == "" {
		t.Fatalf("Kitva has no address on the network %s", network)
	}
	endpoint := "http://" + net.JoinHostPort(ip, "2379")
	r.save(t, "endpoint.txt", endpoint+"\n")
	for _, saved := range []struct{ name, format string }{{"container-start.txt", containerState}, {"container-config.txt", containerConfig}} {
		state, err := output(ctx, r.tools.docker, "inspect", "--format", saved.format, r.name())
		if err != nil {
			t.Fatal(err)
		}
		r.save(t, saved.name, state)
	}
	return endpoint
}

func (r *run) createCluster(ctx context.Context, t testing.TB, endpoint string) {
	t.Helper()
	config, err := kindConfig(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	r.save(t, "kind.yaml", string(config))
	start := time.Now()
	if err := stream(ctx, t.Output(), r.tools.kind, r.kindCreateArgs()...); err != nil {
		t.Fatal(err)
	}
	t.Logf("the cluster %s is ready after %s", r.name(), time.Since(start).Round(time.Second))
}

// checkControlPlane requires, before the suite runs, three nodes at the version and Kitva as kube-apiserver's only store.
func (r *run) checkControlPlane(ctx context.Context, t testing.TB) {
	t.Helper()
	node := r.name() + "-control-plane"
	for _, saved := range []struct {
		name string
		args []string
	}{
		{"nodes.txt", []string{"exec", node, "kubectl", "--kubeconfig", "/etc/kubernetes/admin.conf", "get", "nodes", "--output", kubeletVersions}},
		{"kube-apiserver.yaml", []string{"exec", node, "cat", manifest}},
	} {
		out, err := output(ctx, r.tools.docker, saved.args...)
		if err != nil {
			t.Fatal(err)
		}
		r.save(t, saved.name, out)
	}
	if !report(t, r.dir, checkNodes, checkFlags) {
		t.Fatal("the control plane does not run on Kitva as designed")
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
