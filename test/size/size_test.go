//go:build size

package size

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	image  = "gcr.io/distroless/static-debian13@sha256:4c2cd1dee442c9a99924a378c7c126fac8fef14771579ef567c3f2bdd7a5122a"
	memory = 3584 << 20
	slack  = 128 << 20
)

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func binaries(t *testing.T) string {
	t.Helper()
	kitva, arch := os.Getenv("KITVA_SIZE_KITVA"), os.Getenv("KITVA_SIZE_ARCH")
	if kitva == "" || arch == "" {
		t.Fatal("KITVA_SIZE_KITVA and KITVA_SIZE_ARCH are not set: run make size")
	}
	dir := t.TempDir()
	data, err := os.ReadFile(kitva)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "kitva"), data, 0o755); err != nil {
		t.Fatal(err)
	}
	build := exec.Command("go", "build", "-tags", "size", "-o", filepath.Join(dir, "journal"), "./journal")
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build ./journal: %v\n%s", err, out)
	}
	return dir
}

type store struct {
	t                    *testing.T
	name, bin            string
	api, admin           string
	starts               int
	mu                   sync.Mutex
	peak, history, bound int64
	client               *clientv3.Client
}

func open(t *testing.T, bin string) *store {
	t.Helper()
	s := &store{t: t, name: fmt.Sprintf("kitva-size-%d", os.Getpid()), bin: bin}
	docker(t, "volume", "create", s.name)
	t.Cleanup(func() {
		names := []string{s.name + "-journal", s.name + "-fork"}
		for n := 1; n <= s.starts; n++ {
			names = append(names, fmt.Sprintf("%s-kitva-%d", s.name, n))
		}
		if t.Failed() && s.starts > 0 {
			out, _ := exec.Command("docker", "logs", "--tail", "40", names[len(names)-1]).CombinedOutput()
			t.Logf("the end of Kitva's log:\n%s", out)
		}
		_ = exec.Command("docker", append([]string{"rm", "--force", "--volumes"}, names...)...).Run()
		_ = exec.Command("docker", "volume", "rm", "--force", s.name).Run()
	})
	docker(t, "run", "-d", "--name", s.name+"-journal", "--cpus", "1", "-p", "127.0.0.1::2379", "-p", "127.0.0.1::9090",
		"-v", bin+":/m:ro", "-v", s.name+":/s", image, "/m/journal", "/s/j.sock")
	port := func(p string) string { return strings.Fields(docker(t, "port", s.name+"-journal", p))[0] }
	s.api, s.admin = port("2379"), "http://"+port("9090")
	ctx, cancel := context.WithCancel(context.Background())
	var sampling sync.WaitGroup
	sampling.Go(func() {
		for ctx.Err() == nil {
			s.sample()
			time.Sleep(5 * time.Millisecond)
		}
	})
	t.Cleanup(func() {
		cancel()
		sampling.Wait()
	})
	return s
}

func (s *store) metrics() map[string]float64 {
	r, err := http.Get(s.admin + "/metrics")
	if err != nil {
		return nil
	}
	defer r.Body.Close()
	values := map[string]float64{}
	for sc := bufio.NewScanner(r.Body); sc.Scan(); {
		if name, value, ok := strings.Cut(sc.Text(), " "); ok {
			if f, err := strconv.ParseFloat(value, 64); err == nil {
				values[name] = f
			}
		}
	}
	return values
}

func (s *store) sample() {
	m := s.metrics()
	held := int64(m["go_memstats_sys_bytes"] - m["go_memstats_heap_released_bytes"])
	history, bound := int64(m["kitva_history_bytes"]), max(256<<20, int64(m["kitva_live_bytes"])/2)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.peak = max(s.peak, held)
	if history >= s.history {
		s.history, s.bound = history, bound
	}
}

func (s *store) start(prefix string) {
	t := s.t
	t.Helper()
	s.starts++
	docker(t, "run", "-d", "--name", fmt.Sprintf("%s-kitva-%d", s.name, s.starts), "--network", "container:"+s.name+"-journal", "--cpus", "2",
		"--memory", fmt.Sprint(memory), "--memory-swap", fmt.Sprint(memory), "-v", s.bin+":/m:ro", "-v", s.name+":/s", image, "/m/kitva", "run", "-journal", "unix:///s/j.sock?prefix="+prefix, "-listen", "0.0.0.0:2379", "-admin", "0.0.0.0:9090")
	for began := time.Now(); ; time.Sleep(20 * time.Millisecond) {
		if r, err := http.Get(s.admin + "/readyz"); err == nil {
			r.Body.Close()
			if r.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Since(began) > 5*time.Minute {
			t.Fatal("Kitva was not ready in five minutes")
		}
	}
	if s.client == nil {
		c, err := clientv3.New(clientv3.Config{Endpoints: []string{s.api}, DialTimeout: 5 * time.Second, Logger: zap.NewNop()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		s.client = c
	}
}

func (s *store) fork(from, to string) {
	t := s.t
	t.Helper()
	name := s.name + "-fork"
	journal := func(prefix string) string { return "unix:///s/j.sock?prefix=" + prefix }
	began := time.Now()
	out, err := exec.Command("docker", "run", "--name", name, "--cpus", "2", "--memory", fmt.Sprint(memory), "--memory-swap", fmt.Sprint(memory),
		"-v", s.bin+":/m:ro", "-v", s.name+":/s", image, "/m/kitva", "fork", "-from", journal(from), "-to", journal(to)).CombinedOutput()
	took := time.Since(began).Round(time.Millisecond)
	if state := docker(t, "inspect", "-f", "{{.State.OOMKilled}} {{.State.ExitCode}}", name); err != nil || state != "false 0" {
		t.Fatalf("kitva fork %s to %s after %v: %v; killed for its memory and exit code are %s, want false 0\n%s", from, to, took, err, state, out)
	}
	t.Logf("a fork of %s to %s: %v\n%s", from, to, took, out)
}

func (s *store) stop() {
	s.t.Helper()
	docker(s.t, "stop", "--time", "30", fmt.Sprintf("%s-kitva-%d", s.name, s.starts))
}

func (s *store) phase(what string, f func()) {
	t := s.t
	t.Helper()
	s.mu.Lock()
	s.peak, s.history, s.bound = 0, 0, 0
	s.mu.Unlock()
	began := time.Now()
	f()
	took, m := time.Since(began).Round(time.Second), s.metrics()
	s.mu.Lock()
	peak, history, bound := s.peak, s.history, s.bound
	s.mu.Unlock()
	t.Logf("%s: %v, a peak of %d MiB, the history's of %d MiB against a bound of %d, %.1f s of processor time and %.0f collections so far", what, took, peak>>20, history>>20, bound>>20, m["process_cpu_seconds_total"], m["go_gc_duration_seconds_count"])
	if peak >= memory {
		t.Errorf("%s peaked at %d MiB, want less than the container's %d", what, peak>>20, memory>>20)
	}
	for _, name := range []string{"kitva_history_bytes", "kitva_live_bytes"} {
		if _, ok := m[name]; !ok {
			t.Errorf("after %s /metrics has no %s", what, name)
		}
	}
	if history > bound+slack {
		t.Errorf("in %s the history weighed %d MiB, want no more than %d MiB past its bound of %d", what, history>>20, slack>>20, bound>>20)
	}
	if got := int64(m["go_gc_gomemlimit_bytes"]); got != memory*9/10 {
		t.Errorf("after %s Go's limit is %d bytes, want %d, 90 %% of the container's", what, got, memory*9/10)
	}
	if state := docker(t, "inspect", "-f", "{{.State.OOMKilled}} {{.State.Running}}", fmt.Sprintf("%s-kitva-%d", s.name, s.starts)); state != "false true" {
		t.Errorf("after %s Kitva's container, killed for its memory and running, is %s, want false true", what, state)
	}
}

func (s *store) puts(workers, n, size int, key func(i int) string) {
	t := s.t
	t.Helper()
	var next atomic.Int64
	var failed atomic.Pointer[error]
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			v := make([]byte, size)
			for failed.Load() == nil {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				_, _ = rand.Read(v)
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				_, err := s.client.Put(ctx, key(i), string(v))
				cancel()
				if err != nil {
					failed.CompareAndSwap(nil, &err)
				}
			}
		})
	}
	wg.Wait()
	if err := failed.Load(); err != nil {
		t.Fatalf("a put of %d B: %v", size, *err)
	}
}

func (s *store) count(prefix string) int64 {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	got, err := s.client.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		s.t.Fatal(err)
	}
	return got.Count
}

func TestSize(t *testing.T) {
	s := open(t, binaries(t))
	s.start("t/")
	objects := (1 << 30) / 5900
	configmap := func(i int) string { return fmt.Sprintf("/registry/configmaps/ns/%08d", i) }
	lease := func(i int) string { return fmt.Sprintf("/registry/leases/ns/%08d", i%5000) }
	secret := func(i int) string { return fmt.Sprintf("/registry/secrets/ns/%08d", i%48) }
	s.phase("1 GiB of random values in objects of 5.9 KB", func() { s.puts(16, objects, 5900, configmap) })
	s.phase("a million rewrites of 500 B over 5,000 keys", func() { s.puts(32, 1_000_000, 500, lease) })
	s.phase("a checkpoint", func() {
		for {
			r, err := http.Post(s.admin+"/checkpoint", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case r.StatusCode == http.StatusOK:
				return
			case r.StatusCode != http.StatusInternalServerError || !strings.Contains(string(body), "a checkpoint is being written"):
				t.Fatalf("POST /checkpoint answered %s: %s", r.Status, body)
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	s.phase("384 puts of 1.4 MiB over 48 keys", func() { s.puts(48, 384, 1400<<10, secret) })
	holds := func(after string) {
		if got := []int64{s.count("/registry/configmaps/"), s.count("/registry/leases/"), s.count("/registry/secrets/")}; got[0] != int64(objects) || got[1] != 5000 || got[2] != 48 {
			t.Errorf("after %s the store holds %v configmaps, leases and secrets, want %d, 5000 and 48", after, got, objects)
		}
	}
	s.stop()
	s.phase("a start from that log", func() { s.start("t/") })
	holds("the start")
	s.stop()
	s.fork("t/", "u/")
	s.phase("a start on the fork", func() { s.start("u/") })
	holds("the start on the fork")
}
