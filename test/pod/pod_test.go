//go:build pod

package pod

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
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

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const image = "gcr.io/distroless/static-debian13@sha256:4c2cd1dee442c9a99924a378c7c126fac8fef14771579ef567c3f2bdd7a5122a"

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
	kitva, arch := os.Getenv("KITVA_POD_KITVA"), os.Getenv("KITVA_POD_ARCH")
	if kitva == "" || arch == "" {
		t.Fatal("KITVA_POD_KITVA and KITVA_POD_ARCH are not set: run make pod")
	}
	dir := t.TempDir()
	data, err := os.ReadFile(kitva)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "kitva"), data, 0o755); err != nil {
		t.Fatal(err)
	}
	build := exec.Command("go", "build", "-tags", "pod", "-o", filepath.Join(dir, "inside"), "./inside")
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build ./inside: %v\n%s", err, out)
	}
	return dir
}

type pod struct {
	name, admin string
	client      *clientv3.Client
}

func start(t *testing.T, bin, memory string) *pod {
	t.Helper()
	p := &pod{name: fmt.Sprintf("kitva-pod-%d-%s", os.Getpid(), memory)}
	journal, kitva := p.name+"-journal", p.name+"-kitva"
	docker(t, "volume", "create", p.name)
	t.Cleanup(func() {
		if t.Failed() {
			out, _ := exec.Command("docker", "logs", "--tail", "40", kitva).CombinedOutput()
			t.Logf("the end of Kitva's log:\n%s", out)
		}
		_ = exec.Command("docker", "rm", "--force", "--volumes", kitva, journal).Run()
		_ = exec.Command("docker", "volume", "rm", "--force", p.name).Run()
	})
	mounts := []string{"-v", bin + ":/m:ro", "-v", p.name + ":/s"}
	docker(t, append(append([]string{"run", "-d", "--name", journal, "--cpus", "1", "--memory", "4g", "-p", "127.0.0.1::2379", "-p", "127.0.0.1::9090"}, mounts...), image, "/m/inside", "journal", "/s/j.sock")...)
	docker(t, append(append([]string{"run", "-d", "--name", kitva, "--network", "container:" + journal, "--cpus", "2", "--memory", memory, "--memory-swap", memory}, mounts...),
		image, "/m/inside", "kitva", "/m/kitva", "run", "-journal", "unix:///s/j.sock?prefix=t/", "-listen", "0.0.0.0:2379", "-admin", "0.0.0.0:9090")...)
	port := func(p string) string { return strings.Fields(docker(t, "port", journal, p))[0] }
	p.admin = "http://" + port("9090")
	for began := time.Now(); ; time.Sleep(100 * time.Millisecond) {
		if r, err := http.Get(p.admin + "/readyz"); err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			r.Body.Close()
			if r.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Since(began) > time.Minute {
			t.Fatal("Kitva was not ready in a minute")
		}
	}
	p.client = connect(t, port("2379"))
	return p
}

func connect(t *testing.T, endpoint string) *clientv3.Client {
	t.Helper()
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second, Logger: zap.NewNop()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func (p *pod) metric(name string) int64 {
	r, err := http.Get(p.admin + "/metrics")
	if err != nil {
		return 0
	}
	defer r.Body.Close()
	for sc := bufio.NewScanner(r.Body); sc.Scan(); {
		if value, ok := strings.CutPrefix(sc.Text(), name+" "); ok {
			f, _ := strconv.ParseFloat(value, 64)
			return int64(f)
		}
	}
	return 0
}

func (p *pod) sample(t *testing.T, name string) (peak func() int64) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var most int64
	var sampling sync.WaitGroup
	sampling.Go(func() {
		for ctx.Err() == nil {
			most = max(most, p.metric(name))
			time.Sleep(5 * time.Millisecond)
		}
	})
	peak = func() int64 {
		cancel()
		sampling.Wait()
		return most
	}
	t.Cleanup(func() { peak() })
	return peak
}

func (p *pod) end(t *testing.T, began time.Time) {
	t.Helper()
	docker(t, "stop", "--time", "30", p.name+"-kitva")
	logs := docker(t, "logs", p.name+"-kitva")
	var starts, kills, peak int64
	if i := strings.LastIndex(logs, "inside: starts "); i < 0 {
		t.Fatalf("the container's log has no count of starts:\n%s", logs)
	} else if _, err := fmt.Sscanf(logs[i:], "inside: starts %d oom_kill %d peak %d", &starts, &kills, &peak); err != nil {
		t.Fatal(err)
	}
	t.Logf("%v; the peak of what the container cannot reclaim: %d MiB", time.Since(began).Round(time.Second), peak>>20)
	if starts != 1 || kills != 0 {
		t.Fatalf("Kitva started %d times and the kernel killed %d processes for memory, want once and none", starts, kills)
	}
}

type load struct {
	workers, size, n int
	key              func(i int) string
	untilRefused     bool
	connectionEach   bool
}

func (l load) run(t *testing.T, c *clientv3.Client) (landed, refused int64) {
	t.Helper()
	var next, ok, full atomic.Int64
	var failed atomic.Pointer[error]
	var wg sync.WaitGroup
	for range l.workers {
		c := c
		if l.connectionEach {
			c = connect(t, c.Endpoints()[0])
		}
		wg.Go(func() {
			v := make([]byte, l.size)
			for failed.Load() == nil && (!l.untilRefused || full.Load() == 0) {
				i := int(next.Add(1) - 1)
				if i >= l.n {
					return
				}
				_, _ = rand.Read(v)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				_, err := c.Put(ctx, l.key(i), string(v))
				cancel()
				switch {
				case err == nil:
					ok.Add(1)
				case errors.Is(err, rpctypes.ErrNoSpace):
					full.Add(1)
				default:
					failed.CompareAndSwap(nil, &err)
				}
			}
		})
	}
	wg.Wait()
	if err := failed.Load(); err != nil {
		t.Fatalf("after %d puts: %v", ok.Load(), *err)
	}
	return ok.Load(), full.Load()
}

func inUse(t *testing.T, c *clientv3.Client) (inUse, quota int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := c.Status(ctx, c.Endpoints()[0])
	if err != nil {
		t.Fatal(err)
	}
	return st.DbSizeInUse, st.DbSizeQuota
}

func TestPod(t *testing.T) {
	bin := binaries(t)
	configmap := func(i int) string { return fmt.Sprintf("/registry/configmaps/ns/%08d", i) }

	t.Run("a history of rewrites in 512 MiB", func(t *testing.T) {
		began := time.Now()
		p := start(t, bin, "512m")
		history := p.sample(t, "kitva_history_bytes")
		objects := (100 << 20) / 5900
		for _, l := range []load{
			{workers: 16, size: 5900, n: objects, key: configmap},
			{workers: 16, size: 5900, n: 200_000, key: func(i int) string { return configmap(i % objects) }},
			{workers: 32, size: 500, n: 1_000_000, key: func(i int) string { return fmt.Sprintf("/registry/leases/ns/%08d", i%5000) }},
		} {
			if landed, refused := l.run(t, p.client); landed != int64(l.n) || refused != 0 {
				t.Fatalf("%d of %d puts of %d B landed and %d were refused for space", landed, l.n, l.size, refused)
			}
		}
		peak := history()
		t.Logf("the peak of the history: %d MiB", peak>>20)
		if peak == 0 {
			t.Error("no history was read from /metrics")
		}
		if peak >= 128<<20 {
			t.Errorf("the history weighed up to %d MiB, want less than 128, twice its least size of an eighth of 512 MiB", peak>>20)
		}
		p.end(t, began)
	})

	t.Run("large writes from 128 connections in 512 MiB", func(t *testing.T) {
		began := time.Now()
		p := start(t, bin, "512m")
		for _, l := range []load{
			{workers: 16, size: 5900, n: (100 << 20) / 5900, key: configmap},
			{workers: 128, size: 1400 << 10, n: 2000, key: func(i int) string { return fmt.Sprintf("/registry/secrets/ns/%08d", i%48) }, connectionEach: true},
		} {
			if landed, refused := l.run(t, p.client); landed != int64(l.n) || refused != 0 {
				t.Fatalf("%d of %d puts of %d B landed and %d were refused for space", landed, l.n, l.size, refused)
			}
		}
		p.end(t, began)
	})

	t.Run("objects to the quota in 2 GiB", func(t *testing.T) {
		began := time.Now()
		p := start(t, bin, "2g")
		if landed, refused := (load{workers: 16, size: 5900, n: (5 << 29) / 5900, key: configmap, untilRefused: true}).run(t, p.client); refused == 0 {
			t.Fatalf("%d objects of 5.9 KB landed and none was refused", landed)
		}
		used, quota := inUse(t, p.client)
		if weight := int64(len(configmap(0)) + 5900 + 256); quota != (2<<30)/3 || used > quota || used <= quota-weight {
			t.Fatalf("refused with %d in use under a quota of %d, want a third of 2 GiB and less than an object's %d below it", used, quota, weight)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		del, err := p.client.Delete(ctx, configmap(0), clientv3.WithRange(configmap(10_000)))
		if err != nil || del.Deleted != 10_000 {
			t.Fatalf("a delete of 10,000 objects at the quota: %v, %v", del, err)
		}
		p.end(t, began)
	})

	t.Run("values of 30 B to the quota in 2 GiB", func(t *testing.T) {
		began := time.Now()
		p := start(t, bin, "2g")
		key := func(i int) string { return fmt.Sprintf("/registry/events/ns/%09d", i) }
		if landed, refused := (load{workers: 64, size: 30, n: 1 << 30, key: key, untilRefused: true}).run(t, p.client); refused == 0 {
			t.Fatalf("%d values of 30 B landed and none was refused", landed)
		}
		if used, quota := inUse(t, p.client); used > quota || used <= quota-int64(len(key(0))+30+256) {
			t.Fatalf("refused with %d in use under a quota of %d", used, quota)
		}
		p.end(t, began)
	})
}
