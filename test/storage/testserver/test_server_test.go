package testserver

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.etcd.io/etcd/client/pkg/v3/transport"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"
)

func TestMain(m *testing.M) {
	if mode := os.Getenv("FAKE_KITVA"); mode != "" {
		fakeKitva(mode)
	}
	os.Exit(m.Run())
}

func fakeKitva(mode string) {
	if path := os.Getenv("FAKE_KITVA_ARGS"); path != "" {
		_ = os.WriteFile(path, []byte(strings.Join(os.Args[1:], "\n")), 0o600)
	}
	if path := os.Getenv("FAKE_KITVA_PID"); path != "" {
		_ = os.WriteFile(path, []byte(strconv.Itoa(os.Getpid())), 0o600)
	}
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	admin := fs.String("admin", "", "")
	fs.String("journal", "", "")
	fs.String("listen", "", "")
	fs.String("cert-file", "", "")
	fs.String("key-file", "", "")
	fs.String("trusted-ca-file", "", "")
	fs.Bool("client-cert-auth", false, "")
	_ = fs.Parse(os.Args[2:])

	if mode == "exit-before-ready" {
		fmt.Fprintln(os.Stderr, "fake kitva: exiting before it is ready")
		os.Exit(3)
	}
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if mode == "unready" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		if code, ok := map[string]int{"exit-after-ready": 3, "exit-0-after-ready": 0}[mode]; ok {
			go func() {
				time.Sleep(100 * time.Millisecond)
				os.Exit(code)
			}()
		}
	})
	l, err := net.Listen("tcp", *admin)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake kitva:", err)
		os.Exit(1)
	}
	go http.Serve(l, mux)
	switch mode {
	case "warn":
		fmt.Fprintln(os.Stderr, `time=2026-12-10T00:00:00.000Z level=WARN msg="fake kitva: a checkpoint failed"`)
	case "error":
		fmt.Fprintln(os.Stderr, `time=2026-12-10T00:00:00.000Z level=ERROR msg="fake kitva: a listener failed"`)
	case "grpc":
		fmt.Fprintln(os.Stderr, `2026/12/10 00:00:00 ERROR: [transport] [server-transport 0x1] fake kitva: the connection failed`)
	case "http-panic":
		fmt.Fprintln(os.Stderr, `2026/12/10 00:00:00 http: panic serving 127.0.0.1:1: fake kitva: a handler panicked`)
	}
	fmt.Fprintln(os.Stderr, `time=2026-12-10T00:00:00.000Z level=INFO msg="fake kitva: serving"`)
	<-term
	if mode == "warn-at-stop" {
		fmt.Fprintln(os.Stderr, `time=2026-12-10T00:00:00.000Z level=WARN msg="fake kitva: the lock was not released"`)
	}
	if mode == "exit-66" {
		os.Exit(66)
	}
	os.Exit(0)
}

type recorder struct {
	testing.TB
	mu       sync.Mutex
	failures []string
	cleanups []func()
}

func (r *recorder) Helper() {}

func (r *recorder) Cleanup(f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanups = append(r.cleanups, f)
}

func (r *recorder) record(args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, fmt.Sprint(args...))
}

func (r *recorder) Error(args ...any)                 { r.record(args...) }
func (r *recorder) Errorf(format string, args ...any) { r.record(fmt.Sprintf(format, args...)) }
func (r *recorder) Fatal(args ...any)                 { r.record(args...); runtime.Goexit() }
func (r *recorder) Fatalf(format string, args ...any) {
	r.record(fmt.Sprintf(format, args...))
	runtime.Goexit()
}
func (r *recorder) FailNow() { runtime.Goexit() }
func (r *recorder) Fail()    {}

func (r *recorder) failed() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.failures, "\n")
}

func (r *recorder) finish() string {
	for {
		r.mu.Lock()
		if len(r.cleanups) == 0 {
			r.mu.Unlock()
			return r.failed()
		}
		f := r.cleanups[len(r.cleanups)-1]
		r.cleanups = r.cleanups[:len(r.cleanups)-1]
		r.mu.Unlock()
		f()
	}
}

func runEtcd(t testing.TB, mode string, change func(*embed.Config)) *recorder {
	t.Helper()
	return runEtcdWithin(t, 20*time.Second, mode, change)
}

func runEtcdWithin(t testing.TB, within time.Duration, mode string, change func(*embed.Config)) *recorder {
	t.Helper()
	t.Setenv("KITVA_BINARY", os.Args[0])
	t.Setenv("FAKE_KITVA", mode)
	rec := &recorder{TB: t}
	t.Cleanup(func() { rec.finish() })
	var tweaks []func(*embed.Config)
	if change != nil {
		tweaks = append(tweaks, change)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunEtcd(rec, tweaks...)
	}()
	select {
	case <-done:
	case <-time.After(within):
		t.Fatal("RunEtcd did not return")
	}
	return rec
}

func TestRunEtcdFailsTheTest(t *testing.T) {
	for _, tc := range []struct {
		name, mode, want string
		change           func(*embed.Config)
	}{
		{name: "a kitva that behaves", mode: "ok"},
		{name: "a field it does not map", mode: "ok", want: "QuotaBackendBytes", change: func(c *embed.Config) { c.QuotaBackendBytes = 1 << 20 }},
		{name: "a kitva that exits before it is ready", mode: "exit-before-ready", want: "kitva exited before the end of the test: exit status 3"},
		{name: "a kitva that exits after it is ready", mode: "exit-after-ready", want: "kitva exited before the end of the test: exit status 3"},
		{name: "a kitva that exits 0 after it is ready", mode: "exit-0-after-ready", want: "kitva exited before the end of the test: <nil>"},
		{name: "a kitva that exits 66", mode: "exit-66", want: "kitva exited after SIGTERM with: exit status 66"},
		{name: "a kitva that logs a warning", mode: "warn", want: "kitva logged lines that are not INFO records:\ntime=2026-12-10T00:00:00.000Z level=WARN"},
		{name: "a kitva that logs a warning as it stops", mode: "warn-at-stop", want: "kitva logged lines that are not INFO records:\ntime=2026-12-10T00:00:00.000Z level=WARN"},
		{name: "a kitva that logs an error", mode: "error", want: "kitva logged lines that are not INFO records:\ntime=2026-12-10T00:00:00.000Z level=ERROR"},
		{name: "a kitva that logs a gRPC error", mode: "grpc", want: "kitva logged lines that are not INFO records:\n2026/12/10 00:00:00 ERROR: [transport]"},
		{name: "a kitva whose admin server logs a panic", mode: "http-panic", want: "kitva logged lines that are not INFO records:\n2026/12/10 00:00:00 http: panic serving"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := runEtcd(t, tc.mode, tc.change)
			if strings.HasPrefix(tc.mode, "exit-") && strings.HasSuffix(tc.mode, "after-ready") {
				for deadline := time.Now().Add(10 * time.Second); rec.failed() == "" && time.Now().Before(deadline); {
					time.Sleep(10 * time.Millisecond)
				}
			}
			got := rec.finish()
			if tc.want == "" {
				if got != "" {
					t.Fatalf("failed: %s", got)
				}
				return
			}
			if !strings.Contains(got, tc.want) {
				t.Fatalf("got %q, want it to hold %q", got, tc.want)
			}
		})
	}
}

func assertStopped(t *testing.T, pidFile string) {
	t.Helper()
	b, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(string(b))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		t.Fatalf("the fake kitva, process %d, is still running: %v", pid, err)
	}
}

func TestRunEtcdStopsKitvaWhenItDoesNotReturn(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pid")
	t.Setenv("FAKE_KITVA_PID", pidFile)
	outer := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		runEtcdWithin(outer, 3*time.Second, "unready", nil)
	}()
	<-done
	got := outer.finish()
	if want := "RunEtcd did not return"; !strings.Contains(got, want) {
		t.Fatalf("got %q, want it to hold %q", got, want)
	}
	assertStopped(t, pidFile)
}

func https(c *embed.Config) {
	c.ListenClientUrls[0].Scheme = "https"
	c.AdvertiseClientUrls[0].Scheme = "https"
}

func TestRunEtcdMapsTLSToFlags(t *testing.T) {
	certs, err := transport.SelfCert(zap.NewNop(), t.TempDir(), []string{"localhost"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	ca := filepath.Join(t.TempDir(), "ca.pem")
	pem, err := os.ReadFile(certs.CertFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ca, pem, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		https bool
		tls   transport.TLSInfo
		want  []string
	}{
		{name: "http"},
		{name: "https with a certificate and a key", https: true, tls: transport.TLSInfo{CertFile: certs.CertFile, KeyFile: certs.KeyFile},
			want: []string{"-cert-file", certs.CertFile, "-key-file", certs.KeyFile}},
		{name: "https with a CA and no client certificates asked for", https: true,
			tls:  transport.TLSInfo{CertFile: certs.CertFile, KeyFile: certs.KeyFile, TrustedCAFile: ca},
			want: []string{"-cert-file", certs.CertFile, "-key-file", certs.KeyFile, "-trusted-ca-file", ca}},
		{name: "https with client certificates asked for and no CA", https: true,
			tls:  transport.TLSInfo{CertFile: certs.CertFile, KeyFile: certs.KeyFile, ClientCertAuth: true},
			want: []string{"-cert-file", certs.CertFile, "-key-file", certs.KeyFile, "-client-cert-auth"}},
		{name: "https with a CA and client certificates asked for", https: true,
			tls:  transport.TLSInfo{CertFile: certs.CertFile, KeyFile: certs.KeyFile, TrustedCAFile: ca, ClientCertAuth: true},
			want: []string{"-cert-file", certs.CertFile, "-key-file", certs.KeyFile, "-trusted-ca-file", ca, "-client-cert-auth"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorded := filepath.Join(t.TempDir(), "args")
			t.Setenv("FAKE_KITVA_ARGS", recorded)
			var cfg *embed.Config
			rec := runEtcd(t, "ok", func(c *embed.Config) {
				if tc.https {
					https(c)
				}
				c.ClientTLSInfo = tc.tls
				cfg = c
			})
			if got := rec.finish(); got != "" {
				t.Fatalf("failed: %s", got)
			}
			b, err := os.ReadFile(recorded)
			if err != nil {
				t.Fatal(err)
			}
			want := append([]string{"run", "-journal", "file://" + cfg.Dir + "?prefix=t/", "-listen", cfg.ListenClientUrls[0].Host, "-admin", cfg.ListenPeerUrls[0].Host}, tc.want...)
			if got := strings.Split(string(b), "\n"); !slices.Equal(got, want) {
				t.Fatalf("got %q, want %q", got, want)
			}
		})
	}
}

func TestDifferences(t *testing.T) {
	mapped := func(c *embed.Config) {
		https(c)
		c.ClientTLSInfo.CertFile, c.ClientTLSInfo.KeyFile, c.ClientTLSInfo.TrustedCAFile, c.ClientTLSInfo.ClientCertAuth = "c", "k", "ca", true
	}
	for _, tc := range []struct {
		name   string
		change func(*embed.Config)
		want   []string
	}{
		{name: "nothing changed", change: func(*embed.Config) {}},
		{name: "a progress interval", change: func(c *embed.Config) { c.WatchProgressNotifyInterval = time.Second }},
		{name: "the four fields of TLS that are mapped, with https", change: mapped},
		{name: "the same with http", change: func(c *embed.Config) {
			mapped(c)
			c.ListenClientUrls[0].Scheme = "http"
			c.AdvertiseClientUrls[0].Scheme = "http"
		}, want: []string{"ClientTLSInfo.CertFile", "ClientTLSInfo.ClientCertAuth", "ClientTLSInfo.KeyFile", "ClientTLSInfo.TrustedCAFile"}},
		{name: "https on one of the two client URLs", change: func(c *embed.Config) { c.ListenClientUrls[0].Scheme = "https" }, want: []string{"AdvertiseClientUrls"}},
		{name: "a field of TLS that is not mapped", change: func(c *embed.Config) {
			mapped(c)
			c.ClientTLSInfo.AllowedCNs = []string{"x"}
		}, want: []string{"ClientTLSInfo.AllowedCNs"}},
		{name: "a quota", change: func(c *embed.Config) { c.QuotaBackendBytes = 1 }, want: []string{"QuotaBackendBytes"}},
		{name: "a name", change: func(c *embed.Config) { c.Name = "x" }, want: []string{"InitialCluster", "Name"}},
		{name: "a host", change: func(c *embed.Config) {
			c.ListenClientUrls[0].Host = "example.com:1"
			c.AdvertiseClientUrls[0].Host = "example.com:1"
		}, want: []string{"ListenClientUrls"}},
		{name: "a peer host", change: func(c *embed.Config) {
			c.ListenPeerUrls[0].Host = "example.com:1"
			c.AdvertisePeerUrls[0].Host = "example.com:1"
			c.InitialCluster = c.InitialClusterFromName(c.Name)
		}, want: []string{"ListenPeerUrls"}},
		{name: "a second client URL", change: func(c *embed.Config) {
			c.ListenClientUrls = append(c.ListenClientUrls, c.ListenClientUrls[0])
			c.AdvertiseClientUrls = c.ListenClientUrls
		}, want: []string{"ListenClientUrls"}},
		{name: "an advertised port", change: func(c *embed.Config) { c.AdvertisePeerUrls[0].Host = "127.0.0.1:1" }, want: []string{"AdvertisePeerUrls", "InitialCluster"}},
		{name: "a feature gate", change: func(c *embed.Config) {
			_ = c.ServerFeatureGate.(interface{ Set(string) error }).Set("SetMemberLocalAddr=true")
		}, want: []string{"ServerFeatureGate"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newTestConfig(t)
			tc.change(cfg)
			if got := differences(cfg, newTestConfig(t)); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAvailablePortsAreNeverDrawnTwiceAndBelowTheEphemeralRanges(t *testing.T) {
	p := picker{drawn: map[int]bool{}}
	seen := map[int]bool{}
	for port := 20000; port < 32768; port += 50 {
		if l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port))); err == nil {
			t.Cleanup(func() { l.Close() })
			seen[port] = true
		}
	}
	for range 500 {
		ports, err := p.getAvailablePorts(2)
		if err != nil {
			t.Fatal(err)
		}
		for _, port := range ports {
			if seen[port] || port < 20000 || port >= 32768 {
				t.Fatalf("%d drawn, among %d ports held or drawn before", port, len(seen))
			}
			seen[port] = true
		}
	}
}
