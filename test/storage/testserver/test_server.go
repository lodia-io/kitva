/*
Copyright 2021 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// This file was changed by the Kitva authors from k8s.io/apiserver's pkg/storage/etcd3/testserver/test_server.go:
// RunEtcd starts a kitva process, named by KITVA_BINARY, in place of an embedded etcd, and fails the test on what that process does wrong;
// getAvailablePorts draws ports on 127.0.0.1 below the ephemeral ranges, never one twice, so RunEtcd holds no lock while kitva starts;
// RunEtcd does not start again on a port that another process took meanwhile, which fails the test.
package testserver

import (
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// T is the subset of testing.T or ktesting.TContext needed by this package.
type T interface {
	Cleanup(func())
	Error(args ...any)
	Errorf(format string, args ...any)
	Fail()
	FailNow()
	Failed() bool
	Fatal(args ...any)
	Helper()
	Logf(format string, args ...any)
	Name() string
	TempDir() string
}

// This tells the vet printf checker that methods in the interface must be checked.
//
//nolint:forbidigo
var _ T = &testing.T{}

// picker draws ports below the ephemeral ranges of Linux (from 32768) and macOS (from 49152), probed on 127.0.0.1, where
// kitva binds them, and never one it drew before: the wildcard's probe may return a port held on 127.0.0.1, an
// ephemeral port may go to a connection, and one drawn before to a kitva that has not bound it yet, before the kitva it
// is given to binds it.
type picker struct {
	sync.Mutex
	drawn map[int]bool
}

var availablePorts = picker{drawn: map[int]bool{}}

func (p *picker) getAvailablePorts(count int) ([]int, error) {
	p.Lock()
	defer p.Unlock()
	ports := []int{}
	for tries := 0; len(ports) < count; tries++ {
		if tries == 1000 {
			return nil, fmt.Errorf("%d free ports below 32768 not found", count)
		}
		port := 20000 + rand.IntN(32768-20000)
		if p.drawn[port] {
			continue
		}
		p.drawn[port] = true
		l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			continue
		}
		l.Close()
		ports = append(ports, port)
	}
	return ports, nil
}

// newTestConfig returns a configuration for an embedded etcd server.
// The configuration is based on embed.NewConfig(), with the following adjustments:
//   - sets UnsafeNoFsync = true to improve test performance (only reasonable in a test-only
//     single-member server we never intend to restart or keep data from)
//   - uses free ports for client and peer listeners
//   - cleans up the data directory on test termination
//   - silences server logs other than errors
func newTestConfig(t T) *embed.Config {
	cfg := embed.NewConfig()

	cfg.UnsafeNoFsync = true

	ports, err := availablePorts.getAvailablePorts(2)
	if err != nil {
		t.Fatal(err)
	}
	clientURL := url.URL{Scheme: "http", Host: net.JoinHostPort("127.0.0.1", strconv.Itoa(ports[0]))}
	peerURL := url.URL{Scheme: "http", Host: net.JoinHostPort("127.0.0.1", strconv.Itoa(ports[1]))}

	cfg.ListenPeerUrls = []url.URL{peerURL}
	cfg.AdvertisePeerUrls = []url.URL{peerURL}
	cfg.ListenClientUrls = []url.URL{clientURL}
	cfg.AdvertiseClientUrls = []url.URL{clientURL}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)

	cfg.ZapLoggerBuilder = embed.NewZapLoggerBuilder(zaptest.NewLogger(t, zaptest.Level(zapcore.ErrorLevel)).Named("etcd-server"))
	cfg.Dir = t.TempDir()
	os.Chmod(cfg.Dir, 0700)
	return cfg
}

// RunEtcd starts a kitva process with a test configuration run through
// any provided configuration tweak functions, and returns a client connected to it.
// The process is terminated when the test ends.
func RunEtcd(t T, tweakConfig ...func(cfg *embed.Config)) *kubernetes.Client {
	t.Helper()

	cfg := newTestConfig(t)
	for _, f := range tweakConfig {
		f(cfg)
	}
	if len(tweakConfig) > 0 {
		if diff := differences(cfg, newTestConfig(t)); len(diff) > 0 {
			t.Fatal("the config differs from newTestConfig's in what kitva does not follow: " + strings.Join(diff, ", "))
		}
	}
	binary := os.Getenv("KITVA_BINARY")
	if binary == "" {
		t.Fatal("KITVA_BINARY names no kitva binary")
	}

	// The port newTestConfig drew for peers serves kitva's /readyz.
	admin := cfg.ListenPeerUrls[0].Host
	journal := url.URL{Scheme: "file", Path: cfg.Dir, RawQuery: "prefix=t/"}
	args := []string{"run", "-journal", journal.String(), "-listen", cfg.ListenClientUrls[0].Host, "-admin", admin}
	if cfg.ListenClientUrls[0].Scheme == "https" {
		args = append(args, "-cert-file", cfg.ClientTLSInfo.CertFile, "-key-file", cfg.ClientTLSInfo.KeyFile)
		if cfg.ClientTLSInfo.TrustedCAFile != "" {
			args = append(args, "-trusted-ca-file", cfg.ClientTLSInfo.TrustedCAFile)
		}
		if cfg.ClientTLSInfo.ClientCertAuth {
			args = append(args, "-client-cert-auth")
		}
	}
	logPath, exited := startKitva(t, binary, args)
	waitReady(t, admin, logPath, exited)

	tlsConfig, err := cfg.ClientTLSInfo.ClientConfig()
	if err != nil {
		t.Fatal(err)
	}

	client, err := kubernetes.New(clientv3.Config{
		TLS:         tlsConfig,
		Endpoints:   []string{cfg.AdvertiseClientUrls[0].String()},
		DialTimeout: 10 * time.Second,
		Logger:      zaptest.NewLogger(t, zaptest.Level(zapcore.ErrorLevel)).Named("etcd-client"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Close()
	})
	kubernetesRecorder := storagetesting.NewKubernetesRecorder(client.Kubernetes)
	client.KV = storagetesting.NewKVRecorder(client.KV, kubernetesRecorder)
	client.Kubernetes = kubernetesRecorder
	return client
}

// differences lists the fields cfg sets to something other than what newTestConfig builds, and kitva does not follow.
// Left out are the data directory, the ports and the cluster derived from them, the logger, and what RunEtcd maps to flags:
// the four fields of ClientTLSInfo that kitva takes, when the client URLs are https.
// WatchProgressNotifyInterval has no flag: kitva sends its progress every 10 s, and the two tests that ask for 1 s pass.
func differences(cfg, want *embed.Config) []string {
	var diff []string
	tls := len(cfg.ListenClientUrls) == 1 && cfg.ListenClientUrls[0].Scheme == "https"

	got, ref := reflect.ValueOf(cfg).Elem(), reflect.ValueOf(want).Elem()
	for i := range got.NumField() {
		field := got.Type().Field(i)
		switch field.Name {
		case "Dir", "ZapLoggerBuilder", "WatchProgressNotifyInterval", "InitialCluster",
			"ListenPeerUrls", "AdvertisePeerUrls", "ListenClientUrls", "AdvertiseClientUrls", "ClientTLSInfo":
			continue
		}
		if field.IsExported() && !reflect.DeepEqual(got.Field(i).Interface(), ref.Field(i).Interface()) {
			diff = append(diff, field.Name)
		}
	}

	scheme := "http"
	if tls {
		scheme = "https"
	}
	wantClient := withoutPorts(want.ListenClientUrls)
	for i := range wantClient {
		wantClient[i].Scheme = scheme
	}
	for name, ok := range map[string]bool{
		"ListenPeerUrls":      reflect.DeepEqual(withoutPorts(cfg.ListenPeerUrls), withoutPorts(want.ListenPeerUrls)),
		"ListenClientUrls":    reflect.DeepEqual(withoutPorts(cfg.ListenClientUrls), wantClient),
		"AdvertisePeerUrls":   reflect.DeepEqual(cfg.AdvertisePeerUrls, cfg.ListenPeerUrls),
		"AdvertiseClientUrls": reflect.DeepEqual(cfg.AdvertiseClientUrls, cfg.ListenClientUrls),
		"InitialCluster":      cfg.InitialCluster == cfg.InitialClusterFromName(cfg.Name),
	} {
		if !ok {
			diff = append(diff, name)
		}
	}

	gotTLS, wantTLS := reflect.ValueOf(cfg.ClientTLSInfo), reflect.ValueOf(want.ClientTLSInfo)
	for i := range gotTLS.NumField() {
		field := gotTLS.Type().Field(i)
		switch field.Name {
		case "CertFile", "KeyFile", "TrustedCAFile", "ClientCertAuth":
			if tls {
				continue
			}
		}
		if field.IsExported() && !reflect.DeepEqual(gotTLS.Field(i).Interface(), wantTLS.Field(i).Interface()) {
			diff = append(diff, "ClientTLSInfo."+field.Name)
		}
	}
	slices.Sort(diff)
	return diff
}

func withoutPorts(urls []url.URL) []url.URL {
	out := slices.Clone(urls)
	for i := range out {
		out[i].Host = out[i].Hostname()
	}
	return out
}

var info = regexp.MustCompile(`^time=\S+ level=INFO `)

// startKitva starts the process and fails the test, with the process's log, when it exits before the end of the test,
// exits other than 0 after SIGTERM at the end, a race report included, or logs a line that is not an INFO record of slog's text format:
// kitva reports a failed listener, checkpoint, collection, segment or release of its lock only there,
// and a race report, a panic, gRPC's errors and net/http's "http: panic serving" are other lines in the same log.
func startKitva(t T, binary string, args []string) (logPath string, exited <-chan struct{}) {
	t.Helper()
	logPath = filepath.Join(t.TempDir(), "kitva.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, args...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{}
	// Pdeathsig exists on Linux only; a test binary that a timeout kills runs no cleanup.
	if field := reflect.ValueOf(cmd.SysProcAttr).Elem().FieldByName("Pdeathsig"); field.IsValid() {
		field.Set(reflect.ValueOf(syscall.SIGKILL))
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	var stopping atomic.Bool
	var early bool
	var waitErr error
	done := make(chan struct{})
	go func() {
		err := cmd.Wait()
		waitErr = err
		if !stopping.Load() {
			early = true
			t.Errorf("kitva exited before the end of the test: %v\n%s", err, readLog(logPath))
		}
		close(done)
	}()
	t.Cleanup(func() {
		stopping.Store(true)
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Errorf("kitva did not stop within 30 s of SIGTERM\n%s", readLog(logPath))
		}
		logFile.Close()
		if early {
			return
		}
		if waitErr != nil {
			t.Errorf("kitva exited after SIGTERM with: %v\n%s", waitErr, readLog(logPath))
		}
		if lines := notInfo(readLog(logPath)); len(lines) > 0 {
			t.Errorf("kitva logged lines that are not INFO records:\n%s", strings.Join(lines, "\n"))
		}
	})
	return logPath, done
}

func notInfo(log string) (lines []string) {
	for line := range strings.Lines(log) {
		if line = strings.TrimSuffix(line, "\n"); !info.MatchString(line) {
			lines = append(lines, line)
		}
	}
	return lines
}

func waitReady(t T, admin, logPath string, exited <-chan struct{}) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	deadline := time.After(60 * time.Second)
	for {
		resp, err := client.Get("http://" + admin + "/readyz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		select {
		case <-exited:
			t.FailNow()
		case <-deadline:
			t.Fatal("kitva took too long to start: " + readLog(logPath))
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func readLog(path string) string {
	b, _ := os.ReadFile(path)
	return string(b)
}
