package bench

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
)

// tail keeps the last max bytes written to it, for etcd's benchmark logs megabytes of gRPC's INFO lines to stderr, wanted only when it fails.
type tail struct {
	buf []byte
	max int
}

func (t *tail) Write(p []byte) (int, error) {
	t.buf = append(t.buf, p...)
	if len(t.buf) > 2*t.max {
		t.buf = append(t.buf[:0], t.buf[len(t.buf)-t.max:]...)
	}
	return len(p), nil
}

func (t *tail) String() string {
	b := t.buf
	if len(b) > t.max {
		b = b[len(b)-t.max:]
	}
	return string(b)
}

var requestsPerSecond = regexp.MustCompile(`(?m)^\s*Requests/sec:\s+(\S+)$`)

// parseReport reads the requests a second that etcd's benchmark prints with --precise, in full.
// The benchmark exits 0 whatever failed and lists failed requests under Error distribution, which fails the run.
func parseReport(out string) (float64, error) {
	if _, failed, found := strings.Cut(out, "\nError distribution:\n"); found {
		return 0, fmt.Errorf("requests failed:\n%s", failed)
	}
	m := requestsPerSecond.FindStringSubmatch(out)
	if m == nil {
		return 0, fmt.Errorf("the report has no Requests/sec:\n%s", out)
	}
	return strconv.ParseFloat(m[1], 64)
}

func benchmarkOf(ctx context.Context, bin string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, bin, args...) //nolint:gosec // the binary is the benchmark this run built
	var out bytes.Buffer
	stderr := &tail{max: 8 << 10}
	cmd.Stdout, cmd.Stderr = &out, stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("benchmark %s: %w\n%s", strings.Join(args, " "), err, stderr)
	}
	return out.String(), nil
}

const valueBytes = 1024

func putArgs(s *server, clients, conns, total int) []string {
	return []string{
		"--endpoints", s.endpoint, "--clients", strconv.Itoa(clients), "--conns", strconv.Itoa(conns), "--precise",
		"put", "--total", strconv.Itoa(total), "--val-size", strconv.Itoa(valueBytes), "--sequential-keys", "--key-space-size", strconv.Itoa(total),
	}
}

func getArgs(s *server, key string, clients, conns, total int) []string {
	return []string{
		"--endpoints", s.endpoint, "--clients", strconv.Itoa(clients), "--conns", strconv.Itoa(conns), "--precise",
		"range", key, "--total", strconv.Itoa(total),
	}
}

// loadSpec is one run of etcd's benchmark: total puts or, with get, gets of one key, from clients clients on conns connections.
type loadSpec struct {
	name                  string
	get                   bool
	clients, conns, total int
}

func (l loadSpec) args(s *server) []string {
	if l.get {
		return getArgs(s, getKey, l.clients, l.conns, l.total)
	}
	return putArgs(s, l.clients, l.conns, l.total)
}

// load returns the requests a second the benchmark reports for args, which send total requests, and the server's CPU in microseconds a request.
func (e *env) load(ctx context.Context, s *server, m meter, total int, args []string) (rps, cpuUS float64, err error) {
	before, err := m.cpu()
	if err != nil {
		return 0, 0, err
	}
	out, err := benchmarkOf(ctx, e.bins.benchmark, args...)
	if dead := s.alive(); dead != nil {
		return 0, 0, dead
	}
	if err != nil {
		return 0, 0, err
	}
	after, err := m.cpu()
	if err != nil {
		return 0, 0, err
	}
	if rps, err = parseReport(out); err != nil {
		return 0, 0, fmt.Errorf("%s: %w", s.key, err)
	}
	return rps, (after - before) * 1e6 / float64(total), nil
}
