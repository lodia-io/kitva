package bench

import (
	"strings"
	"testing"
)

const goodReport = `bench with linearizable range

Summary:
  Total:	1.0312345678 secs.
  Slowest:	0.0123 secs.
  Fastest:	0.00004 secs.
  Average:	0.0001 secs.
  Stddev:	0.00002 secs.
  Requests/sec:	96973.12345678901

Response time histogram:
  0.00004 [1]	|
`

func TestTheRequestsASecondAreReadFromThePreciseReport(t *testing.T) {
	got, err := parseReport(goodReport)
	if err != nil || got != 96973.12345678901 {
		t.Errorf("got %v, %v", got, err)
	}
}

func TestAReportWithOneFailedRequestIsAnError(t *testing.T) {
	report := goodReport + "\nError distribution:\n  [1]\trpc error: code = Unavailable desc = the connection is closing\n"
	_, err := parseReport(report)
	if err == nil || !strings.Contains(err.Error(), "the connection is closing") {
		t.Errorf("got %v", err)
	}
}

func TestAReportOfOnlyFailuresIsAnErrorAndSoIsOneWithNoRate(t *testing.T) {
	for name, report := range map[string]string{
		"only failures": "\nError distribution:\n  [10000]\tcontext deadline exceeded\n",
		"nothing":       "",
		"no rate":       "\nSummary:\n  Total:\t1 secs.\n",
	} {
		if got, err := parseReport(report); err == nil {
			t.Errorf("%s: got %v with no error", name, got)
		}
	}
}

func TestTheTailKeepsTheLastBytesWrittenAndNoMore(t *testing.T) {
	w := &tail{max: 10}
	for _, chunk := range []string{"0123456789", "abcdefghij", "klm", "NOPQRSTUVWXYZ", "!"} {
		if n, err := w.Write([]byte(chunk)); n != len(chunk) || err != nil {
			t.Fatalf("Write(%q) = %d, %v", chunk, n, err)
		}
	}
	if got := w.String(); got != "RSTUVWXYZ!" {
		t.Errorf("got %q", got)
	}
	if got := len(w.buf); got > 2*w.max {
		t.Errorf("the buffer grew to %d bytes", got)
	}
}

func TestTheLoadsAreTheArgumentsOfEtcdsBenchmark(t *testing.T) {
	s := &server{endpoint: "127.0.0.1:2379"}
	put := strings.Join(putArgs(s, 32, 32, 50000), " ")
	if want := "--endpoints 127.0.0.1:2379 --clients 32 --conns 32 --precise put --total 50000 --val-size 1024 --sequential-keys --key-space-size 50000"; put != want {
		t.Errorf("put: got %q, want %q", put, want)
	}
	get := strings.Join(getArgs(s, "k", 1000, 100, 200000), " ")
	if want := "--endpoints 127.0.0.1:2379 --clients 1000 --conns 100 --precise range k --total 200000"; get != want {
		t.Errorf("get: got %q, want %q", get, want)
	}
}

func TestTheBenchmarksStderrIsKeptOnlyForAFailureAndOnlyItsEnd(t *testing.T) {
	noise := "yes 'INFO: grpc noise' | head -c 3000000 >&2; "
	out, err := benchmarkOf(t.Context(), "sh", "-c", noise+"echo 'Requests/sec: 5'")
	if err != nil || strings.TrimSpace(out) != "Requests/sec: 5" {
		t.Errorf("got %q, %v", out, err)
	}
	_, err = benchmarkOf(t.Context(), "sh", "-c", noise+"x=last; echo \"the $x words\" >&2; exit 3")
	if err == nil || !strings.Contains(err.Error(), "the last words") || !strings.Contains(err.Error(), "exit status 3") || len(err.Error()) > 10<<10 {
		t.Errorf("got an error of %d bytes: %.200v", len(err.Error()), err)
	}
}

func TestALoadReturnsTheRateItReportsAndTheCPUOfTheServerAMicrosecondARequest(t *testing.T) {
	s := helper(t, "ends")
	m, err := newMeter(burner(t).Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{bins: binaries{benchmark: "sh"}}
	rps, cpu, err := e.load(t.Context(), s, m, 1000, []string{"-c", "sleep 0.4; echo '  Requests/sec:\t12345.5'"})
	if err != nil || rps != 12345.5 {
		t.Fatalf("got %v requests a second, %v", rps, err)
	}
	if cpu < 100 || cpu > 500 {
		t.Errorf("a core busy for 0.4 s over 1000 requests is about 400 µs a request, got %v", cpu)
	}
}

func TestALoadWithAFailedRequestFailsTheRunWithTheServersLog(t *testing.T) {
	s := helper(t, "ends")
	ready(t, s)
	m, err := newMeter(s.pid)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{bins: binaries{benchmark: "sh"}}
	_, _, err = e.load(t.Context(), s, m, 1000, []string{"-c", "printf 'Requests/sec: 9\\n\\nError distribution:\\n  [1]\\tcontext deadline exceeded\\n'"})
	if err == nil || !strings.Contains(err.Error(), "context deadline exceeded") || !strings.Contains(err.Error(), "the end of its log:\nready") {
		t.Errorf("got %v", err)
	}
}

func TestALoadThatExitsWithAnErrorFailsTheRunWithTheServersLog(t *testing.T) {
	s := helper(t, "ends")
	ready(t, s)
	m, err := newMeter(s.pid)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{bins: binaries{benchmark: "sh"}}
	_, _, err = e.load(t.Context(), s, m, 1000, []string{"-c", "x=gave; echo \"the client $x up\" >&2; exit 1"})
	if err == nil || !strings.Contains(err.Error(), "the client gave up") || !strings.Contains(err.Error(), "the end of its log:\nready") {
		t.Errorf("got %v", err)
	}
}

func TestALoadOnAServerThatDiedFailsTheRunWithTheServersLog(t *testing.T) {
	alive := helper(t, "ends")
	m, err := newMeter(alive.pid)
	if err != nil {
		t.Fatal(err)
	}
	dead := helper(t, "dies")
	<-dead.done
	e := &env{bins: binaries{benchmark: "sh"}}
	_, _, err = e.load(t.Context(), dead, m, 1000, []string{"-c", "x=gave; echo \"the client $x up\" >&2; exit 1"})
	if err == nil || !strings.Contains(err.Error(), "the helper's last words") || strings.Contains(err.Error(), "the client gave up") {
		t.Errorf("got %v", err)
	}
}
