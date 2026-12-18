package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.kitva.io/kitva/internal/ledger"
)

func serving(t *testing.T, answer http.HandlerFunc) (address string) {
	t.Helper()
	s := httptest.NewServer(answer)
	t.Cleanup(s.Close)
	return s.Listener.Addr().String()
}

func TestAQuestionGoesToItsAddressAloneAndTakesOnlyASmallSign(t *testing.T) {
	const sign = `{"holder":"a","term":3,"end":41}`
	var elsewhere atomic.Int64
	other := serving(t, func(w http.ResponseWriter, _ *http.Request) {
		elsewhere.Add(1)
		_, _ = io.WriteString(w, sign)
	})
	for _, c := range []struct {
		name   string
		answer http.HandlerFunc
		ok     bool
	}{
		{"a sign", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/alive" {
				t.Errorf("the question is %s %s", r.Method, r.URL)
			}
			_, _ = io.WriteString(w, sign)
		}, true},
		{"a sign with another status", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, sign)
		}, false},
		{"a redirect", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://"+other+"/alive", http.StatusFound)
		}, false},
		{"what is no sign", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") }, false},
		{"a long body", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, sign+strings.Repeat(" ", 1<<20)+"x")
		}, true},
		{"a long header", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X", strings.Repeat("x", 1<<16))
			_, _ = io.WriteString(w, sign)
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := asker()(t.Context(), serving(t, c.answer))
			if c.ok != (err == nil && got == ledger.Sign{Holder: "a", Term: 3, End: 41}) {
				t.Errorf("it was taken for %v, %v", got, err)
			}
		})
	}
	if elsewhere.Load() != 0 {
		t.Error("a question followed a redirect")
	}
}

func TestAQuestionEndsWithItsContext(t *testing.T) {
	held := make(chan struct{})
	defer close(held)
	address := serving(t, func(http.ResponseWriter, *http.Request) { <-held })
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	began := time.Now()
	if sign, err := asker()(ctx, address); !errors.Is(err, context.DeadlineExceeded) || time.Since(began) > 5*time.Second {
		t.Errorf("a question nobody answered returned %v, %v after %v", sign, err, time.Since(began))
	}
}

func child(t *testing.T, test string, env ...string) *exec.Cmd {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(self, "-test.run=^"+test+"$", "-test.count=1", "-test.timeout=1m")
	cmd.Env = append(os.Environ(), env...)
	return cmd
}

func TestAQuestionPassesByTheProxyOfTheEnvironment(t *testing.T) {
	if os.Getenv("KITVA_TEST_ASKS") != "" {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if sign, err := asker()(ctx, "192.0.2.1:9090"); err == nil {
			t.Errorf("an address that reaches nobody answered %v", sign)
		}
		return
	}
	var asked atomic.Int64
	proxy := serving(t, func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		_, _ = io.WriteString(w, `{"holder":"a","term":3,"end":41}`)
	})
	out, err := child(t, t.Name(), "KITVA_TEST_ASKS=1", "HTTP_PROXY=http://"+proxy, "http_proxy=http://"+proxy).CombinedOutput()
	if err != nil || asked.Load() != 0 {
		t.Errorf("the proxy saw %d questions: %v\n%s", asked.Load(), err, out)
	}
}

func TestTheProcessAnotherTestKills(t *testing.T) {
	args := os.Getenv("KITVA_TEST_RUN")
	if args == "" {
		t.Skip("KITVA_TEST_RUN names no flags")
	}
	if err := run(t.Context(), slog.New(slog.NewTextHandler(os.Stderr, nil)), strings.Fields(args)); err != nil {
		t.Fatal(err)
	}
}

func TestAStandbyThatIsAnsweredSendsNothingAndServesSoonAfterTheWriterIsKilled(t *testing.T) {
	const ttl = 3 * time.Second
	where := "file://" + t.TempDir() + "?prefix=t/"
	first := &running{finished: make(chan struct{}), listen: ports.addr(t), admin: ports.addr(t)}
	writer := child(t, "TestTheProcessAnotherTestKills", "KITVA_TEST_RUN=-journal "+where+" -lock-ttl 3s -lock-renew 1s -listen "+first.listen+" -admin "+first.admin+" -advertise "+first.admin)
	if err := writer.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = writer.Process.Kill()
		_ = writer.Wait()
	})
	eventually(t, "a writer", first, func() bool { return first.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, first)

	admin := ports.addr(t)
	second := start(t, "-journal", where, "-lock-ttl", "3s", "-lock-renew", "1s", "-admin", admin, "-advertise", admin)
	second.admin = admin
	requests := func() (all float64) {
		for _, m := range second.families(t)["kitva_journal_requests_total"].GetMetric() {
			all += m.GetCounter().GetValue()
		}
		return all
	}
	sent, since := -1.0, time.Now()
	eventually(t, "a standby that sends nothing for 2.5s", second, func() bool {
		if now := requests(); now != sent {
			sent, since = now, time.Now()
		}
		return sent > 0 && time.Since(since) > 2500*time.Millisecond
	})
	if err := writer.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	killed := time.Now()
	eventually(t, "a standby that serves", second, func() bool { return second.ready() == http.StatusOK })
	took := time.Since(killed)
	t.Logf("the standby served %v after the kill", took.Round(time.Millisecond))
	if took < ttl || took > 2*ttl {
		t.Errorf("the standby served %v after the kill, want between one validity of %v and two", took, ttl)
	}
	writeThroughTheEtcdAPI(t, second)
}
