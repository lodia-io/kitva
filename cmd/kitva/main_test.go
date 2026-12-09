package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"go.kitva.io/kitva/internal/journals"
	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/remote"
)

var quiet = slog.New(slog.DiscardHandler)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "kitva")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "j.sock")
}

func provide(t *testing.T, socket string, j journal.Journal) {
	t.Helper()
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- remote.Serve(ctx, l, "test", "v0", func() (journal.Journal, string) { return j, "store" })
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
}

type overwriting struct{ journal.Journal }

func (o overwriting) Create(ctx context.Context, key string, data []byte) (string, error) {
	if _, tag, err := o.Get(ctx, key); err == nil {
		return o.Replace(ctx, key, data, tag)
	}
	return o.Journal.Create(ctx, key, data)
}

type landsOnceLate struct {
	journal.Journal
	mu   sync.Mutex
	seen bool
	held []byte
}

func (l *landsOnceLate) Create(ctx context.Context, key string, data []byte) (string, error) {
	l.mu.Lock()
	hold := !l.seen && strings.HasSuffix(key, "/seen-through-the-other/k0")
	if hold {
		l.seen, l.held = true, data
	}
	l.mu.Unlock()
	if hold {
		return "", errors.New("the store answered 503")
	}
	return l.Journal.Create(ctx, key, data)
}

func (l *landsOnceLate) Delete(ctx context.Context, keys ...string) error {
	err := l.Journal.Delete(ctx, keys...)
	for _, k := range keys {
		if !strings.HasSuffix(k, "/seen-through-the-other/k0") {
			continue
		}
		l.mu.Lock()
		held := l.held
		l.held = nil
		l.mu.Unlock()
		if held != nil {
			_, _ = l.Journal.Create(context.Background(), k, held)
		}
	}
	return err
}

type running struct {
	cancel   context.CancelFunc
	finished chan struct{}
	err      error
	listen   string
	admin    string
}

func start(t *testing.T, args ...string) *running {
	t.Helper()
	return startLogging(t, quiet, args...)
}

func startLogging(t *testing.T, log *slog.Logger, args ...string) *running {
	t.Helper()
	r := &running{finished: make(chan struct{}), listen: freeAddr(t), admin: freeAddr(t)}
	var ctx context.Context
	ctx, r.cancel = context.WithCancel(context.Background())
	args = append([]string{"-listen", r.listen, "-admin", r.admin, "-lock-ttl", "600ms", "-lock-renew", "100ms"}, args...)
	go func() {
		r.err = run(ctx, log, args)
		close(r.finished)
	}()
	t.Cleanup(func() { _ = r.stop(t) })
	return r
}

func (r *running) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	return r.wait(t)
}

func (r *running) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-r.finished:
		return r.err
	case <-time.After(10 * time.Second):
		t.Fatal("run does not return")
		return nil
	}
}

func (r *running) ready() int {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+r.admin+"/readyz", nil)
	if err != nil {
		return 0
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func (r *running) body(path string) string {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+r.admin+path, nil)
	if err != nil {
		return ""
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return string(raw)
}

func (r *running) returned() (bool, error) {
	select {
	case <-r.finished:
		return true, r.err
	default:
		return false, nil
	}
}

func eventually(t *testing.T, what string, r *running, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if ok, err := r.returned(); ok {
			t.Fatalf("run returned %v while waiting for %s", err, what)
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func writeThroughTheEtcdAPI(t *testing.T, r *running) {
	t.Helper()
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{r.listen}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.Put(ctx, "/registry/k", "v"); err != nil {
		t.Fatalf("a put: %v", err)
	}
	got, err := c.Get(ctx, "/registry/k")
	if err != nil || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "v" {
		t.Fatalf("a get: %v %v", got, err)
	}
}

func TestRunWaitsUnreadyForAProviderStartedSecondAndThenServes(t *testing.T) {
	socket := socketPath(t)
	r := start(t, "-journal", "unix://"+socket+"?prefix=t/")
	eventually(t, "an unready /readyz", r, func() bool { return r.ready() == http.StatusServiceUnavailable })
	time.Sleep(300 * time.Millisecond)
	if got := r.ready(); got != http.StatusServiceUnavailable {
		t.Fatalf("/readyz answered %d with no provider on the socket", got)
	}
	if m := r.body("/metrics"); !strings.Contains(m, "kitva_writer 0\n") || !strings.Contains(m, `kitva_bucket_requests_total{op="get"} 0`) {
		t.Errorf("/metrics while the provider is missing:\n%s", m)
	}
	provide(t, socket, mem.New())
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
	if m := r.body("/metrics"); !strings.Contains(m, "kitva_writer 1\n") || strings.Contains(m, `kitva_bucket_requests_total{op="get"} 0`) {
		t.Errorf("/metrics once the provider serves:\n%s", m)
	}
	if err := r.stop(t); err != nil {
		t.Errorf("run: %v", err)
	}
}

func TestRunStoppedWhileItWaitsForItsJournalReturnsNil(t *testing.T) {
	r := start(t, "-journal", "unix://"+socketPath(t))
	eventually(t, "an unready /readyz", r, func() bool { return r.ready() == http.StatusServiceUnavailable })
	if err := r.stop(t); err != nil {
		t.Errorf("run, stopped while it waits for its journal: %v", err)
	}
}

func TestRunWaitsForADirectoryThatDoesNotExistYet(t *testing.T) {
	root := filepath.Join(t.TempDir(), "journal")
	r := start(t, "-journal", "file://"+root+"?prefix=t/")
	eventually(t, "an unready /readyz", r, func() bool { return r.ready() == http.StatusServiceUnavailable })
	time.Sleep(300 * time.Millisecond)
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
}

func TestRunReturnsWhenTheServerOnTheSocketDoesNotServeTheJournal(t *testing.T) {
	socket := socketPath(t)
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	go func() { _ = g.Serve(l) }()
	t.Cleanup(g.Stop)
	if err := start(t, "-journal", "unix://"+socket).wait(t); !errors.Is(err, remote.ErrUnimplemented) {
		t.Errorf("run: %v, want remote.ErrUnimplemented", err)
	}
}

func TestRunReturnsABrokenRuleOfAJournalBehindAProvider(t *testing.T) {
	socket := socketPath(t)
	provide(t, socket, overwriting{mem.New()})
	if err := start(t, "-journal", "unix://"+socket).wait(t); !errors.Is(err, ledger.ErrBrokenRule) {
		t.Errorf("run: %v, want ledger.ErrBrokenRule", err)
	}
}

func TestRunReturnsOnAPrefixWhoseRootIsNotARoot(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "t"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "t", "root"), []byte("not a root"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := start(t, "-journal", "file://"+root+"?prefix=t/").wait(t); !errors.Is(err, ledger.ErrRoot) {
		t.Errorf("run: %v, want ledger.ErrRoot", err)
	}
}

type logged struct {
	mu    sync.Mutex
	lines []string
}

func (l *logged) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, string(p))
	return len(p), nil
}

func (l *logged) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "")
}

func TestRunRefusesAURLItCannotParseBeforeServingAnything(t *testing.T) {
	for _, args := range [][]string{
		{"-journal", "s3://tenants/t1/"},
		{"-journal", "dynamodb://kitva"},
		{"-journal", "s3://tenants?prefix=t1"},
		{},
	} {
		held, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var lines logged
		r := &running{finished: make(chan struct{}), listen: freeAddr(t), admin: held.Addr().String()}
		var ctx context.Context
		ctx, r.cancel = context.WithCancel(context.Background())
		go func() {
			r.err = run(ctx, slog.New(slog.NewTextHandler(&lines, nil)), append([]string{"-listen", r.listen, "-admin", r.admin}, args...))
			close(r.finished)
		}()
		if err := r.wait(t); err == nil {
			t.Errorf("run %v answered nil", args)
		}
		time.Sleep(200 * time.Millisecond)
		if got := lines.text(); got != "" {
			t.Errorf("run %v tried to serve its admin address before it parsed the URL:\n%s", args, got)
		}
		r.cancel()
		held.Close()
	}
}

func TestRunWithMemoryServesAtOnceAndKeepsNoJournal(t *testing.T) {
	r := start(t, "-memory")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
}

func TestForkRefusesAJournalOtherThanTheSourcesAndNamesPass9(t *testing.T) {
	err := fork(t.Context(), quiet, []string{"-from", "s3://tenants?region=eu-north-1&prefix=t1/", "-to", "s3://other?region=eu-north-1&prefix=t2/"})
	if err == nil || !strings.Contains(err.Error(), "pass 9") {
		t.Fatalf("fork across journals: %v, want a refusal that names pass 9", err)
	}
	socket := socketPath(t)
	err = fork(t.Context(), quiet, []string{"-from", "unix://" + socket + "?prefix=t1/", "-to", "unix://" + socket + "?prefix=t2/"})
	if err == nil || strings.Contains(err.Error(), "pass 9") {
		t.Fatalf("fork of one journal: %v, want it past the refusal", err)
	}
}

func TestForkBranchesAPrefixOfADirectory(t *testing.T) {
	root := t.TempDir()
	r := start(t, "-journal", "file://"+root+"?prefix=t1/")
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	writeThroughTheEtcdAPI(t, r)
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if err := fork(t.Context(), quiet, []string{"-from", "file://" + root + "?prefix=t1/", "-to", "file://" + root + "?prefix=t2/"}); err != nil {
		t.Fatal(err)
	}
	u, err := journals.Parse("file://" + root)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := journals.Open(t.Context(), u)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	if _, _, err := opened.Get(t.Context(), "t2/root"); err != nil {
		t.Errorf("the branch has no root: %v", err)
	}
	if _, _, err := opened.Get(t.Context(), "t1/pins/t2"); err != nil {
		t.Errorf("the source has no pin for the branch: %v", err)
	}
	if err := fork(t.Context(), quiet, []string{"-from", "file://" + root + "?prefix=t1/", "-to", "file://" + root + "?prefix=t2/"}); err == nil {
		t.Error("a second fork into the same prefix answered nil")
	}
}

func TestJournalTestPassesOnADirectory(t *testing.T) {
	var out bytes.Buffer
	err := journalCommand(t.Context(), quiet, &out, []string{"test", "-journal", "file://" + t.TempDir() + "?prefix=ci/"})
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "ok    outcomes\n") || strings.Contains(out.String(), "FAIL") {
		t.Errorf("output:\n%s", out.String())
	}
}

func TestJournalTestPassesOnTwoProvidersOfOneStore(t *testing.T) {
	store := mem.New()
	a, b := socketPath(t), socketPath(t)
	provide(t, a, store)
	provide(t, b, store)
	var out bytes.Buffer
	err := journalCommand(t.Context(), quiet, &out, []string{"test", "-journal", "unix://" + a + "?prefix=ci/", "-journal", "unix://" + b + "?prefix=ci/"})
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	for _, socket := range []string{a, b} {
		if !strings.Contains(out.String(), "ok    another-store on "+socket+"\n") {
			t.Errorf("no check of the store's identity on %s:\n%s", socket, out.String())
		}
	}
}

func TestJournalTestReportsWhatAProviderThatBreaksARuleFails(t *testing.T) {
	socket := socketPath(t)
	provide(t, socket, overwriting{mem.New()})
	var out bytes.Buffer
	err := journalCommand(t.Context(), quiet, &out, []string{"test", "-journal", "unix://" + socket})
	if err == nil {
		t.Fatalf("journal test answered nil\n%s", out.String())
	}
	if !strings.Contains(out.String(), "FAIL  create-race\n      rules 9 and 12: ") {
		t.Errorf("the second create that is accepted is not reported:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "ok    another-store on "+socket+"\n") {
		t.Errorf("the check of the store's identity is not reported:\n%s", out.String())
	}
}

func TestJournalTestReportsWhatATryRunAgainFound(t *testing.T) {
	socket := socketPath(t)
	provide(t, socket, &landsOnceLate{Journal: mem.New()})
	var out bytes.Buffer
	if err := journalCommand(t.Context(), quiet, &out, []string{"test", "-journal", "unix://" + socket}); err != nil {
		t.Fatalf("journal test: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "ok    seen-through-the-other\n      try 1: rule 9: a get of seen-through-the-other/k0 finds ") {
		t.Errorf("what the first try of seen-through-the-other found is not reported:\n%s", out.String())
	}
}

func TestJournalTestRefusesWhatItCannotRun(t *testing.T) {
	dir := t.TempDir()
	for _, c := range []struct {
		args []string
		why  string
	}{
		{nil, "usage"},
		{[]string{"run"}, "usage"},
		{[]string{"test"}, "once or twice"},
		{[]string{"test", "-journal", "mem://"}, "mem:// is refused"},
		{[]string{"test", "-journal", "file://" + dir, "-journal", "mem://"}, "mem:// is refused"},
		{[]string{"test", "-journal", "file://" + dir + "?prefix=a/", "-journal", "file://" + dir + "?prefix=b/"}, "needs one"},
		{[]string{"test", "-journal", "file://" + dir, "-journal", "file://" + dir, "-journal", "file://" + dir}, "once or twice"},
		{[]string{"test", "-journal", "s3://tenants/t1/"}, "a path"},
	} {
		var out bytes.Buffer
		err := journalCommand(t.Context(), quiet, &out, c.args)
		if err == nil || !strings.Contains(err.Error(), c.why) {
			t.Errorf("journal %v: %v, want a refusal for %q\n%s", c.args, err, c.why, out.String())
		}
	}
}

type counting struct {
	journal.Journal
	calls atomic.Int64
}

func (c *counting) Create(ctx context.Context, key string, data []byte) (string, error) {
	c.calls.Add(1)
	return c.Journal.Create(ctx, key, data)
}

func TestJournalTestGivesEachOfTwoURLsItsOwnClient(t *testing.T) {
	store := mem.New()
	a, b := &counting{Journal: store}, &counting{Journal: store}
	first, second := socketPath(t), socketPath(t)
	provide(t, first, a)
	provide(t, second, b)
	var out bytes.Buffer
	args := []string{"test", "-journal", "unix://" + first, "-journal", "unix://" + second}
	if err := journalCommand(t.Context(), quiet, &out, args); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if a.calls.Load() < 100 || b.calls.Load() < 100 {
		t.Errorf("the kit sent %d creates through the first provider and %d through the second", a.calls.Load(), b.calls.Load())
	}
}

type recorder struct {
	slog.Handler
	pauses *[]time.Duration
}

func (recorder) Enabled(context.Context, slog.Level) bool { return true }

func (r recorder) Handle(_ context.Context, rec slog.Record) error {
	rec.Attrs(func(a slog.Attr) bool {
		if a.Key == "again after" {
			*r.pauses = append(*r.pauses, a.Value.Duration())
		}
		return true
	})
	return nil
}

func TestAgainPausesFromAHundredMillisecondsDoublingToTwoSecondsAndLogsEachTry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var pauses []time.Duration
		log := slog.New(recorder{Handler: slog.DiscardHandler, pauses: &pauses})
		tries := 0
		err := again(t.Context(), log, 8, func() error {
			tries++
			return errors.New("not known")
		})
		if err == nil || tries != 8 {
			t.Fatalf("again: %v after %d tries, want an error after 8", err, tries)
		}
		want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond, 2 * time.Second, 2 * time.Second}
		if !slices.Equal(pauses, want) {
			t.Errorf("pauses %v, want %v", pauses, want)
		}
	})
}

func TestAgainWithNoLimitGoesOnUntilItSucceedsOrIsCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tries := 0
		if err := again(t.Context(), quiet, 0, func() error {
			if tries++; tries < 50 {
				return errors.New("not known")
			}
			return nil
		}); err != nil || tries != 50 {
			t.Fatalf("again: %v after %d tries", err, tries)
		}
		ctx, cancel := context.WithCancel(t.Context())
		tries = 0
		err := again(ctx, quiet, 0, func() error {
			if tries++; tries == 5 {
				cancel()
			}
			return errors.New("not known")
		})
		if err == nil || tries != 5 {
			t.Fatalf("again: %v after %d tries, want an error at the cancellation", err, tries)
		}
	})
}

func TestAgainStopsAtOnceOnAnErrorNoWaitMends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, permanent := range []error{ledger.ErrBrokenRule, ledger.ErrRoot, remote.ErrUnimplemented, remote.ErrNoStore} {
			tries := 0
			err := again(t.Context(), quiet, 5, func() error {
				tries++
				return fmt.Errorf("probe: %w", permanent)
			})
			if !errors.Is(err, permanent) || tries != 1 {
				t.Errorf("%v: again answered %v after %d tries", permanent, err, tries)
			}
		}
	})
}

func TestForkAndJournalTestOpenTheJournalThreeTimesAtMost(t *testing.T) {
	socket := socketPath(t)
	var lines logged
	log := slog.New(slog.NewTextHandler(&lines, nil))
	if err := fork(t.Context(), log, []string{"-from", "unix://" + socket + "?prefix=a/", "-to", "unix://" + socket + "?prefix=b/"}); err == nil {
		t.Fatal("fork of a journal nobody serves answered nil")
	}
	if got := strings.Count(lines.text(), "the journal is not ready"); got != 2 {
		t.Errorf("fork logged %d failed tries before it gave up, want 2:\n%s", got, lines.text())
	}
	var testLines logged
	var out bytes.Buffer
	if err := journalCommand(t.Context(), slog.New(slog.NewTextHandler(&testLines, nil)), &out, []string{"test", "-journal", "unix://" + socket}); err == nil {
		t.Fatal("journal test of a journal nobody serves answered nil")
	}
	if got := strings.Count(testLines.text(), "the journal is not ready"); got != 2 {
		t.Errorf("journal test logged %d failed tries before it gave up, want 2:\n%s", got, testLines.text())
	}
}
