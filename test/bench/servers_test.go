package bench

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func helper(t *testing.T, mode string) *server {
	t.Helper()
	t.Setenv(helperMode, mode)
	dir := t.TempDir()
	s := &server{key: "helper", endpoint: "127.0.0.1:1", dir: dir, log: filepath.Join(dir, "log"), done: make(chan struct{})}
	if err := s.launch(os.Args[0], nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = s.cmd.Process.Kill()
		<-s.done
	})
	return s
}

func ready(t *testing.T, s *server) {
	t.Helper()
	for range 500 {
		if text, _ := os.ReadFile(s.log); strings.Contains(string(text), "ready") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the helper is not ready after 5 s")
}

func TestAServerThatEndsInOrderAfterSigtermStopsWithoutError(t *testing.T) {
	s := helper(t, "ends")
	ready(t, s)
	if err := s.stop(); err != nil {
		t.Error(err)
	}
}

func TestAServerThatEndsBySigtermItselfIsStoppedInOrderOnlyIfItIsEtcd(t *testing.T) {
	s := helper(t, "reraises")
	ready(t, s)
	s.reraises = true
	if err := s.stop(); err != nil {
		t.Errorf("etcd's end by its own signal: %v", err)
	}

	k := helper(t, "reraises")
	ready(t, k)
	if err := k.stop(); err == nil || !strings.Contains(err.Error(), "terminated") {
		t.Errorf("Kitva's end by a signal is not an end in order: %v", err)
	}
}

func TestAServerThatDoesNotEndAfterSigtermIsKilledAndIsAnError(t *testing.T) {
	old := stopWithin
	stopWithin = 300 * time.Millisecond
	t.Cleanup(func() { stopWithin = old })
	s := helper(t, "ignores")
	ready(t, s)
	err := s.stop()
	if err == nil || !strings.Contains(err.Error(), "did not end 300ms after SIGTERM") {
		t.Errorf("got %v", err)
	}
}

func TestAServerThatDiedFailsTheRunWithItsLog(t *testing.T) {
	s := helper(t, "dies")
	<-s.done
	if err := s.alive(); err == nil || !strings.Contains(err.Error(), "helper: ended: exit status 3") || !strings.Contains(err.Error(), "the helper's last words") {
		t.Errorf("alive: got %v", err)
	}
	if err := s.stop(); err == nil || !strings.Contains(err.Error(), "the helper's last words") {
		t.Errorf("stop: got %v", err)
	}
}

func TestAServerThatDiesBeforeItServesFailsTheStartWithItsLog(t *testing.T) {
	s := helper(t, "dies")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err := s.waitReady(ctx)
	if err == nil || !strings.Contains(err.Error(), "exited before it served") || !strings.Contains(err.Error(), "the helper's last words") {
		t.Errorf("got %v", err)
	}
}

func TestAServerThatLivesHasNoFailure(t *testing.T) {
	s := helper(t, "ends")
	ready(t, s)
	if err := s.alive(); err != nil {
		t.Error(err)
	}
}
