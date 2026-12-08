package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journaltest"
	"go.kitva.io/kitva/journal/remote"
)

func build(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "journal-sqlite")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

func socketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "jsq")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func provide(t *testing.T, bin, file, socket string) {
	t.Helper()
	stderr, err := os.Create(filepath.Join(t.TempDir(), "stderr"))
	if err != nil {
		t.Fatal(err)
	}
	defer stderr.Close()
	cmd := exec.CommandContext(t.Context(), bin, "-file", file, "-socket", socket)
	cmd.Stderr = stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	logged := func() string {
		out, _ := os.ReadFile(stderr.Name())
		return string(out)
	}
	t.Cleanup(func() {
		if err := <-exited; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("the provider on %s: %v\n%s", socket, err, logged())
		}
	})
	for deadline := time.Now().Add(30 * time.Second); ; {
		if _, err := os.Stat(socket); err == nil {
			return
		}
		select {
		case err := <-exited:
			exited <- err
			t.Fatalf("the provider on %s exited at its start: %v\n%s", socket, err, logged())
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("the provider on %s does not listen after 30 s\n%s", socket, logged())
		}
	}
}

func dial(t *testing.T, socket string) *remote.Client {
	t.Helper()
	c, err := remote.Dial(t.Context(), socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestTheKitOverTheSocketsOfTwoProcessesOnOneFile(t *testing.T) {
	bin, dir := build(t), socketDir(t)
	file := filepath.Join(t.TempDir(), "journal.db")
	sockets := []string{filepath.Join(dir, "a.sock"), filepath.Join(dir, "b.sock")}
	for _, s := range sockets {
		provide(t, bin, file, s)
	}
	if a, b := dial(t, sockets[0]).Provider(), dial(t, sockets[1]).Provider(); a.Store != b.Store || a.Name != "journal-sqlite" {
		t.Fatalf("the two providers on one file answer %+v and %+v", a, b)
	}

	opened := 0
	journaltest.Run(t, func() journal.Journal {
		opened++
		return dial(t, sockets[opened%2])
	})
	for _, s := range sockets {
		if r := remote.Test(t.Context(), s, ""); len(r.Failed) > 0 {
			t.Errorf("%s on %s: %q", r.Name, s, r.Failed)
		}
	}
}
