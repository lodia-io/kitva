package conformance

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
)

// TestMain points KUBECONFIG at a file that does not exist, so that a command not given the run's kubeconfig fails instead
// of reading the current context, and takes SIGPIPE, so that a write to a stdout whose reader has gone, as when tee dies,
// fails with EPIPE where it would kill the test before its cleanup.
func TestMain(m *testing.M) {
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE)
	if err := os.Setenv("KUBECONFIG", "/nonexistent"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	m.Run()
}

func TestAWriteToAStdoutWhoseReaderHasGoneFailsInsteadOfKillingTheTest(t *testing.T) {
	if result := os.Getenv("KITVA_CONFORMANCE_CHILD"); result != "" {
		_, err := os.Stdout.WriteString("a line\n")
		if err := os.WriteFile(result, []byte(fmt.Sprintf("EPIPE: %t\n", errors.Is(err, syscall.EPIPE))), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()
	defer writer.Close()
	result := filepath.Join(t.TempDir(), "result")
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAWriteToAStdoutWhoseReaderHasGoneFailsInsteadOfKillingTheTest$", "-test.count=1")
	child.Env = append(os.Environ(), "KITVA_CONFORMANCE_CHILD="+result)
	child.Stdout = writer
	if err := child.Run(); err != nil {
		t.Fatalf("the test did not survive a write to a stdout whose reader had gone: %v", err)
	}
	if got, want := read(t, result), "EPIPE: true\n"; got != want {
		t.Errorf("the write ended with %q, want %q", got, want)
	}
}
