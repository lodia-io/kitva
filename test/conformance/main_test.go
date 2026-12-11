package conformance

import (
	"fmt"
	"os"
	"testing"
)

// TestMain points KUBECONFIG at a file that does not exist, so that a command not given the run's kubeconfig fails instead
// of reading the current context.
func TestMain(m *testing.M) {
	if err := os.Setenv("KUBECONFIG", "/nonexistent"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	m.Run()
}
