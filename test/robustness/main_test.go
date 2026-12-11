package robustness

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
)

var built struct {
	once sync.Once
	dir  string
	path string
	err  error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if built.dir != "" {
		_ = os.RemoveAll(built.dir)
	}
	os.Exit(code)
}

func kitvaBinary(t *testing.T) string {
	if p := os.Getenv("KITVA_BINARY"); p != "" {
		return p
	}
	built.once.Do(func() {
		built.dir, built.err = os.MkdirTemp("", "krbin")
		if built.err != nil {
			return
		}
		built.path = filepath.Join(built.dir, "kitva")
		cmd := exec.CommandContext(context.Background(), "go", "build", "-o", built.path, "./cmd/kitva")
		cmd.Dir = filepath.Join("..", "..")
		if out, err := cmd.CombinedOutput(); err != nil {
			built.err = fmt.Errorf("go build ./cmd/kitva: %w\n%s", err, out)
			return
		}
		// the runs of this test binary that tests start take the binary from the environment instead of building it again
		built.err = os.Setenv("KITVA_BINARY", built.path)
	})
	if built.err != nil {
		t.Fatal(built.err)
	}
	return built.path
}
