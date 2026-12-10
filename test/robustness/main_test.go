package robustness

import (
	"context"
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
			built.err = &buildError{err: err, out: out}
		}
	})
	if built.err != nil {
		t.Fatal(built.err)
	}
	return built.path
}

type buildError struct {
	err error
	out []byte
}

func (e *buildError) Error() string {
	return "go build ./cmd/kitva: " + e.err.Error() + "\n" + string(e.out)
}
