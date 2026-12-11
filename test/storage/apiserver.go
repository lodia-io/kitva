package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"golang.org/x/mod/modfile"
)

// command is a tool run in dir, with a kubeconfig that does not exist so that nothing it starts reaches the current kube context.
func command(ctx context.Context, dir, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "KUBECONFIG=/nonexistent")
	return cmd
}

func output(cmd *exec.Cmd) ([]byte, error) {
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%s: %w\n%s", cmd, err, stderr.Bytes())
	}
	return out, nil
}

func Go(ctx context.Context, dir string, args ...string) error {
	_, err := output(command(ctx, dir, "go", args...))
	return err
}

func Version(goMod string) (string, error) {
	data, err := os.ReadFile(goMod)
	if err != nil {
		return "", err
	}
	f, err := modfile.Parse(goMod, data, nil)
	if err != nil {
		return "", err
	}
	for _, r := range f.Require {
		if r.Mod.Path == Module {
			return r.Mod.Version, nil
		}
	}
	return "", fmt.Errorf("%s requires no %s", goMod, Module)
}

func Copy(ctx context.Context, moduleDir, version, dst string) error {
	out, err := output(command(ctx, moduleDir, "go", "mod", "download", "-json", Module+"@"+version))
	if err != nil {
		return err
	}
	var downloaded struct{ Dir, Error string }
	if err := json.Unmarshal(out, &downloaded); err != nil {
		return err
	}
	if downloaded.Dir == "" {
		return fmt.Errorf("go mod download left no directory for %s@%s: %s", Module, version, downloaded.Error)
	}
	if err := os.RemoveAll(dst); err != nil {
		return err
	}
	return os.CopyFS(dst, os.DirFS(downloaded.Dir))
}

func SHA256(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func CheckPin(path, pinned string) error {
	sum, err := SHA256(path)
	if err != nil {
		return err
	}
	if sum != pinned {
		return fmt.Errorf("upstream's test_server.go changed: sha256 %s, pinned %s; port the change to testserver/test_server.go, then pin the hash", sum, pinned)
	}
	return nil
}

func Prepare(ctx context.Context, moduleDir, dst, pinned string) error {
	version, err := Version(filepath.Join(moduleDir, "go.mod"))
	if err != nil {
		return err
	}
	if err := Copy(ctx, moduleDir, version, dst); err != nil {
		return err
	}
	swapped := filepath.Join(dst, SwappedFile)
	if err := CheckPin(swapped, pinned); err != nil {
		return err
	}
	ours, err := os.ReadFile(filepath.Join(moduleDir, "testserver", "test_server.go"))
	if err != nil {
		return err
	}
	return os.WriteFile(swapped, ours, 0o600)
}
