package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
)

const testTimeout = "20m"

func BuildKitva(ctx context.Context, root, out string) error {
	return Go(ctx, root, "build", "-race", "-o", out, "./cmd/kitva")
}

func BuildTests(ctx context.Context, moduleDir, dir string, packages []string) (map[string]string, error) {
	args := append([]string{"test", "-c", "-o", dir + string(filepath.Separator)}, packages...)
	if err := Go(ctx, moduleDir, args...); err != nil {
		return nil, err
	}
	binaries := map[string]string{}
	for _, p := range packages {
		binaries[p] = filepath.Join(dir, path.Base(p)+".test")
	}
	return binaries, nil
}

// CheckNoServer refuses a test binary that holds etcd's server constructors, since a test may start an etcd that the swap does not reach,
// and one in which nm finds no symbol, which shows nothing of what the binary holds.
func CheckNoServer(ctx context.Context, binary, symbol string) error {
	out, err := output(command(ctx, "", "go", "tool", "nm", binary))
	if err != nil {
		return fmt.Errorf("go tool nm failed on %s: %w", binary, err)
	}
	var found bool
	var holds []string
	for line := range strings.Lines(string(out)) {
		if fields := strings.Fields(line); len(fields) >= 3 && fields[2] == symbol {
			found = true
		}
		if strings.Contains(line, "embed.StartEtcd") || strings.Contains(line, "etcdserver.NewServer") {
			holds = append(holds, strings.TrimSpace(line))
		}
	}
	if !found {
		return fmt.Errorf("go tool nm lists no %s in %s, so it shows nothing of what the binary holds", symbol, binary)
	}
	if len(holds) > 0 {
		return fmt.Errorf("%s holds etcd's server constructor, so a test may start an etcd that the swap does not reach:\n%s", binary, strings.Join(holds, "\n"))
	}
	return nil
}

func List(ctx context.Context, binary, dir string) ([]string, error) {
	out, err := output(command(ctx, dir, binary, "-test.list", ".*"))
	if err != nil {
		return nil, err
	}
	var tests []string
	for line := range strings.Lines(string(out)) {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "Benchmark") {
			tests = append(tests, line)
		}
	}
	return tests, nil
}

// RunPackage's error is for what keeps the binary from running: a binary that exits other than 0 is a result, in Status.
func RunPackage(ctx context.Context, binary, dir, pkg string, env ...string) (Run, error) {
	listed, err := List(ctx, binary, dir)
	if err != nil {
		return Run{}, err
	}
	r := Run{Package: pkg, Listed: listed}

	test2json := command(ctx, "", "go", "tool", "test2json", "-p", pkg)
	events, err := test2json.StdoutPipe()
	if err != nil {
		return r, err
	}
	in, err := test2json.StdinPipe()
	if err != nil {
		return r, err
	}
	test2json.Stderr = os.Stderr
	if err := test2json.Start(); err != nil {
		return r, err
	}
	decoded := make(chan error, 1)
	go func() {
		defer func() { _, _ = io.Copy(io.Discard, events) }()
		decoded <- decode(events, &r.Events)
	}()

	test := command(ctx, dir, binary, "-test.v=test2json", "-test.timeout="+testTimeout)
	test.Env = append(test.Env, env...)
	test.Stdout, test.Stderr = in, in
	runErr := test.Run()
	in.Close()
	if err := <-decoded; err != nil {
		return r, err
	}
	if err := test2json.Wait(); err != nil {
		return r, fmt.Errorf("go tool test2json failed on %s: %w", pkg, err)
	}
	var exit *exec.ExitError
	switch {
	case errors.As(runErr, &exit):
		r.Status = exit.ExitCode()
	case runErr != nil:
		return r, runErr
	}
	return r, nil
}

func decode(r io.Reader, events *[]Event) error {
	d := json.NewDecoder(r)
	for {
		var e Event
		if err := d.Decode(&e); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		*events = append(*events, e)
	}
}
