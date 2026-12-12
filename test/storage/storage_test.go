//go:build storage

package storage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStorage(t *testing.T) {
	ctx := t.Context()
	moduleDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	apiserver := filepath.Join(moduleDir, "apiserver")

	began := time.Now()
	if err := Prepare(ctx, moduleDir, apiserver, UpstreamSHA256); err != nil {
		t.Fatal(err)
	}
	kitva := filepath.Join(work, "kitva")
	if err := BuildKitva(ctx, filepath.Join(moduleDir, "..", ".."), kitva); err != nil {
		t.Fatal(err)
	}
	var packages []string
	for _, p := range Packages {
		packages = append(packages, p.Package)
	}
	binaries, err := BuildTests(ctx, moduleDir, work, packages)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range packages {
		if err := CheckNoServer(ctx, binaries[p], SwappedSymbol); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("built in %s", time.Since(began).Round(time.Second))

	// The race detector's exit waits a second by default, once for every server a test starts.
	env := []string{"KITVA_BINARY=" + kitva, "GORACE=atexit_sleep_ms=0", "KUBE_PANIC_WATCH_DECODE_ERROR=true"}
	if shm, err := os.Stat("/dev/shm"); err == nil && shm.IsDir() {
		env = append(env, "TMPDIR=/dev/shm")
	}
	var runs []Run
	for _, p := range packages {
		began := time.Now()
		dir := filepath.Join(apiserver, strings.TrimPrefix(p, Module+"/"))
		r, err := RunPackage(ctx, binaries[p], dir, p, env...)
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, r)
		t.Logf("%s: %d tests, %s", filepath.Base(p), len(r.Listed), time.Since(began).Round(time.Second))
	}

	problems := Check(runs)
	for _, problem := range problems {
		t.Error(problem)
	}
	for _, r := range runs {
		for _, e := range r.Events {
			if e.Action == "fail" && e.Test != "" {
				t.Logf("--- %s %s\n%s", r.Package, e.Test, firstLines(r, e.Test, 60))
			}
		}
	}
	if len(problems) == 0 {
		var listed int
		for _, r := range runs {
			listed += len(r.Listed)
		}
		t.Logf("%d tests with results, %d skipped, 0 failed, all as expected", listed, len(Skips))
	}
}

func firstLines(r Run, test string, n int) string {
	var out strings.Builder
	for _, e := range r.Events {
		if e.Action == "output" && e.Test == test {
			out.WriteString(e.Output)
		}
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	return strings.Join(lines[:min(len(lines), n)], "\n")
}
