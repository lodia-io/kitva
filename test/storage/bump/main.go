// Command bump moves the module to a version of k8s.io/apiserver and prints the hash of upstream's test_server.go and the number of tests each package lists,
// where they differ from the pins in pins.go; it does not look at the skips.
//
//	go run ./bump <version>
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"

	"go.kitva.io/kitva/test/storage"
)

func main() {
	os.Exit(run())
}

func run() int {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run ./bump <version>")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := bump(ctx, os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "bump:", err)
		return 1
	}
	return 0
}

func bump(ctx context.Context, version string) error {
	moduleDir, err := os.Getwd()
	if err != nil {
		return err
	}
	if err := get(ctx, moduleDir, version); err != nil {
		return err
	}
	dst := filepath.Join(moduleDir, "apiserver")
	if err := storage.Copy(ctx, moduleDir, version, dst); err != nil {
		return err
	}

	prefix := storage.Module + " " + version + ": "
	sum, err := storage.SHA256(filepath.Join(dst, storage.SwappedFile))
	if err != nil {
		return err
	}
	if sum == storage.UpstreamSHA256 {
		fmt.Println(prefix + "upstream's test_server.go is unchanged, so the pin holds")
	} else {
		fmt.Println(prefix + "upstream's test_server.go changed; port the change to testserver/test_server.go, then pin in pins.go:")
		fmt.Printf("\tUpstreamSHA256 = %q\n", sum)
	}

	work, err := os.MkdirTemp("", "storage-bump")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	var packages []string
	for _, p := range storage.Packages {
		packages = append(packages, p.Package)
	}
	binaries, err := storage.BuildTests(ctx, moduleDir, work, packages)
	if err != nil {
		return err
	}
	var changed []string
	for _, p := range storage.Packages {
		dir := filepath.Join(dst, strings.TrimPrefix(p.Package, storage.Module+"/"))
		tests, err := storage.List(ctx, binaries[p.Package], dir)
		if err != nil {
			return err
		}
		if len(tests) != p.Tests {
			changed = append(changed, fmt.Sprintf("\t{%q, %d},", p.Package, len(tests)))
		}
	}
	if len(changed) == 0 {
		fmt.Println(prefix + "the packages list the tests pinned in pins.go")
	} else {
		fmt.Println(prefix + "the packages list other tests than pins.go pins; pin them:")
		fmt.Println(strings.Join(changed, "\n"))
	}
	return nil
}

// get drops the replace of the module while go get moves go.mod and go.sum, so that go get reads the version asked for and not ./apiserver.
func get(ctx context.Context, moduleDir, version string) error {
	replace := storage.Module + "=./apiserver"
	if err := storage.Go(ctx, moduleDir, "mod", "edit", "-dropreplace", storage.Module); err != nil {
		return err
	}
	args := []string{"get", "-t", "./..."}
	for _, p := range storage.Packages {
		args = append(args, p.Package+"@"+version)
	}
	getErr := storage.Go(ctx, moduleDir, args...)
	restoreErr := storage.Go(context.WithoutCancel(ctx), moduleDir, "mod", "edit", "-replace", replace)
	return errors.Join(getErr, restoreErr)
}
