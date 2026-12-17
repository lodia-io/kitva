//go:build pod

// Command inside runs in the containers of the test in a pod: "journal <socket>" serves a journal in memory on a
// socket, and "kitva <binary> <args>..." runs Kitva in a container with a memory limit, starts it again a second after
// each end, as a kubelet does without its growing pause, and keeps the peak of what the container cannot reclaim. On
// SIGTERM both stop what they run, and "kitva" then prints how many times Kitva started, how many processes the kernel
// killed for memory, and that peak.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/remote"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	switch {
	case len(os.Args) == 3 && os.Args[1] == "journal":
		return serve(ctx, os.Args[2])
	case len(os.Args) > 2 && os.Args[1] == "kitva":
		return supervise(ctx, os.Args[2], os.Args[3:])
	}
	return errors.New("usage: inside journal <socket>, or inside kitva <binary> <args>")
}

func serve(ctx context.Context, socket string) error {
	l, err := (&net.ListenConfig{}).Listen(ctx, "unix", socket)
	if err != nil {
		return err
	}
	j := mem.New()
	return remote.Serve(ctx, l, "pod", "v0", func() (journal.Journal, string) { return j, "pod" })
}

func supervise(ctx context.Context, binary string, args []string) error {
	var peak atomic.Int64
	go func() {
		for ctx.Err() == nil {
			if n := unreclaimable(); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	starts := 0
	for ctx.Err() == nil {
		starts++
		began := time.Now()
		cmd := exec.CommandContext(ctx, binary, args...) //nolint:gosec // the binary and its arguments are this command's own
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
		err := cmd.Run()
		fmt.Printf("inside: start %d ended after %v: %v\n", starts, time.Since(began).Round(time.Millisecond), err)
		if ctx.Err() == nil {
			time.Sleep(time.Second)
		}
	}
	fmt.Printf("inside: starts %d oom_kill %d peak %d\n", starts, event("oom_kill"), peak.Load())
	return nil
}

// unreclaimable is what the container's memory holds that the kernel cannot give back without killing: anonymous
// memory, socket buffers and the kernel's own structures.
func unreclaimable() int64 {
	var n int64
	for _, field := range []string{"anon", "sock", "slab"} {
		n += read("/sys/fs/cgroup/memory.stat", field)
	}
	return n
}

func event(name string) int64 { return read("/sys/fs/cgroup/memory.events", name) }

func read(file, field string) int64 {
	f, err := os.Open(file)
	if err != nil {
		return -1
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		if name, value, ok := strings.Cut(s.Text(), " "); ok && name == field {
			n, _ := strconv.ParseInt(value, 10, 64)
			return n
		}
	}
	return 0
}
