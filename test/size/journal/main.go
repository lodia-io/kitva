//go:build size

// Command journal serves a journal in memory on the Unix socket it is given, until SIGTERM, beside Kitva in the test at
// size.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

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
	if len(os.Args) != 2 {
		return errors.New("usage: journal <socket>")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	l, err := (&net.ListenConfig{}).Listen(ctx, "unix", os.Args[1])
	if err != nil {
		return err
	}
	j := mem.New()
	return remote.Serve(ctx, l, "size", "v0", func() (journal.Journal, string) { return j, "size" })
}
