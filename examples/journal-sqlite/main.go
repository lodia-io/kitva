// Command journal-sqlite is an example provider of Kitva's journal: it keeps the journal in one SQLite file and
// serves it as kitva.journal.v1 on a Unix socket, which Kitva dials as -journal unix://<socket>?prefix=<prefix>.
//
//	journal-sqlite -file /var/lib/kitva/journal.db -socket /run/kitva/journal.sock
//
// Objects are rows of the table objects: Create is an insert that changes nothing when a row has the key, Replace an
// update of the row that has the key and the tag, and List a range of keys. Entries are rows of the table entries,
// keyed by the log and the index: Append is an insert that changes nothing when the index has an entry. A tag is a
// random value written with each create and replace.
//
// Rule 2: a write is refused only when its statement ran and changed no row, and a read is not found only when its
// query ran and returned none. Every error, SQLITE_BUSY and SQLITE_LOCKED in every form and a cancelled context
// among them, is an answer not known.
//
// Rule 10: the file is in WAL mode with synchronous FULL, so a commit is synced to the WAL before it is answered
// and before any other connection can read it; fullfsync makes that sync an F_FULLFSYNC on macOS, which other
// systems ignore. The failure domain is one machine: a write that was answered or read survives a crash of the
// process and of the machine, as far as the filesystem keeps what it synced. The file must be on a local
// filesystem, as SQLite's locks across processes need; several processes may serve one file.
//
// The writes of one process enter the database one at a time, in the order they came, since SQLite's one write lock
// has no queue and a renewal of Kitva's lock, a write with a deadline, could wait past it behind other writes.
//
// The store's identity is a random value kept in the file joined with the file's absolute path: the same across
// restarts on the same file, another for another file, and another for a copy of the file at another path.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/remote"
)

func main() {
	file := flag.String("file", "", "the SQLite file that holds the journal, created if absent")
	socket := flag.String("socket", "", "the Unix socket to serve kitva.journal.v1 on")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	err := serve(ctx, log, *file, *socket)
	stop()
	if err != nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func serve(ctx context.Context, log *slog.Logger, file, socket string) error {
	if file == "" || socket == "" {
		return errors.New("usage: journal-sqlite -file <path> -socket <path>")
	}
	j, err := Open(ctx, file)
	if err != nil {
		return err
	}
	defer j.Close()
	if err := removeStale(ctx, socket); err != nil {
		return err
	}
	l, err := (&net.ListenConfig{}).Listen(ctx, "unix", socket)
	if err != nil {
		return err
	}
	version := "unknown"
	if info, ok := debug.ReadBuildInfo(); ok {
		version = info.Main.Version
	}
	store := j.Store()
	log.InfoContext(ctx, "serving", "socket", socket, "store", store, "version", version)
	return remote.Serve(ctx, l, "journal-sqlite", version, func() (journal.Journal, string) { return j, store })
}

// removeStale removes a socket at the path that no process serves, which a provider that was killed leaves.
func removeStale(ctx context.Context, socket string) error {
	info, err := os.Lstat(socket)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode().Type() != fs.ModeSocket {
		return fmt.Errorf("%s is not a socket", socket)
	}
	if c, err := (&net.Dialer{}).DialContext(ctx, "unix", socket); err == nil {
		c.Close()
		return fmt.Errorf("another process serves %s", socket)
	}
	return os.Remove(socket)
}
