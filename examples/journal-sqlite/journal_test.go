package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journaltest"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

func openTest(t *testing.T, path, journalMode string, busy time.Duration) *Journal {
	t.Helper()
	j, err := open(t.Context(), path, journalMode, busy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	return j
}

func TestTheKitOnTwoHandlesOfOneFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	journaltest.Run(t, func() journal.Journal { return openTest(t, path, "WAL", 10*time.Second) })
}

func hold(t *testing.T, path, begin string) (release func()) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(t.Context(), begin); err != nil {
		t.Fatal(err)
	}
	return func() {
		if _, err := conn.ExecContext(context.WithoutCancel(t.Context()), "ROLLBACK"); err != nil {
			t.Error(err)
		}
		conn.Close()
		db.Close()
	}
}

func busy(t *testing.T, call string, err error) {
	t.Helper()
	var e *sqlite.Error
	switch {
	case err == nil:
		t.Errorf("%s answered nil while the database was locked", call)
	case errors.Is(err, journal.ErrRefused), errors.Is(err, journal.ErrNotFound):
		t.Errorf("%s answered %v while the database was locked, want an answer not known", call, err)
	case !errors.As(err, &e) || e.Code()&0xff != sqlite3.SQLITE_BUSY:
		t.Errorf("%s answered %v, want SQLITE_BUSY", call, err)
	}
}

func TestWritesBesideAHeldWriteLockAreNotKnownAndChangeNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	j := openTest(t, path, "WAL", 50*time.Millisecond)
	ctx := t.Context()
	tag, err := j.Create(ctx, "k", []byte("kept"))
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Append(ctx, "l/", 1, []byte("entry")); err != nil {
		t.Fatal(err)
	}

	release := hold(t, path, "BEGIN IMMEDIATE")
	for call, err := range map[string]error{
		"a create of an absent key":      func() error { _, err := j.Create(ctx, "new", []byte("new")); return err }(),
		"a create of an existing key":    func() error { _, err := j.Create(ctx, "k", []byte("new")); return err }(),
		"a replace under the tag":        func() error { _, err := j.Replace(ctx, "k", []byte("new"), tag); return err }(),
		"a replace under another tag":    func() error { _, err := j.Replace(ctx, "k", []byte("new"), "other"); return err }(),
		"a replace of a missing key":     func() error { _, err := j.Replace(ctx, "missing", []byte("new"), tag); return err }(),
		"an append at an absent index":   j.Append(ctx, "l/", 2, []byte("new")),
		"an append at an existing index": j.Append(ctx, "l/", 1, []byte("new")),
		"a delete":                       j.Delete(ctx, "k"),
		"a trim":                         j.Trim(ctx, "l/", 1),
	} {
		busy(t, call, err)
	}
	release()

	if data, got, err := j.Get(ctx, "k"); err != nil || !bytes.Equal(data, []byte("kept")) || got != tag {
		t.Errorf("k holds %q under %q (%v), want %q under %q", data, got, err, "kept", tag)
	}
	if _, _, err := j.Get(ctx, "new"); !errors.Is(err, journal.ErrNotFound) {
		t.Errorf("a get of new answered %v, want not found", err)
	}
	if _, _, err := j.Get(ctx, "missing"); !errors.Is(err, journal.ErrNotFound) {
		t.Errorf("a get of missing answered %v, want not found", err)
	}
	if data, err := j.Read(ctx, "l/", 1); err != nil || !bytes.Equal(data, []byte("entry")) {
		t.Errorf("entry 1 holds %q (%v), want %q", data, err, "entry")
	}
	if _, err := j.Read(ctx, "l/", 2); !errors.Is(err, journal.ErrNotFound) {
		t.Errorf("a read of entry 2 answered %v, want not found", err)
	}
}

func TestTheWritesOfOneHandleEnterTheDatabaseOneAtATime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	j := openTest(t, path, "WAL", 10*time.Second)
	ctx := t.Context()
	tag, err := j.Create(ctx, "k", []byte("1"))
	if err != nil {
		t.Fatal(err)
	}
	release := hold(t, path, "BEGIN IMMEDIATE")
	writes := []func() error{
		func() error { _, err := j.Create(ctx, "new", []byte("2")); return err },
		func() error { _, err := j.Replace(ctx, "k", []byte("3"), tag); return err },
		func() error { return j.Delete(ctx, "gone") },
		func() error { return j.Append(ctx, "l/", 1, []byte("entry")) },
		func() error { return j.Trim(ctx, "l/", 2) },
	}
	errs := make(chan error, len(writes))
	for _, write := range writes {
		go func() { errs <- write() }()
	}
	for range 20 {
		time.Sleep(10 * time.Millisecond)
		if n := j.db.Stats().InUse; n > 1 {
			t.Errorf("%d writes of one handle wait in the database at once", n)
			break
		}
	}
	release()
	for range writes {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
}

func TestAWriteWaitingForItsTurnReturnsWhenItsContextEnds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	j := openTest(t, path, "WAL", 10*time.Second)
	release := hold(t, path, "BEGIN IMMEDIATE")
	first := make(chan error, 1)
	go func() { first <- j.Append(t.Context(), "l/", 1, []byte("entry")) }()
	for j.db.Stats().InUse == 0 {
		time.Sleep(time.Millisecond)
	}
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	second := make(chan error, 1)
	go func() { second <- j.Append(ended, "l/", 2, []byte("entry")) }()
	select {
	case err := <-second:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("a write whose context ended while another held the turn answered %v, want the context's error", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("a write whose context ended still waits for its turn after 5 s")
	}
	release()
	if err := <-first; err != nil {
		t.Error(err)
	}
}

func TestReadsBesideAnExclusiveLockUnderARollbackJournalAreNotKnown(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	j := openTest(t, path, "DELETE", 50*time.Millisecond)
	ctx := t.Context()
	if _, err := j.Create(ctx, "d/k", []byte("kept")); err != nil {
		t.Fatal(err)
	}
	if err := j.Append(ctx, "l/", 1, []byte("entry")); err != nil {
		t.Fatal(err)
	}

	release := hold(t, path, "BEGIN EXCLUSIVE")
	defer release()
	for call, err := range map[string]error{
		"a get of an existing key":    func() error { _, _, err := j.Get(ctx, "d/k"); return err }(),
		"a get of a missing key":      func() error { _, _, err := j.Get(ctx, "missing"); return err }(),
		"a read of an existing entry": func() error { _, err := j.Read(ctx, "l/", 1); return err }(),
		"a read of a missing entry":   func() error { _, err := j.Read(ctx, "l/", 2); return err }(),
	} {
		busy(t, call, err)
	}
	for _, dir := range []string{"d/", "empty/"} {
		keys, err := j.List(ctx, dir)
		busy(t, "a list of "+dir, err)
		if keys != nil {
			t.Errorf("a list of %s while the database was locked returned %q", dir, keys)
		}
	}
}

func TestTheStore(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")
	j, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	store := j.Store()
	var kept string
	if err := j.db.QueryRowContext(t.Context(), `SELECT id FROM store`).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	storeOf := func(t *testing.T, path string) (store, kept string) {
		j := openTest(t, path, "WAL", 10*time.Second)
		if err := j.db.QueryRowContext(t.Context(), `SELECT id FROM store`).Scan(&kept); err != nil {
			t.Fatal(err)
		}
		return j.Store(), kept
	}

	t.Run("is-the-same-across-a-restart-on-the-same-file", func(t *testing.T) {
		if got, _ := storeOf(t, path); got != store {
			t.Errorf("the store is %q after a restart, want %q", got, store)
		}
	})
	t.Run("is-another-for-another-file", func(t *testing.T) {
		if got, _ := storeOf(t, filepath.Join(dir, "another.db")); got == store {
			t.Errorf("another file is the store %q too", got)
		}
	})
	t.Run("is-another-for-a-copy-of-the-file-at-another-path", func(t *testing.T) {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		copied := filepath.Join(dir, "copy.db")
		if err := os.WriteFile(copied, data, 0o600); err != nil {
			t.Fatal(err)
		}
		got, gotKept := storeOf(t, copied)
		if gotKept != kept {
			t.Fatalf("the copy keeps %q, want the original's %q", gotKept, kept)
		}
		if got == store {
			t.Errorf("the copy is the store %q too", got)
		}
	})
	t.Run("is-another-for-a-new-file-at-the-same-path", func(t *testing.T) {
		for _, suffix := range []string{"", "-wal", "-shm"} {
			if err := os.Remove(path + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		}
		if got, _ := storeOf(t, path); got == store {
			t.Errorf("a new file at the same path is the store %q too", got)
		}
	})
}
