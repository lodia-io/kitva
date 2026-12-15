package file_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.kitva.io/kitva/internal/journals/file"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journaltest"
)

func TestMain(m *testing.M) {
	switch os.Getenv("KITVA_FILE_CHILD") {
	case "writer":
		fmt.Fprintln(os.Stderr, writer())
		os.Exit(1)
	case "counter":
		if err := counter(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	case "caller":
		fmt.Fprintln(os.Stderr, caller())
		os.Exit(1)
	}
	os.Exit(m.Run())
}

func open(t *testing.T, root string) *file.Journal {
	t.Helper()
	j, err := file.New(root)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func unknown(err error) bool {
	return err != nil && !errors.Is(err, journal.ErrRefused) && !errors.Is(err, journal.ErrNotFound)
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestEachRuleOfTheContractHoldsOnADirectory(t *testing.T) {
	for _, c := range []struct {
		name string
		run  func(t *testing.T, ctx context.Context, j *file.Journal)
	}{
		{"a create, and a second of the same key refused", func(t *testing.T, ctx context.Context, j *file.Journal) {
			tag, err := j.Create(ctx, "t1/a", []byte("1"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := j.Create(ctx, "t1/a", []byte("2")); !errors.Is(err, journal.ErrRefused) {
				t.Errorf("a second create answered %v", err)
			}
			if data, got, err := j.Get(ctx, "t1/a"); err != nil || string(data) != "1" || got != tag {
				t.Errorf("a get after the refused create answered %q, %q, %v", data, got, err)
			}
		}},
		{"a replace under the tag a create answered, then under the tag that replace answered", func(t *testing.T, ctx context.Context, j *file.Journal) {
			tag, err := j.Create(ctx, "t1/a", []byte("1"))
			if err != nil {
				t.Fatal(err)
			}
			if tag, err = j.Replace(ctx, "t1/a", []byte("2"), tag); err != nil {
				t.Fatalf("a replace under the create's tag answered %v", err)
			}
			if tag, err = j.Replace(ctx, "t1/a", []byte("3"), tag); err != nil {
				t.Fatalf("a replace under the replace's tag answered %v", err)
			}
			if data, got, err := j.Get(ctx, "t1/a"); err != nil || string(data) != "3" || got != tag {
				t.Errorf("a get after two replaces answered %q, %q, %v", data, got, err)
			}
		}},
		{"a replace under a tag the key no longer has, or one it never had, refused", func(t *testing.T, ctx context.Context, j *file.Journal) {
			old, err := j.Create(ctx, "t1/a", []byte("1"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := j.Replace(ctx, "t1/a", []byte("2"), old); err != nil {
				t.Fatal(err)
			}
			for _, tag := range []string{old, `"0"`, ""} {
				if _, err := j.Replace(ctx, "t1/a", []byte("3"), tag); !errors.Is(err, journal.ErrRefused) {
					t.Errorf("a replace under %q answered %v", tag, err)
				}
			}
			if data, _, err := j.Get(ctx, "t1/a"); err != nil || string(data) != "2" {
				t.Errorf("a get after the refused replaces answered %q, %v", data, err)
			}
		}},
		{"a replace of a missing key refused, in a directory that exists and in one that does not", func(t *testing.T, ctx context.Context, j *file.Journal) {
			tag, err := j.Create(ctx, "t1/a", []byte("1"))
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"t1/b", "t2/b"} {
				if _, err := j.Replace(ctx, key, []byte("2"), tag); !errors.Is(err, journal.ErrRefused) {
					t.Errorf("a replace of the missing %s answered %v", key, err)
				}
				if _, _, err := j.Get(ctx, key); !errors.Is(err, journal.ErrNotFound) {
					t.Errorf("a get of %s after its refused replace answered %v", key, err)
				}
			}
		}},
		{"a delete, a get not found, a second delete, and a create of the key again", func(t *testing.T, ctx context.Context, j *file.Journal) {
			if _, err := j.Create(ctx, "t1/a", []byte("1")); err != nil {
				t.Fatal(err)
			}
			if err := j.Delete(ctx, "t1/a", "t1/never", "t9/never"); err != nil {
				t.Errorf("a delete answered %v", err)
			}
			if _, _, err := j.Get(ctx, "t1/a"); !errors.Is(err, journal.ErrNotFound) {
				t.Errorf("a get after the delete answered %v", err)
			}
			if err := j.Delete(ctx, "t1/a"); err != nil {
				t.Errorf("a second delete answered %v", err)
			}
			if _, err := j.Create(ctx, "t1/a", []byte("2")); err != nil {
				t.Errorf("a create after the delete answered %v", err)
			}
		}},
		{"a list holds the objects directly under its directory, not deeper ones nor a log's entries", func(t *testing.T, ctx context.Context, j *file.Journal) {
			for _, key := range []string{"t1/x", "t1/checkpoint/1", "t1/checkpoint/2", "t1/checkpoint/deeper/3"} {
				if _, err := j.Create(ctx, key, []byte(key)); err != nil {
					t.Fatal(err)
				}
			}
			for _, log := range []string{"t1/", "t1/checkpoint/"} {
				if err := j.Append(ctx, log, 1, []byte("e")); err != nil {
					t.Fatal(err)
				}
			}
			for dir, want := range map[string][]string{
				"t1/":            {"t1/x"},
				"t1/checkpoint/": {"t1/checkpoint/1", "t1/checkpoint/2"},
				"t9/":            nil,
			} {
				got, err := j.List(ctx, dir)
				slices.Sort(got)
				if err != nil || !slices.Equal(got, want) {
					t.Errorf("a list of %s answered %q, %v; want %q", dir, got, err, want)
				}
			}
			if _, err := j.List(ctx, "t1"); !unknown(err) {
				t.Errorf("a list of a directory without its slash answered %v", err)
			}
		}},
		{"an append, a second at its index refused, a read of it, and a read of the next not found", func(t *testing.T, ctx context.Context, j *file.Journal) {
			if err := j.Append(ctx, "t1/", 1, []byte("a")); err != nil {
				t.Fatal(err)
			}
			if err := j.Append(ctx, "t1/", 1, []byte("b")); !errors.Is(err, journal.ErrRefused) {
				t.Errorf("a second append at index 1 answered %v", err)
			}
			if data, err := j.Read(ctx, "t1/", 1); err != nil || string(data) != "a" {
				t.Errorf("a read of index 1 answered %q, %v", data, err)
			}
			if _, err := j.Read(ctx, "t1/", 2); !errors.Is(err, journal.ErrNotFound) {
				t.Errorf("a read of index 2 answered %v", err)
			}
			if _, err := j.Read(ctx, "t2/", 1); !errors.Is(err, journal.ErrNotFound) {
				t.Errorf("a read of another log answered %v", err)
			}
			if err := j.Append(ctx, "t2/", 1, []byte("c")); err != nil {
				t.Errorf("an append at index 1 of another log answered %v", err)
			}
		}},
		{"a trim, a read not found, a second trim, and a trim of a log never written", func(t *testing.T, ctx context.Context, j *file.Journal) {
			for i := range uint64(3) {
				if err := j.Append(ctx, "t1/", i+1, []byte{byte('1' + i)}); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				if err := j.Trim(ctx, "t1/", 1, 2, 7); err != nil {
					t.Errorf("a trim answered %v", err)
				}
			}
			for _, i := range []uint64{1, 2} {
				if _, err := j.Read(ctx, "t1/", i); !errors.Is(err, journal.ErrNotFound) {
					t.Errorf("a read of the trimmed index %d answered %v", i, err)
				}
			}
			if data, err := j.Read(ctx, "t1/", 3); err != nil || string(data) != "3" {
				t.Errorf("a read of index 3 after the trims answered %q, %v", data, err)
			}
			if err := j.Trim(ctx, "t9/", 1); err != nil {
				t.Errorf("a trim of a log never written answered %v", err)
			}
		}},
		{"a tag is the SHA-256 of the content, never empty, and other bytes give another", func(t *testing.T, ctx context.Context, j *file.Journal) {
			first, err := j.Create(ctx, "t1/a", []byte("x"))
			if err != nil {
				t.Fatal(err)
			}
			second, err := j.Replace(ctx, "t1/a", []byte("y"), first)
			if err != nil {
				t.Fatal(err)
			}
			empty, err := j.Create(ctx, "t1/empty", nil)
			if err != nil {
				t.Fatal(err)
			}
			if first != digest([]byte("x")) || second != digest([]byte("y")) || empty != digest(nil) {
				t.Errorf("the tags of x, y and nothing are %q, %q and %q", first, second, empty)
			}
			if _, got, err := j.Get(ctx, "t1/a"); err != nil || got != second {
				t.Errorf("a get answered the tag %q, %v; the replace answered %q", got, err, second)
			}
		}},
		{"a get of a missing key, and of one in a directory that does not exist, not found", func(t *testing.T, ctx context.Context, j *file.Journal) {
			if _, err := j.Create(ctx, "t1/a", []byte("1")); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"t1/b", "t9/b", "b"} {
				if _, _, err := j.Get(ctx, key); !errors.Is(err, journal.ErrNotFound) {
					t.Errorf("a get of %s answered %v", key, err)
				}
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) { c.run(t, t.Context(), open(t, t.TempDir())) })
	}
}

func TestTheLedgersProbePassesOnADirectory(t *testing.T) {
	for _, prefix := range []string{"", "t1/"} {
		cfg := ledger.Config{Journal: open(t, t.TempDir()), Prefix: prefix, TTL: 6 * time.Second, Renew: 2 * time.Second, Log: slog.New(slog.DiscardHandler)}
		if _, err := ledger.Open(t.Context(), cfg); err != nil {
			t.Errorf("with the prefix %q: %v", prefix, err)
		}
	}
}

func TestTwoKeysThatDifferOnlyInCaseAreKeptApart(t *testing.T) {
	j := open(t, t.TempDir())
	ctx := t.Context()
	keys := []string{"t1/LOCK", "t1/Lock", "t1/lock", "T1/lock"}
	for _, key := range keys {
		if _, err := j.Create(ctx, key, []byte(key)); err != nil {
			t.Fatalf("a create of %s answered %v", key, err)
		}
	}
	for _, key := range keys {
		if data, _, err := j.Get(ctx, key); err != nil || string(data) != key {
			t.Errorf("a get of %s answered %q, %v", key, data, err)
		}
	}
	listed, err := j.List(ctx, "t1/")
	slices.Sort(listed)
	if want := []string{"t1/LOCK", "t1/Lock", "t1/lock"}; err != nil || !slices.Equal(listed, want) {
		t.Errorf("a list of t1/ answered %q, %v; want %q", listed, err, want)
	}
	if err := j.Delete(ctx, "t1/lock"); err != nil {
		t.Fatal(err)
	}
	if data, _, err := j.Get(ctx, "t1/Lock"); err != nil || string(data) != "t1/Lock" {
		t.Errorf("after a delete of t1/lock, a get of t1/Lock answered %q, %v", data, err)
	}
}

func TestARootThatDoesNotExistIsRefusedAndNotMade(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	if _, err := file.New(root); err == nil {
		t.Fatal("a journal opened on a root that does not exist")
	}
	if _, err := os.Stat(root); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("after the refused open, a stat of the root answered %v", err)
	}
}

func TestANameNoFileHereMayHoldIsRefusedAndNothingIsWritten(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "root")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	j := open(t, root)
	ctx := t.Context()
	for _, key := range []string{
		"t1/a!b", "t1/café", "t1/\x80", "t1/a\x00b", "../escape", "t1/../../escape", "/escape", "t1//a", "t1/./a",
		"t1/.", "t1/", "", ".tmp/a", "t1/.hidden",
	} {
		calls := map[string]error{}
		_, calls["create"] = j.Create(ctx, key, []byte("1"))
		_, calls["replace"] = j.Replace(ctx, key, []byte("1"), digest([]byte("1")))
		_, _, calls["get"] = j.Get(ctx, key)
		calls["delete"] = j.Delete(ctx, key)
		for call, err := range calls {
			if !unknown(err) {
				t.Errorf("a %s of %q answered %v", call, key, err)
			}
		}
	}
	for _, name := range []string{"t1/a!b/", "t1/café/", "t1/\x00/", "../", "t1/../../", "/", "t1//", ".tmp/"} {
		calls := map[string]error{}
		calls["append"] = j.Append(ctx, name, 1, []byte("1"))
		_, calls["read"] = j.Read(ctx, name, 1)
		calls["trim"] = j.Trim(ctx, name, 1)
		_, calls["list"] = j.List(ctx, name)
		for call, err := range calls {
			if !unknown(err) {
				t.Errorf("a %s of %q answered %v", call, name, err)
			}
		}
	}
	var found []string
	if err := filepath.WalkDir(parent, func(p string, _ fs.DirEntry, err error) error {
		found = append(found, p)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{parent, root, filepath.Join(root, ".tmp")}; !slices.Equal(found, want) {
		t.Errorf("after the refused calls the tree holds %q; want %q", found, want)
	}
}

func TestADirectoryThatCannotBeSyncedFailsEveryLaterCall(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root opens a directory whatever its mode")
	}
	root := t.TempDir()
	j := open(t, root)
	ctx := t.Context()
	tag, err := j.Create(ctx, "t1/a", []byte("1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Append(ctx, "t1/", 1, []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(root, 0o700) })
	if _, err := j.Create(ctx, "k", []byte("2")); !unknown(err) {
		t.Fatalf("a create whose directory could not be synced answered %v", err)
	}
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	calls := map[string]error{}
	_, _, calls["get"] = j.Get(ctx, "t1/a")
	_, _, calls["get of the key whose sync failed"] = j.Get(ctx, "k")
	_, calls["create"] = j.Create(ctx, "t1/b", []byte("3"))
	_, calls["replace"] = j.Replace(ctx, "t1/a", []byte("4"), tag)
	_, calls["list"] = j.List(ctx, "t1/")
	calls["delete"] = j.Delete(ctx, "t1/a")
	calls["append"] = j.Append(ctx, "t1/", 2, []byte("5"))
	_, calls["read"] = j.Read(ctx, "t1/", 1)
	calls["trim"] = j.Trim(ctx, "t1/", 1)
	for call, err := range calls {
		if !unknown(err) {
			t.Errorf("a %s after the failed sync answered %v", call, err)
		}
	}
	if data, _, err := open(t, root).Get(ctx, "t1/a"); err != nil || string(data) != "1" {
		t.Errorf("a journal opened again answered %q, %v", data, err)
	}
}

func TestAGetOrAReadOfAFileThatCannotBeOpenedIsNotKnown(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root opens a file whatever its mode")
	}
	root := t.TempDir()
	j := open(t, root)
	ctx := t.Context()
	if _, err := j.Create(ctx, "t1/a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := j.Append(ctx, "t1/", 1, []byte("1")); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{filepath.Join(root, "t1", "a"), filepath.Join(root, "t1", "log", "00000000000000000001.log")} {
		if err := os.Chmod(p, 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := j.Get(ctx, "t1/a"); !unknown(err) {
		t.Errorf("a get of an object that cannot be opened answered %v", err)
	}
	if _, err := open(t, root).Read(ctx, "t1/", 1); !unknown(err) {
		t.Errorf("a read of a log whose file cannot be opened answered %v", err)
	}
}

func TestAListOfADirectoryThatCannotBeReadIsNotKnown(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root opens a directory whatever its mode")
	}
	root := t.TempDir()
	j := open(t, root)
	ctx := t.Context()
	if _, err := j.Create(ctx, "t1/a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	t1 := filepath.Join(root, "t1")
	if err := os.Chmod(t1, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(t1, 0o700) })
	if keys, err := j.List(ctx, "t1/"); !unknown(err) {
		t.Errorf("a list of a directory that cannot be read answered %q, %v", keys, err)
	}
}

func TestADeleteOrATrimThatCannotRemoveItsFileReportsIt(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes a file whatever its directory's mode")
	}
	root := t.TempDir()
	j := open(t, root)
	ctx := t.Context()
	if _, err := j.Create(ctx, "t1/a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := j.Append(ctx, "t1/", 1, []byte("1")); err != nil {
		t.Fatal(err)
	}
	another := open(t, root)
	if err := another.Append(ctx, "t1/", 2, []byte("2")); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{filepath.Join(root, "t1"), filepath.Join(root, "t1", "log")} {
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	}
	if err := j.Delete(ctx, "t1/a"); !unknown(err) {
		t.Errorf("a delete the directory's mode forbids answered %v", err)
	}
	if err := another.Trim(ctx, "t1/", 1); !unknown(err) {
		t.Errorf("a trim that empties a file the directory's mode keeps answered %v", err)
	}
}

func TestACreateOrAReplaceWhoseStagingFileAnotherOpenSweptIsNotKnown(t *testing.T) {
	root := t.TempDir()
	j := open(t, root)
	ctx := t.Context()
	tag, err := j.Create(ctx, "t1/r", []byte("0"))
	if err != nil {
		t.Fatal(err)
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := file.New(root); err != nil {
				t.Error(err)
				return
			}
			time.Sleep(200 * time.Microsecond)
		}
	}()
	defer func() {
		close(stop)
		<-done
	}()
	creates, replaces := 0, 0
	for i := 0; i < 1000 && (creates == 0 || replaces == 0); i++ {
		if _, err := j.Create(ctx, fmt.Sprintf("t1/k%d", i), []byte("x")); unknown(err) {
			creates++
		} else if err != nil {
			t.Fatalf("a create of a fresh key answered %v", err)
		}
		next, err := j.Replace(ctx, "t1/r", []byte(strconv.Itoa(i)), tag)
		switch {
		case err == nil:
			tag = next
		case unknown(err):
			replaces++
		default:
			t.Fatalf("a replace under the key's own tag answered %v", err)
		}
	}
	if creates == 0 || replaces == 0 {
		t.Errorf("beside another open, %d creates and %d replaces lost their staging file", creates, replaces)
	}
}

func TestADeleteOfAKeyThatNamesADirectoryLeavesItAndACreateBelowItSucceeds(t *testing.T) {
	root := t.TempDir()
	j := open(t, root)
	ctx := t.Context()
	for _, key := range []string{"t1/empty/a", "t1/full/a"} {
		if _, err := j.Create(ctx, key, []byte("1")); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Delete(ctx, "t1/empty/a"); err != nil {
		t.Fatal(err)
	}
	if err := j.Delete(ctx, "t1/empty", "t1/full"); err != nil {
		t.Errorf("a delete of two keys that name directories answered %v", err)
	}
	for _, dir := range []string{"empty", "full"} {
		if fi, err := os.Stat(filepath.Join(root, "t1", dir)); err != nil || !fi.IsDir() {
			t.Errorf("after the delete, t1/%s is %v, %v", dir, fi, err)
		}
		if _, err := j.Create(ctx, "t1/"+dir+"/b", []byte("2")); err != nil {
			t.Errorf("a create in t1/%s after the delete answered %v", dir, err)
		}
	}
}

func TestARootRemovedUnderAnOpenJournalAnswersEveryCallNotKnown(t *testing.T) {
	for _, copied := range []bool{false, true} {
		parent := t.TempDir()
		root := filepath.Join(parent, "root")
		if err := os.Mkdir(root, 0o700); err != nil {
			t.Fatal(err)
		}
		j := open(t, root)
		ctx := t.Context()
		tag, err := j.Create(ctx, "t1/a", []byte("1"))
		if err != nil {
			t.Fatal(err)
		}
		if err := j.Append(ctx, "t1/", 1, []byte("1")); err != nil {
			t.Fatal(err)
		}
		saved := filepath.Join(parent, "saved")
		if err := os.CopyFS(saved, os.DirFS(root)); err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(root); err != nil {
			t.Fatal(err)
		}
		if copied {
			if err := os.Rename(saved, root); err != nil {
				t.Fatal(err)
			}
		}
		calls := map[string]error{}
		_, _, calls["get"] = j.Get(ctx, "t1/a")
		_, calls["create"] = j.Create(ctx, "t1/b", []byte("2"))
		_, calls["replace"] = j.Replace(ctx, "t1/a", []byte("3"), tag)
		_, calls["list"] = j.List(ctx, "t1/")
		_, calls["list of the root"] = j.List(ctx, "")
		calls["delete"] = j.Delete(ctx, "t1/a")
		calls["append"] = j.Append(ctx, "t1/", 2, []byte("4"))
		_, calls["read"] = j.Read(ctx, "t1/", 1)
		calls["trim"] = j.Trim(ctx, "t1/", 1)
		for call, err := range calls {
			if !unknown(err) {
				t.Errorf("a %s through the removed root answered %v, a copy put at its path: %v", call, err, copied)
			}
		}
	}
}

func TestARootRenamedAwayAnswersNothingAsMissingThatTheDirectoryAtItsPathHolds(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "root")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	j := open(t, root)
	ctx := t.Context()
	if _, err := j.Create(ctx, "t1/a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := j.Append(ctx, "t3/", 1, []byte("1")); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(parent, "moved")
	if err := os.Rename(root, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(root, os.DirFS(moved)); err != nil {
		t.Fatal(err)
	}
	k := open(t, root)
	tag, err := k.Create(ctx, "t1/b", []byte("2"))
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Append(ctx, "t1/", 1, []byte("2")); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Create(ctx, "t2/c", []byte("2")); err != nil {
		t.Fatal(err)
	}
	calls := map[string]error{}
	_, _, calls["get"] = j.Get(ctx, "t1/b")
	_, calls["replace"] = j.Replace(ctx, "t1/b", []byte("3"), tag)
	_, calls["list"] = j.List(ctx, "t2/")
	_, calls["list of what the root renamed away holds"] = j.List(ctx, "t1/")
	calls["delete"] = j.Delete(ctx, "t1/b")
	_, calls["read"] = j.Read(ctx, "t1/", 1)
	calls["trim"] = j.Trim(ctx, "t1/", 1)
	_, calls["read in a log that the root renamed away holds too"] = j.Read(ctx, "t3/", 2)
	calls["trim in a log that the root renamed away holds too"] = j.Trim(ctx, "t3/", 2)
	calls["trim of an entry that the root renamed away holds and of one that it does not"] = j.Trim(ctx, "t3/", 1, 2)
	for call, err := range calls {
		if !unknown(err) {
			t.Errorf("a %s through the root renamed away answered %v", call, err)
		}
	}
}

func TestAJournalOpenedThroughARelativePathOrASymlinkAnswersFromAbsences(t *testing.T) {
	parent := t.TempDir()
	if err := os.Mkdir(filepath.Join(parent, "root"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("root", filepath.Join(parent, "link")); err != nil {
		t.Fatal(err)
	}
	t.Chdir(parent)
	for i, at := range []string{"root", "link", filepath.Join(parent, "link")} {
		j := open(t, at)
		ctx := t.Context()
		key := fmt.Sprintf("t%d/a", i)
		tag, err := j.Create(ctx, key, []byte("1"))
		if err != nil {
			t.Fatalf("through %s, a create answered %v", at, err)
		}
		if data, got, err := j.Get(ctx, key); err != nil || string(data) != "1" || got != tag {
			t.Errorf("through %s, a get answered %q, %q, %v", at, data, got, err)
		}
		if _, _, err := j.Get(ctx, "t9/a"); !errors.Is(err, journal.ErrNotFound) {
			t.Errorf("through %s, a get of a missing key answered %v", at, err)
		}
		if _, err := j.Read(ctx, "t9/", 1); !errors.Is(err, journal.ErrNotFound) {
			t.Errorf("through %s, a read of a missing entry answered %v", at, err)
		}
		for _, missing := range []string{"t9/a", fmt.Sprintf("t%d/b", i)} {
			if _, err := j.Replace(ctx, missing, []byte("2"), tag); !errors.Is(err, journal.ErrRefused) {
				t.Errorf("through %s, a replace of the missing %s answered %v", at, missing, err)
			}
			if err := j.Delete(ctx, missing); err != nil {
				t.Errorf("through %s, a delete of the missing %s answered %v", at, missing, err)
			}
		}
		if keys, err := j.List(ctx, "t9/"); err != nil || len(keys) > 0 {
			t.Errorf("through %s, a list of a missing directory answered %q, %v", at, keys, err)
		}
		if err := j.Trim(ctx, "t9/", 1); err != nil {
			t.Errorf("through %s, a trim of a missing entry answered %v", at, err)
		}
	}
}

func TestACreateIsSeenWholeOrNotAtAll(t *testing.T) {
	root := t.TempDir()
	writer, reader := open(t, root), open(t, root)
	ctx := t.Context()
	want := bytes.Repeat([]byte("x"), 4<<20)
	next, failed, exited := make(chan string), make(chan error, 1), make(chan struct{})
	go func() {
		defer close(exited)
		for key := range next {
			if _, err := writer.Create(ctx, key, want); err != nil {
				failed <- err
				return
			}
		}
	}()
	defer func() {
		close(next)
		<-exited
	}()
	for i := range 20 {
		key := fmt.Sprintf("t1/%d", i)
		select {
		case next <- key:
		case <-exited:
			t.Fatal(<-failed)
		}
		for {
			data, _, err := reader.Get(ctx, key)
			if errors.Is(err, journal.ErrNotFound) {
				select {
				case err := <-failed:
					t.Fatal(err)
				default:
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(data, want) {
				t.Fatalf("a get of %s beside its create returned %d bytes of its %d", key, len(data), len(want))
			}
			break
		}
	}
}

func object(i int) string { return fmt.Sprintf("t1/objects/Key%05d", i) }

func value(i int, kind byte) []byte {
	return bytes.Repeat(fmt.Appendf(nil, "%c%d.", kind, i), (64<<10)+(i%4)*(32<<10))
}

func writer() error {
	j, err := file.New(os.Getenv("KITVA_FILE_ROOT"))
	if err != nil {
		return err
	}
	from, err := strconv.Atoi(os.Getenv("KITVA_FILE_FROM"))
	if err != nil {
		return err
	}
	ctx := context.Background()
	for i := from; ; i++ {
		tag, err := j.Create(ctx, object(i), value(i, 'c'))
		if err != nil {
			return err
		}
		fmt.Printf("c %d\n", i)
		if err := j.Append(ctx, "t1/", uint64(i), value(i, 'a')); err != nil {
			return err
		}
		fmt.Printf("a %d\n", i)
		if _, err := j.Replace(ctx, object(i), value(i, 'r'), tag); err != nil {
			return err
		}
		fmt.Printf("r %d\n", i)
	}
}

func kill(t *testing.T, root string, from, after int) map[byte][]int {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "KITVA_FILE_CHILD=writer", "KITVA_FILE_ROOT="+root, "KITVA_FILE_FROM="+strconv.Itoa(from), "GOMAXPROCS=1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	acked := map[byte][]int{}
	lines, n := bufio.NewScanner(out), 0
	for lines.Scan() {
		var kind byte
		var i int
		if _, err := fmt.Sscanf(lines.Text(), "%c %d", &kind, &i); err != nil {
			t.Fatalf("the writer printed %q", lines.Text())
		}
		acked[kind] = append(acked[kind], i)
		if n++; n == after {
			time.Sleep(time.Duration(rand.IntN(3000)) * time.Microsecond)
			if err := cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
		}
	}
	err = cmd.Wait()
	if status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("the writer ended with %v before its kill: %s", err, stderr.Bytes())
	}
	return acked
}

func TestAWriterKilledMidWriteLeavesEveryAcknowledgedWriteWholeAndListsNoStagingFile(t *testing.T) {
	root := t.TempDir()
	before := open(t, root)
	ctx := t.Context()
	for round := range 3 {
		from := 1000 * round
		acked := kill(t, root, from, 10+rand.IntN(30))
		listed, err := before.List(ctx, "t1/objects/")
		if err != nil {
			t.Fatal(err)
		}
		for _, dir := range []string{"", "t1/"} {
			if keys, err := before.List(ctx, dir); err != nil || len(keys) > 0 {
				t.Errorf("round %d: a list of %q answered %q, %v", round, dir, keys, err)
			}
		}
		j := open(t, root)
		if staged, err := os.ReadDir(filepath.Join(root, ".tmp")); err != nil || len(staged) > 0 {
			t.Errorf("round %d: after an open, .tmp/ holds %d files, %v", round, len(staged), err)
		}
		for _, key := range listed {
			i, err := strconv.Atoi(strings.TrimPrefix(key, "t1/objects/Key"))
			if err != nil || key != object(i) {
				t.Errorf("round %d: a list of t1/objects/ holds %q, which the writer never wrote", round, key)
				continue
			}
			data, _, err := j.Get(ctx, key)
			if err != nil || !bytes.Equal(data, value(i, 'c')) && !bytes.Equal(data, value(i, 'r')) {
				t.Errorf("round %d: %s holds %d bytes that are no whole write of it, %v", round, key, len(data), err)
			}
		}
		for _, i := range acked['c'] {
			data, _, err := j.Get(ctx, object(i))
			replaced := slices.Contains(acked['r'], i)
			if err != nil || !bytes.Equal(data, value(i, 'r')) && (replaced || !bytes.Equal(data, value(i, 'c'))) {
				t.Errorf("round %d: %s, acknowledged, holds %d bytes that are not its last acknowledged write, %v", round, object(i), len(data), err)
			}
		}
		last := from + len(acked['c'])
		for i := from; i <= last; i++ {
			data, err := j.Read(ctx, "t1/", uint64(i))
			switch {
			case errors.Is(err, journal.ErrNotFound) && !slices.Contains(acked['a'], i):
			case err != nil:
				t.Errorf("round %d: a read of entry %d answered %v", round, i, err)
			case !bytes.Equal(data, value(i, 'a')):
				t.Errorf("round %d: entry %d holds %d bytes that are not its whole append", round, i, len(data))
			}
		}
	}
}

func counter() error {
	j, err := file.New(os.Getenv("KITVA_FILE_ROOT"))
	if err != nil {
		return err
	}
	key := os.Getenv("KITVA_FILE_KEY")
	times, err := strconv.Atoi(os.Getenv("KITVA_FILE_TIMES"))
	if err != nil {
		return err
	}
	fmt.Println("ready")
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		return err
	}
	ctx := context.Background()
	for done := 0; done < times; {
		data, tag, err := j.Get(ctx, key)
		if err != nil {
			return err
		}
		n, err := strconv.Atoi(string(data))
		if err != nil {
			return err
		}
		_, err = j.Replace(ctx, key, []byte(strconv.Itoa(n+1)), tag)
		switch {
		case err == nil:
			done++
		case !errors.Is(err, journal.ErrRefused):
			return err
		}
	}
	return nil
}

func TestACounterRaisedByReplaceThroughTwoRootsOfOneDirectoryEndsExact(t *testing.T) {
	t.Parallel()
	d := t.TempDir()
	if err := os.Mkdir(filepath.Join(d, "t1"), 0o700); err != nil {
		t.Fatal(err)
	}
	j := open(t, d)
	ctx := t.Context()
	if _, err := j.Create(ctx, "t1/counter", []byte("0")); err != nil {
		t.Fatal(err)
	}
	const times = 25
	type child struct {
		cmd    *exec.Cmd
		stdin  io.WriteCloser
		stderr bytes.Buffer
	}
	var children []*child
	for _, at := range [][2]string{{d, "t1/counter"}, {filepath.Join(d, "t1"), "counter"}, {d, "t1/counter"}, {filepath.Join(d, "t1"), "counter"}} {
		c := &child{cmd: exec.Command(os.Args[0])}
		c.cmd.Env = append(os.Environ(), "KITVA_FILE_CHILD=counter", "KITVA_FILE_ROOT="+at[0], "KITVA_FILE_KEY="+at[1], "KITVA_FILE_TIMES="+strconv.Itoa(times), "GOMAXPROCS=1")
		c.cmd.Stderr = &c.stderr
		var err error
		if c.stdin, err = c.cmd.StdinPipe(); err != nil {
			t.Fatal(err)
		}
		out, err := c.cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := c.cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = c.cmd.Process.Kill()
			_ = c.cmd.Wait()
		})
		if line, err := bufio.NewReader(out).ReadString('\n'); err != nil || line != "ready\n" {
			werr := c.cmd.Wait()
			t.Fatalf("a counter printed %q, %v, and ended with %v: %s", line, err, werr, c.stderr.Bytes())
		}
		children = append(children, c)
	}
	for _, c := range children {
		if _, err := io.WriteString(c.stdin, "go\n"); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range children {
		if err := c.cmd.Wait(); err != nil {
			t.Fatalf("a counter failed: %v: %s", err, c.stderr.Bytes())
		}
	}
	data, _, err := j.Get(ctx, "t1/counter")
	if want := strconv.Itoa(len(children) * times); err != nil || string(data) != want {
		t.Errorf("the counter holds %q, %v; %s increments were acknowledged", data, err, want)
	}
}

func waits(t *testing.T, dir, what string, call func() error) {
	t.Helper()
	f, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		t.Errorf("%s answered %v while another held the lock on %s", what, err, dir)
		return
	case <-time.After(250 * time.Millisecond):
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Errorf("%s answered %v once the lock on %s was released", what, err, dir)
	}
}

func TestAReplaceADeleteAndATrimWaitForTheLockOnTheirKeysOwnDirectoryThroughEitherRoot(t *testing.T) {
	t.Parallel()
	for _, nested := range []bool{false, true} {
		d := t.TempDir()
		t1 := filepath.Join(d, "t1")
		if err := os.Mkdir(t1, 0o700); err != nil {
			t.Fatal(err)
		}
		root, prefix := d, "t1/"
		if nested {
			root, prefix = t1, ""
		}
		j := open(t, root)
		ctx := t.Context()
		tag, err := j.Create(ctx, prefix+"k", []byte("1"))
		if err != nil {
			t.Fatal(err)
		}
		if err := j.Append(ctx, prefix, 1, []byte("1")); err != nil {
			t.Fatal(err)
		}
		waits(t, t1, "a replace of "+prefix+"k under "+root, func() error {
			_, err := j.Replace(ctx, prefix+"k", []byte("2"), tag)
			return err
		})
		waits(t, t1, "a delete of "+prefix+"k under "+root, func() error { return j.Delete(ctx, prefix+"k") })
		waits(t, filepath.Join(t1, "log"), "a trim of "+prefix+" under "+root, func() error { return j.Trim(ctx, prefix, 1) })
	}
}

func TestTheKitPassesOnADirectory(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	journaltest.Run(t, func() journal.Journal {
		j, err := file.New(root)
		if err != nil {
			t.Fatal(err)
		}
		return j
	})
}
