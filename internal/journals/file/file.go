// Package file is a journal in a directory on this machine, which several processes may share: an object is the file
// at its key below the root, and a log the files <log>log/<20 digits>.log, which hold its records one behind another. It
// needs a local filesystem with hard links, such as ext4, XFS, btrfs or APFS; tmpfs for tests only, since it keeps
// nothing through a restart; not NFS, SMB or FUSE.
//
// Its failure domain: a write that was answered, and an entry or a trim that another call has seen, survives the crash
// of any process and, as far as the filesystem's sync of a file and of a directory holds and the root's own entry is
// durable, a crash of the kernel and a power loss. Reads of objects do not sync, and an object's write is seen from its
// link, rename or removal on, before the sync of its directory: one that another call has seen and its writer has not
// yet answered survives the crash of a process and may be lost to a crash of the kernel or a power loss.
package file

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"unicode/utf8"

	"go.kitva.io/kitva/journal"
)

const staging = ".tmp"

// Journal creates an object by a hard link from a synced file in <root>/.tmp/, and replaces one by a compare and a
// rename under an exclusive flock on its directory; a delete takes the same lock. An object's tag is the
// SHA-256 of its content. Names are case-encoded as Go's module cache writes module paths, an upper-case letter as
// '!' and its lower-case one, so that a filesystem that folds case keeps two keys apart; a key with a '!', a byte at
// or above 0x80, a NUL, an empty segment or one that starts with a dot is refused.
//
// Before it answers from an absence (not found, a list, which says what a directory does not hold, a delete or a
// trim that found nothing, a replace refused for a missing key), it checks that the root is still the directory at the path New
// opened, and answers an error when it is not; a root renamed away goes on answering what its own tree holds.
type Journal struct {
	root   *os.Root
	opened os.FileInfo
	disk   disk
	// partMost and zerosMost are the constants, but in tests.
	partMost, zerosMost int64

	mu sync.Mutex
	// ready holds the directories this journal has made sure of, with each of their parents up to the root synced.
	// No call removes a directory, so an entry stays true while no one else removes one.
	ready  map[string]bool
	logs   map[string]*log
	broken error
}

// New opens the journal at root, which must exist, and empties <root>/.tmp/: a staging file another process is
// still writing is lost to it, and that process's link or rename fails, which is an answer not known.
func New(root string) (*Journal, error) {
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	if err := r.Mkdir(staging, 0o700); err != nil && !errors.Is(err, syscall.EEXIST) {
		return nil, err
	}
	dir, err := r.Open(staging)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if err := r.Remove(staging + "/" + name); err != nil && !errors.Is(err, syscall.ENOENT) {
			return nil, err
		}
	}
	opened, err := r.Stat(".")
	if err != nil {
		return nil, err
	}
	return &Journal{root: r, opened: opened, disk: rootDisk{r}, partMost: partMost, zerosMost: zerosMost, ready: map[string]bool{}, logs: map[string]*log{}}, nil
}

// CheckOwner answers the error that a file of the log of prefix would answer this process, where the log's directory,
// or else the prefix's own, is there under root and this process is neither its owner nor root, so that such a process
// is refused before New empties .tmp/ and before it takes a lock. A fork's prefix is there before its log.
func CheckOwner(root, prefix string) error {
	name, err := encode(prefix + "log")
	if err != nil {
		return err
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil
	}
	defer r.Close()
	dirs := []string{name}
	if prefix != "" {
		dirs = append(dirs, path.Dir(name))
	}
	for _, dir := range dirs {
		fi, err := r.Stat(dir)
		if errors.Is(err, syscall.ENOENT) {
			continue
		}
		if err != nil {
			return err
		}
		owner, user := int(fi.Sys().(*syscall.Stat_t).Uid), os.Geteuid()
		if user == owner || user == 0 {
			return nil
		}
		return notTheOwner(root+"/"+dir, owner, user)
	}
	return nil
}

// CheckNotRoots answers an error where this process is root and the directory of prefix under root, or the nearest above
// it that is there, belongs to another user, who runs the server there and could not open the objects of root's.
func CheckNotRoots(root, prefix string) error {
	if os.Geteuid() != 0 {
		return nil
	}
	name, err := encode(prefix + "lock")
	if err != nil {
		return err
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer r.Close()
	for dir := path.Dir(name); ; dir = path.Dir(dir) {
		fi, err := r.Stat(dir)
		if errors.Is(err, syscall.ENOENT) && dir != "." {
			continue
		}
		if err != nil {
			return err
		}
		if owner := fi.Sys().(*syscall.Stat_t).Uid; owner != 0 {
			return fmt.Errorf("file: %s belongs to the user %d, whose server could not open what root writes there: run as that user", path.Join(root, dir), owner)
		}
		return nil
	}
}

func (j *Journal) inPlace() error {
	fi, err := os.Stat(j.root.Name())
	if err == nil && !os.SameFile(fi, j.opened) {
		err = errors.New("another directory is there")
	}
	if err != nil {
		return fmt.Errorf("file: the root %s is no longer the directory the journal opened: %w", j.root.Name(), err)
	}
	return nil
}

// Close closes the files of every log that no call is using.
func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, l := range j.logs {
		select {
		case l.turn <- struct{}{}:
			l.forget()
			<-l.turn
		default:
		}
	}
	return j.root.Close()
}

func tag(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func encode(key string) (string, error) {
	var b strings.Builder
	for i, segment := range strings.Split(key, "/") {
		if segment == "" || segment[0] == '.' {
			return "", fmt.Errorf("file: the key %q has an empty segment or one that starts with a dot", key)
		}
		if i > 0 {
			b.WriteByte('/')
		}
		for _, c := range []byte(segment) {
			switch {
			case c == '!' || c == 0 || c >= utf8.RuneSelf:
				return "", fmt.Errorf("file: the key %q holds the byte %#x, which no name here may", key, c)
			case 'A' <= c && c <= 'Z':
				b.WriteByte('!')
				b.WriteByte(c + 'a' - 'A')
			default:
				b.WriteByte(c)
			}
		}
	}
	return b.String(), nil
}

func decode(name string) string {
	var b strings.Builder
	for i := 0; i < len(name); i++ {
		if name[i] == '!' && i+1 < len(name) {
			i++
			b.WriteByte(name[i] - 'a' + 'A')
			continue
		}
		b.WriteByte(name[i])
	}
	return b.String()
}

func (j *Journal) check() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.broken
}

// fsync syncs a directory. One that fails fails every later call of this Journal, until New opens the directory again,
// which Kitva does only when it starts: the kernel may have dropped the entries it could not write while it still
// shows them, and a later sync could succeed without them, so this journal answers nothing more that may rest on
// them. A call already past its check, and every other journal and process on the directory, go on.
func (j *Journal) fsync(dir handle) error {
	if err := dir.Sync(); err != nil {
		return j.fail(err)
	}
	return nil
}

func (j *Journal) fail(err error) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.broken == nil {
		j.broken = fmt.Errorf("file: a directory could not be synced, and this journal fails every call until it is opened again: %w", err)
	}
	return j.broken
}

// sync syncs the directory at name; a directory that cannot be opened for it fails the journal as a failed fsync
// does, since its entries can no longer be made durable.
func (j *Journal) sync(name string) error {
	dir, err := j.disk.open(name, os.O_RDONLY)
	if err != nil {
		return j.fail(err)
	}
	defer dir.Close()
	return j.fsync(dir)
}

// prepare creates dir and, the first time this process uses it, syncs each directory from its parent up to the
// root, whoever created them: a file's fsync does not sync its directory's entry in the parent, and a directory made
// by another process, or before a crash, may never have been synced.
func (j *Journal) prepare(dir string) error {
	j.mu.Lock()
	ready := j.ready[dir]
	j.mu.Unlock()
	if ready {
		return nil
	}
	if err := j.root.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	var made []string
	for d := dir; d != "."; d = path.Dir(d) {
		j.mu.Lock()
		ready := j.ready[d]
		j.mu.Unlock()
		if ready {
			break
		}
		if err := j.sync(path.Dir(d)); err != nil {
			return err
		}
		made = append(made, d)
	}
	j.mu.Lock()
	for _, d := range append(made, dir) {
		j.ready[d] = true
	}
	j.mu.Unlock()
	return nil
}

// stage writes data to a file of its own and syncs it. A log's file is for the owner of logDir, whose server must open
// it, though root's read of the log's end, a fork's too, may begin it. An object has no logDir.
func (j *Journal) stage(data []byte, logDir handle) (string, error) {
	name := staging + "/" + rand.Text()
	f, err := j.disk.open(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return "", err
	}
	_, err = f.WriteAt(data, 0)
	if err == nil && logDir != nil {
		err = f.own(logDir)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = j.disk.remove(name)
		return "", err
	}
	return name, nil
}

// locked runs fn under an exclusive flock on dir, the key's own directory, and never on a file in the root: two
// roots, /data with the prefix t1/ and /data/t1, reach the same files, and only the directory is the same for both.
// A dir that does not exist returns missing, once the root is found in place.
func (j *Journal) locked(dir string, missing error, fn func(dir handle) error) error {
	f, err := j.disk.open(dir, os.O_RDONLY)
	if errors.Is(err, syscall.ENOENT) {
		return cmp.Or(j.inPlace(), missing)
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.lock(); err != nil {
		return err
	}
	return fn(f)
}

func (j *Journal) read(key string) ([]byte, error) {
	if err := j.check(); err != nil {
		return nil, err
	}
	name, err := encode(key)
	if err != nil {
		return nil, err
	}
	data, err := j.root.ReadFile(name)
	if errors.Is(err, syscall.ENOENT) {
		return nil, cmp.Or(j.inPlace(), journal.ErrNotFound)
	}
	return data, err
}

func (j *Journal) create(key string, data []byte) error {
	if err := j.check(); err != nil {
		return err
	}
	name, err := encode(key)
	if err != nil {
		return err
	}
	dir := path.Dir(name)
	if err := j.prepare(dir); err != nil {
		return err
	}
	staged, err := j.stage(data, nil)
	if err != nil {
		return err
	}
	if err := j.root.Link(staged, name); err != nil {
		_ = j.root.Remove(staged)
		if errors.Is(err, syscall.EEXIST) {
			if fi, serr := j.root.Lstat(name); serr == nil && !fi.IsDir() {
				return journal.ErrRefused
			}
		}
		return err
	}
	if err := j.sync(dir); err != nil {
		return err
	}
	// Another process's New may have emptied .tmp/ since the link; the create has landed all the same.
	if err := j.root.Remove(staged); err != nil && !errors.Is(err, syscall.ENOENT) {
		return err
	}
	return nil
}

func (j *Journal) Delete(_ context.Context, keys ...string) error {
	if err := j.check(); err != nil {
		return err
	}
	dirs := map[string][]string{}
	for _, key := range keys {
		name, err := encode(key)
		if err != nil {
			return err
		}
		dirs[path.Dir(name)] = append(dirs[path.Dir(name)], name)
	}
	var errs []error
	for dir, names := range dirs {
		errs = append(errs, j.locked(dir, nil, func(f handle) error {
			var errs []error
			missing := false
			for _, name := range names {
				fi, err := j.root.Lstat(name)
				switch {
				case errors.Is(err, syscall.ENOENT):
					missing = true
				case err != nil:
					errs = append(errs, err)
				case fi.IsDir():
					// A directory is no object, and Remove would take an empty one.
					missing = true
				default:
					if err := j.root.Remove(name); errors.Is(err, syscall.ENOENT) {
						missing = true
					} else if err != nil {
						errs = append(errs, err)
					}
				}
			}
			if missing {
				errs = append(errs, j.inPlace())
			}
			return errors.Join(append(errs, j.fsync(f))...)
		}))
	}
	return errors.Join(errs...)
}

func (j *Journal) Get(_ context.Context, key string) ([]byte, string, error) {
	data, err := j.read(key)
	if err != nil {
		return nil, "", err
	}
	return data, tag(data), nil
}

func (j *Journal) Create(_ context.Context, key string, data []byte) (string, error) {
	if err := j.create(key, data); err != nil {
		return "", err
	}
	return tag(data), nil
}

func (j *Journal) Replace(_ context.Context, key string, data []byte, old string) (string, error) {
	if err := j.check(); err != nil {
		return "", err
	}
	name, err := encode(key)
	if err != nil {
		return "", err
	}
	staged, err := j.stage(data, nil)
	if err != nil {
		return "", err
	}
	err = j.locked(path.Dir(name), journal.ErrRefused, func(dir handle) error {
		current, err := j.root.ReadFile(name)
		switch {
		case errors.Is(err, syscall.ENOENT):
			return cmp.Or(j.inPlace(), journal.ErrRefused)
		case err != nil:
			return err
		case tag(current) != old:
			return journal.ErrRefused
		}
		if err := j.root.Rename(staged, name); err != nil {
			return err
		}
		staged = ""
		return j.fsync(dir)
	})
	if staged != "" {
		_ = j.root.Remove(staged)
	}
	if err != nil {
		return "", err
	}
	return tag(data), nil
}

// List lists one level, so never a staging file, and in a directory Kitva lists never a log's entry; a list of
// <log>log/ itself returns its files' names, which no rule forbids.
func (j *Journal) List(_ context.Context, dir string) ([]string, error) {
	if err := j.check(); err != nil {
		return nil, err
	}
	name := "."
	if dir != "" {
		if !strings.HasSuffix(dir, "/") {
			return nil, fmt.Errorf("file: the directory %q does not end in a slash", dir)
		}
		var err error
		if name, err = encode(strings.TrimSuffix(dir, "/")); err != nil {
			return nil, err
		}
	}
	f, err := j.root.Open(name)
	if errors.Is(err, syscall.ENOENT) {
		return nil, j.inPlace()
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	entries, err := f.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	if err := j.inPlace(); err != nil {
		return nil, err
	}
	var keys []string
	for _, e := range entries {
		key := decode(e.Name())
		if encoded, err := encode(key); err == nil && encoded == e.Name() && e.Type().IsRegular() {
			keys = append(keys, dir+key)
		}
	}
	return keys, nil
}
