package file

import (
	"errors"
	"io"
	"os"
	"syscall"

	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

// disk is the system calls a log makes, with those of the staging and the locks it shares with the objects. The tests
// give a journal another.
type disk interface {
	open(name string, flag int) (handle, error)
	link(from, to string) error
	remove(name string) error
	// named reports whether name is still the name of f.
	named(name string, f handle) (bool, error)
}

type handle interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	Readdirnames(n int) ([]string, error)
	Truncate(size int64) error
	Sync() error
	size() (int64, error)
	// datasync syncs what a file holds, and its size only where that changed.
	datasync() error
	// own gives the file the group of dir, the rights to read and write where dir lets its group or others write, and, if
	// this process may, the owner of dir.
	own(dir handle) error
	// lock waits for an exclusive flock, which the handle holds until it is closed.
	lock() error
}

type rootDisk struct{ root *os.Root }

func (d rootDisk) open(name string, flag int) (handle, error) {
	f, err := d.root.OpenFile(name, flag, 0o600)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (d rootDisk) link(from, to string) error { return d.root.Link(from, to) }

func (d rootDisk) remove(name string) error { return d.root.Remove(name) }

func (d rootDisk) named(name string, f handle) (bool, error) {
	there, err := d.root.Stat(name)
	if errors.Is(err, syscall.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	held, err := f.(osFile).Stat()
	return err == nil && os.SameFile(there, held), err
}

type osFile struct{ *os.File }

func (f osFile) size() (int64, error) {
	fi, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

func (f osFile) datasync() error { return fileutil.Fdatasync(f.File) }

func (f osFile) own(dir handle) error {
	fi, err := dir.(osFile).Stat()
	if err != nil {
		return err
	}
	owner := fi.Sys().(*syscall.Stat_t)
	mode, groups, others := os.FileMode(0o600), fi.Mode()&0o020 != 0, fi.Mode()&0o002 != 0
	if f.Chown(-1, int(owner.Gid)) != nil {
		// The group that the file keeps is among the directory's others.
		groups = others
	}
	if groups {
		mode |= 0o060
	}
	if others {
		mode |= 0o006
	}
	if mode != 0o600 {
		if err := f.Chmod(mode); err != nil {
			return err
		}
	}
	if int(owner.Uid) == os.Geteuid() {
		return nil
	}
	// Only root may give a file away, and a server that writes here by its group begins files too. A file that its mode
	// shares with nobody would shut the owner out.
	if err := f.Chown(int(owner.Uid), -1); mode == 0o600 || !errors.Is(err, syscall.EPERM) {
		return err
	}
	return nil
}

func (f osFile) lock() error {
	for {
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}
