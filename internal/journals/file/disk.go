package file

import (
	"errors"
	"fmt"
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
	// own leaves the file as it is where this process's user owns dir, gives it to dir's owner and group where the
	// process is root, and refuses any other process. In a user namespace that does not map dir's owner or group, the
	// overflow user or group stands in its place: root there gives the file to it, and a process of the overflow user
	// passes for the owner, where the namespace maps it, and root's call fails only where the namespace maps neither.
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
	d := dir.(osFile)
	fi, err := d.Stat()
	if err != nil {
		return err
	}
	its, user := fi.Sys().(*syscall.Stat_t), os.Geteuid()
	owner := int(its.Uid)
	switch user {
	case owner:
		return nil
	case 0:
		return f.Chown(owner, int(its.Gid))
	}
	return notTheOwner(d.Name(), owner, user)
}

func notTheOwner(dir string, owner, user int) error {
	return fmt.Errorf("%s/ belongs to the user %d, and this process runs as %d: run Kitva as %d, or after a change of user run chown -R %d on the journal's directory", dir, owner, user, owner, user)
}

func (f osFile) lock() error {
	for {
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}
