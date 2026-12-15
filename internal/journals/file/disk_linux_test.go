package file

import (
	"errors"
	"os"
	"runtime"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func TestRootWithoutCAP_CHOWNBeginsNoFileOfAnotherUsersLog(t *testing.T) {
	if os.Geteuid() != rootUser {
		t.Skip("only root may give a file away")
	}
	anothers := t.TempDir()
	if err := os.Chown(anothers, logsOwner, logsOwner); err != nil {
		t.Fatal(err)
	}
	d, err := os.Open(anothers)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	staged, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer staged.Close()
	f, err := rootDisk{staged}.open("f", os.O_RDWR|os.O_CREATE)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	dropped, owned := make(chan error, 1), make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
		var caps [2]unix.CapUserData
		err := unix.Capget(&header, &caps[0])
		caps[0].Effective &^= 1 << unix.CAP_CHOWN
		if err == nil {
			err = unix.Capset(&header, &caps[0])
		}
		if dropped <- err; err == nil {
			owned <- f.own(osFile{d})
		}
	}()
	if err := <-dropped; err != nil {
		t.Fatal(err)
	}
	if err := <-owned; !errors.Is(err, syscall.EPERM) {
		t.Errorf("a file of root without CAP_CHOWN answered %v", err)
	}
}
