package file

import (
	"bytes"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"path"
	"slices"
	"strings"
	"syscall"
	"testing"
)

const (
	pageSize = 4096

	rootUser, logsOwner = 0, 1000
)

// simDisk is a disk in memory behind a page cache. It keeps apart what the processes on it see and what is on the disk
// for certain, and a loss of power leaves any of what lies between. Whatever is drawn comes from r.
type simDisk struct {
	r *rand.Rand
	// files holds the names that the processes see, synced those that are on the disk, and renamed what changed since the
	// directory's last sync. Names under .tmp are on no disk, since a journal's open removes them.
	files, synced map[string]*simFile
	renamed       []simRename
	locks         map[string]*simHandle
	// room is how many pages all files may take, with no bound at 0.
	room int
	// listing returns what a list of the directory gives where it held first before and then after.
	listing func(before, after []string) []string

	template *Journal
}

type simRename struct {
	name string
	file *simFile
}

type simFile struct {
	cache, disk        []byte
	owner, ownerOnDisk int
	// writes are those since the last sync, in order.
	writes []simWrite
	// lost holds the pages that could not be written: they are in the cache alone, and the cache takes them for written.
	// failed says that nobody was told yet.
	lost   map[int64]bool
	failed bool
	// copying says that a write stands in the middle of a page.
	copying bool
}

// simWrite is a write of data at at that left a file of size bytes; without data it cut the file to that size.
type simWrite struct {
	at, size int64
	data     []byte
}

// sysCall is a system call about to be made, or, with more set, one half done: a read, a write or a list that another
// process can run in the middle of.
type sysCall struct {
	op, name string
	at, n    int64
	more     bool
}

func newSimDisk(t testing.TB, r *rand.Rand, partMost, zerosMost int64) *simDisk {
	t.Helper()
	j, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	j.partMost, j.zerosMost = partMost, zerosMost
	return (&simDisk{template: j}).fresh(r)
}

func (d *simDisk) fresh(r *rand.Rand) *simDisk {
	n := &simDisk{r: r, template: d.template, files: map[string]*simFile{}, synced: map[string]*simFile{}, locks: map[string]*simHandle{}}
	n.listing = func(before, after []string) []string {
		return slices.DeleteFunc(unite(before, after), func(name string) bool {
			return (!slices.Contains(before, name) || !slices.Contains(after, name)) && r.IntN(2) == 0
		})
	}
	return n
}

func unite(a, b []string) []string {
	l := slices.Concat(a, b)
	slices.Sort(l)
	return slices.Compact(l)
}

// open opens a journal in dir, the disk's root or a directory there, as New does, and has step stand before each of its
// system calls and fail it with what step returns.
func (d *simDisk) open(dir string, step func(sysCall) error) *Journal {
	return d.openAs(logsOwner, dir, step)
}

func (d *simDisk) openAs(user int, dir string, step func(sysCall) error) *Journal {
	if step == nil {
		step = func(sysCall) error { return nil }
	}
	maps.DeleteFunc(d.files, func(name string, _ *simFile) bool { return strings.HasPrefix(name, path.Join(dir, staging)+"/") })
	t := d.template
	return &Journal{
		root: t.root, opened: t.opened, disk: &simView{d, user, dir, step}, partMost: t.partMost, zerosMost: t.zerosMost,
		ready: map[string]bool{"log": true, "t": true, "t/log": true}, logs: map[string]*log{},
	}
}

func (d *simDisk) parts() []string {
	return slices.DeleteFunc(slices.Sorted(maps.Keys(d.files)), func(name string) bool { return !strings.HasPrefix(name, "t/log/") })
}

func (d *simDisk) clone(r *rand.Rand) *simDisk {
	n := d.fresh(r)
	n.room = d.room
	copies := map[*simFile]*simFile{nil: nil}
	again := func(f *simFile) *simFile {
		if copies[f] == nil && f != nil {
			copies[f] = &simFile{bytes.Clone(f.cache), bytes.Clone(f.disk), f.owner, f.ownerOnDisk, slices.Clone(f.writes), maps.Clone(f.lost), f.failed, false}
		}
		return copies[f]
	}
	for name, f := range d.files {
		n.files[name] = again(f)
	}
	for name, f := range d.synced {
		n.synced[name] = again(f)
	}
	for _, c := range d.renamed {
		n.renamed = append(n.renamed, simRename{c.name, again(c.file)})
	}
	return n
}

// cutPower leaves what is on the disk: any of the names that changed since the directory's sync, and of each file any of
// the sectors written since its own.
func (d *simDisk) cutPower() {
	for _, c := range d.renamed {
		if d.r.IntN(2) == 0 {
			c.land(d.synced)
		}
	}
	d.files, d.renamed, d.locks = maps.Clone(d.synced), nil, map[string]*simHandle{}
	for _, name := range slices.Sorted(maps.Keys(d.files)) {
		d.files[name].cutPower(d.r)
	}
}

func (c simRename) land(names map[string]*simFile) {
	if c.file == nil {
		delete(names, c.name)
		return
	}
	names[c.name] = c.file
}

func (f *simFile) cutPower(r *rand.Rand) {
	if len(f.writes) > 0 {
		// Of eight sectors this many are kept, and those as they were after any of the writes.
		kept := []int{0, 1, 4, 7, 8}[r.IntN(5)]
		b := bytes.Clone(f.disk)
		for _, at := range f.unsynced(sectorSize) {
			if r.IntN(8) < kept {
				sector := make([]byte, sectorSize)
				copy(sector, slice(f.disk, at, sectorSize))
				for _, w := range f.writes[:1+r.IntN(len(f.writes))] {
					w.onto(sector, at)
				}
				b = put(b, at, sector)
			}
		}
		size := int64(len(f.disk))
		if n := r.IntN(len(f.writes) + 1); n > 0 {
			size = f.writes[n-1].size
		}
		f.disk = put(b, size, nil)[:size]
	}
	if f.owner != f.ownerOnDisk && r.IntN(2) == 0 {
		f.ownerOnDisk = f.owner
	}
	*f = simFile{cache: bytes.Clone(f.disk), disk: f.disk, owner: f.ownerOnDisk, ownerOnDisk: f.ownerOnDisk}
}

func (f *simFile) unsynced(size int64) []int64 {
	var l []int64
	for _, w := range f.writes {
		for at := w.at / size * size; at < w.at+int64(len(w.data)); at += size {
			l = append(l, at)
		}
	}
	slices.Sort(l)
	return slices.Compact(l)
}

func (w simWrite) onto(b []byte, at int64) {
	if w.data == nil {
		clear(b[min(max(0, w.size-at), int64(len(b))):])
		return
	}
	for i := max(at, w.at); i < min(at+int64(len(b)), w.at+int64(len(w.data))); i++ {
		b[i-at] = w.data[i-w.at]
	}
}

func put(b []byte, at int64, data []byte) []byte {
	if n := at + int64(len(data)) - int64(len(b)); n > 0 {
		b = append(b, make([]byte, n)...)
	}
	copy(b[at:], data)
	return b
}

func slice(b []byte, at, n int64) []byte {
	return b[min(at, int64(len(b))):min(at+n, int64(len(b)))]
}

// writeBack writes the cache to the disk, or, where that fails, any of its pages, and loses the others.
func (f *simFile) writeBack(r *rand.Rand, fails bool) {
	f.disk = put(f.disk, int64(len(f.cache)), nil)[:len(f.cache)]
	for _, at := range f.unsynced(pageSize) {
		if fails && r.IntN(2) == 0 {
			if f.lost == nil {
				f.lost = map[int64]bool{}
			}
			f.lost[at] = true
			continue
		}
		f.disk = put(f.disk, at, slice(f.cache, at, pageSize))
	}
	f.writes = nil
}

func pages(size int) int { return (size + pageSize - 1) / pageSize }

func (d *simDisk) used() int {
	used, seen := 0, map[*simFile]bool{}
	for _, f := range d.files {
		if !seen[f] {
			seen[f] = true
			used += pages(len(f.cache))
		}
	}
	return used
}

type simView struct {
	d    *simDisk
	user int
	root string
	step func(sysCall) error
}

type simHandle struct {
	v    *simView
	name string
	// file is nil for a directory.
	file *simFile
}

func (v *simView) open(name string, flag int) (handle, error) {
	if err := v.step(sysCall{op: "open", name: name}); err != nil {
		return nil, &os.PathError{Op: "openat", Path: name, Err: err}
	}
	full := path.Join(v.root, name)
	f := v.d.files[full]
	switch {
	case flag&os.O_CREATE != 0:
		f = &simFile{owner: v.user, ownerOnDisk: v.user}
		v.d.files[full] = f
	case f == nil && path.Ext(name) == ".log":
		return nil, &os.PathError{Op: "openat", Path: name, Err: syscall.ENOENT}
	case f != nil && v.user != f.owner && v.user != rootUser:
		return nil, &os.PathError{Op: "openat", Path: name, Err: syscall.EACCES}
	}
	return &simHandle{v, full, f}, nil
}

func (v *simView) link(from, to string) error {
	if err := v.step(sysCall{op: "link", name: to}); err != nil {
		return &os.LinkError{Op: "linkat", Old: from, New: to, Err: err}
	}
	from, to = path.Join(v.root, from), path.Join(v.root, to)
	f := v.d.files[from]
	if f == nil {
		return &os.LinkError{Op: "linkat", Old: from, New: to, Err: syscall.ENOENT}
	}
	if v.d.files[to] != nil {
		return &os.LinkError{Op: "linkat", Old: from, New: to, Err: syscall.EEXIST}
	}
	v.d.files[to] = f
	v.d.renamed = append(v.d.renamed, simRename{to, f})
	return nil
}

func (v *simView) remove(name string) error {
	if err := v.step(sysCall{op: "remove", name: name}); err != nil {
		return &os.PathError{Op: "unlinkat", Path: name, Err: err}
	}
	full := path.Join(v.root, name)
	if v.d.files[full] == nil {
		return &os.PathError{Op: "unlinkat", Path: name, Err: syscall.ENOENT}
	}
	delete(v.d.files, full)
	if path.Ext(name) == ".log" {
		v.d.renamed = append(v.d.renamed, simRename{full, nil})
	}
	return nil
}

func (v *simView) named(name string, f handle) (bool, error) {
	if err := v.step(sysCall{op: "stat", name: name}); err != nil {
		return false, &os.PathError{Op: "fstatat", Path: name, Err: err}
	}
	return v.d.files[path.Join(v.root, name)] == f.(*simHandle).file, nil
}

func (h *simHandle) step(op string, at, n int64, more bool) error {
	if err := h.v.step(sysCall{op, h.name, at, n, more}); err != nil {
		return &os.PathError{Op: op, Path: h.name, Err: err}
	}
	return nil
}

// some returns how many of n bytes go before another process may run, which is most often all.
func (h *simHandle) some(n int64) int64 {
	switch h.v.d.r.IntN(6) {
	case 0:
		return 1 + h.v.d.r.Int64N(n)
	case 1:
		return 1 + h.v.d.r.Int64N(min(n, 2*headerSize))
	}
	return n
}

func (h *simHandle) ReadAt(b []byte, at int64) (int, error) {
	for got := 0; got < len(b); {
		if err := h.step("read", at+int64(got), int64(len(b)-got), got > 0); err != nil {
			return got, err
		}
		n := h.some(int64(len(b) - got))
		there := copy(b[got:], slice(h.file.cache, at+int64(got), n))
		if got += there; int64(there) < n {
			return got, io.EOF
		}
	}
	return len(b), nil
}

// WriteAt writes a page at a time or less, and leaves what it wrote where its process ends between two pieces or the
// disk has no more room. The disk takes a page only as it is after a whole copy, or after one that its process's end cut
// short.
func (h *simHandle) WriteAt(b []byte, at int64) (int, error) {
	f, d := h.file, h.v.d
	page := -1
	defer func() { f.copying = false }()
	for wrote := 0; wrote < len(b); {
		from := at + int64(wrote)
		if err := h.step("write", from, int64(len(b)-wrote), wrote > 0); err != nil {
			return wrote, err
		}
		n := h.some(min(pageSize-from%pageSize, int64(len(b)-wrote)))
		size := max(int64(len(f.cache)), from+n)
		if d.room > 0 && d.used()+pages(int(size))-pages(len(f.cache)) > d.room {
			return wrote, &os.PathError{Op: "write", Path: h.name, Err: syscall.ENOSPC}
		}
		f.cache = put(f.cache, from, b[wrote:wrote+int(n)])
		delete(f.lost, from/pageSize*pageSize)
		if page < 0 || page != len(f.writes)-1 {
			page = len(f.writes)
			f.writes = append(f.writes, simWrite{at: from})
		}
		w := &f.writes[page]
		w.size, w.data = size, append(w.data, b[wrote:wrote+int(n)]...)
		wrote += int(n)
		if f.copying = (from+n)%pageSize != 0 && wrote < len(b); !f.copying {
			page = -1
		}
	}
	return len(b), nil
}

func (h *simHandle) Truncate(size int64) error {
	if err := h.step("truncate", size, 0, false); err != nil {
		return err
	}
	h.file.writes = append(h.file.writes, simWrite{size: size})
	h.file.cache = put(h.file.cache, size, nil)[:size]
	return nil
}

func (h *simHandle) size() (int64, error) {
	err := h.step("fstat", 0, 0, false)
	if err != nil {
		return 0, err
	}
	return int64(len(h.file.cache)), nil
}

func (h *simHandle) own(handle) error {
	if h.v.user == logsOwner {
		return nil
	}
	if err := h.step("chown", 0, 0, false); err != nil {
		return err
	}
	if h.v.user != rootUser {
		return &os.PathError{Op: "chown", Path: h.name, Err: syscall.EPERM}
	}
	h.file.owner = logsOwner
	return nil
}

func (h *simHandle) datasync() error { return h.syncAs("datasync") }

// Sync of a directory that fails leaves its names as they were on the disk.
func (h *simHandle) Sync() error {
	err := h.syncAs("sync")
	if err == nil && h.file != nil {
		h.file.ownerOnDisk = h.file.owner
	}
	return err
}

func (h *simHandle) syncAs(op string) error {
	err := h.step(op, 0, 0, false)
	if f := h.file; f != nil {
		if err == nil && f.failed {
			err = &os.PathError{Op: op, Path: h.name, Err: syscall.EIO}
		}
		f.failed = false
		f.writeBack(h.v.d.r, err != nil)
		return err
	}
	if err == nil {
		for _, c := range h.v.d.renamed {
			c.land(h.v.d.synced)
		}
		h.v.d.renamed = nil
	}
	return err
}

func (h *simHandle) Readdirnames(int) ([]string, error) {
	list := func() []string {
		var l []string
		for _, name := range h.v.d.parts() {
			l = append(l, path.Base(name))
		}
		return l
	}
	if err := h.step("list", 0, 0, false); err != nil {
		return nil, err
	}
	before := list()
	if err := h.step("list", 0, 0, true); err != nil {
		return nil, err
	}
	return h.v.d.listing(before, list()), nil
}

func (h *simHandle) lock() error {
	for range 1_000_000 {
		if err := h.step("lock", 0, 0, false); err != nil {
			return err
		}
		if h.v.d.locks[h.name] == nil {
			h.v.d.locks[h.name] = h
			return nil
		}
	}
	panic("the lock on " + h.name + " is never let go")
}

func (h *simHandle) Close() error {
	if h.v.d.locks[h.name] == h {
		_ = h.step("unlock", 0, 0, false)
		delete(h.v.d.locks, h.name)
	}
	return nil
}
