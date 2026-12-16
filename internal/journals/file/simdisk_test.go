package file

import (
	"bytes"
	"fmt"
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

type simDisk struct {
	r                *rand.Rand
	files, onDisk    map[string]*simFile
	renamedSinceSync []simRename
	locks            map[string]*simHandle
	mostPages        int
	listing          func(before, after []string) []string

	partMost, zerosMost int64
	template            *Journal
}

type simRename struct {
	name string
	file *simFile
}

type simFile struct {
	cache, disk        []byte
	owner, ownerOnDisk int
	writesSinceSync    []simWrite
	pagesOnlyInCache   map[int64]bool
	failureUntold      bool
	pageHalfCopied     bool
	pagesHalfRead      map[int64]int
}

type simWrite struct {
	at, sizeAfter int64
	data          []byte
}

func (w simWrite) isTruncate() bool { return w.data == nil }

type sysCall struct {
	op, name string
	at, n    int64
	halfDone bool
}

func newSimDisk(t testing.TB, r *rand.Rand, partMost, zerosMost int64) *simDisk {
	t.Helper()
	j, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	return (&simDisk{partMost: partMost, zerosMost: zerosMost, template: j}).fresh(r)
}

func (d *simDisk) fresh(r *rand.Rand) *simDisk {
	n := &simDisk{
		r: r, files: map[string]*simFile{}, onDisk: map[string]*simFile{}, locks: map[string]*simHandle{},
		partMost: d.partMost, zerosMost: d.zerosMost, template: d.template,
	}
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

func (d *simDisk) open(root string, before func(sysCall) error) *Journal {
	return d.openAs(logsOwner, root, before)
}

func (d *simDisk) openAs(user int, root string, before func(sysCall) error) *Journal {
	if before == nil {
		before = func(sysCall) error { return nil }
	}
	maps.DeleteFunc(d.files, func(name string, _ *simFile) bool { return strings.HasPrefix(name, path.Join(root, staging)+"/") })
	return &Journal{
		root: d.template.root, opened: d.template.opened, disk: &simView{d, user, root, before}, partMost: d.partMost, zerosMost: d.zerosMost,
		ready: map[string]bool{"log": true, "t": true, "t/log": true}, logs: map[string]*log{},
	}
}

func (d *simDisk) parts() []string {
	return slices.DeleteFunc(slices.Sorted(maps.Keys(d.files)), func(name string) bool { return !strings.HasPrefix(name, "t/log/") })
}

func (d *simDisk) clone(r *rand.Rand) *simDisk {
	n := d.fresh(r)
	n.mostPages = d.mostPages
	copies := map[*simFile]*simFile{nil: nil}
	again := func(f *simFile) *simFile {
		if copies[f] == nil && f != nil {
			c := *f
			c.cache, c.disk = bytes.Clone(f.cache), bytes.Clone(f.disk)
			c.writesSinceSync, c.pagesOnlyInCache, c.pageHalfCopied = slices.Clone(f.writesSinceSync), maps.Clone(f.pagesOnlyInCache), false
			c.pagesHalfRead = nil
			copies[f] = &c
		}
		return copies[f]
	}
	for name, f := range d.files {
		n.files[name] = again(f)
	}
	for name, f := range d.onDisk {
		n.onDisk[name] = again(f)
	}
	for _, c := range d.renamedSinceSync {
		n.renamedSinceSync = append(n.renamedSinceSync, simRename{c.name, again(c.file)})
	}
	return n
}

func (d *simDisk) cutPower() {
	for _, c := range d.renamedSinceSync {
		if d.r.IntN(2) == 0 {
			c.land(d.onDisk)
		}
	}
	d.files, d.renamedSinceSync, d.locks = maps.Clone(d.onDisk), nil, map[string]*simHandle{}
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
	if len(f.writesSinceSync) > 0 {
		keptOfEight := []int{0, 1, 4, 7, 8}[r.IntN(5)]
		b := bytes.Clone(f.disk)
		for _, at := range f.unsynced(sectorSize) {
			if r.IntN(8) < keptOfEight {
				sector := make([]byte, sectorSize)
				copy(sector, slice(f.disk, at, sectorSize))
				for _, w := range f.writesSinceSync[:1+r.IntN(len(f.writesSinceSync))] {
					w.onto(sector, at)
				}
				b = put(b, at, sector)
			}
		}
		size := int64(len(f.disk))
		if n := r.IntN(len(f.writesSinceSync) + 1); n > 0 {
			size = f.writesSinceSync[n-1].sizeAfter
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
	for _, w := range f.writesSinceSync {
		for at := w.at / size * size; at < w.at+int64(len(w.data)); at += size {
			l = append(l, at)
		}
	}
	slices.Sort(l)
	return slices.Compact(l)
}

func (w simWrite) onto(b []byte, at int64) {
	if w.isTruncate() {
		clear(b[min(max(0, w.sizeAfter-at), int64(len(b))):])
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

func (f *simFile) writeBack(r *rand.Rand, fails bool) {
	f.disk = put(f.disk, int64(len(f.cache)), nil)[:len(f.cache)]
	for _, at := range f.unsynced(pageSize) {
		if fails && r.IntN(2) == 0 {
			if f.pagesOnlyInCache == nil {
				f.pagesOnlyInCache = map[int64]bool{}
			}
			f.pagesOnlyInCache[at] = true
			continue
		}
		f.disk = put(f.disk, at, slice(f.cache, at, pageSize))
	}
	f.writesSinceSync = nil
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
	d      *simDisk
	user   int
	root   string
	before func(sysCall) error
}

type simHandle struct {
	v    *simView
	name string
	file *simFile
}

func (h *simHandle) isDirectory() bool { return h.file == nil }

func (v *simView) open(name string, flag int) (handle, error) {
	if err := v.before(sysCall{op: "open", name: name}); err != nil {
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
	if err := v.before(sysCall{op: "link", name: to}); err != nil {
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
	v.d.renamedSinceSync = append(v.d.renamedSinceSync, simRename{to, f})
	return nil
}

func (v *simView) remove(name string) error {
	if err := v.before(sysCall{op: "remove", name: name}); err != nil {
		return &os.PathError{Op: "unlinkat", Path: name, Err: err}
	}
	full := path.Join(v.root, name)
	if v.d.files[full] == nil {
		return &os.PathError{Op: "unlinkat", Path: name, Err: syscall.ENOENT}
	}
	delete(v.d.files, full)
	if path.Ext(name) == ".log" {
		v.d.renamedSinceSync = append(v.d.renamedSinceSync, simRename{full, nil})
	}
	return nil
}

func (v *simView) named(name string, f handle) (bool, error) {
	if err := v.before(sysCall{op: "stat", name: name}); err != nil {
		return false, &os.PathError{Op: "fstatat", Path: name, Err: err}
	}
	return v.d.files[path.Join(v.root, name)] == f.(*simHandle).file, nil
}

func (h *simHandle) before(op string, at, n int64, halfDone bool) error {
	if err := h.v.before(sysCall{op, h.name, at, n, halfDone}); err != nil {
		return &os.PathError{Op: op, Path: h.name, Err: err}
	}
	return nil
}

func (h *simHandle) bytesUntilAnotherRuns(n int64) int64 {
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
		if err := h.beforeRead(at+int64(got), int64(len(b)-got), got > 0); err != nil {
			return got, err
		}
		n := h.bytesUntilAnotherRuns(int64(len(b) - got))
		there := copy(b[got:], slice(h.file.cache, at+int64(got), n))
		if got += there; int64(there) < n {
			return got, io.EOF
		}
	}
	return len(b), nil
}

func (h *simHandle) beforeRead(at, n int64, halfDone bool) error {
	if page := at / pageSize * pageSize; halfDone && at != page {
		f := h.file
		if f.pagesHalfRead == nil {
			f.pagesHalfRead = map[int64]int{}
		}
		f.pagesHalfRead[page]++
		defer func() { f.pagesHalfRead[page]-- }()
	}
	return h.before("read", at, n, halfDone)
}

func (h *simHandle) WriteAt(b []byte, at int64) (int, error) {
	f, d := h.file, h.v.d
	writeOfThisPage := -1
	defer func() { f.pageHalfCopied = false }()
	for wrote := 0; wrote < len(b); {
		from := at + int64(wrote)
		if err := h.before("write", from, int64(len(b)-wrote), wrote > 0); err != nil {
			return wrote, err
		}
		n := h.bytesUntilAnotherRuns(min(pageSize-from%pageSize, int64(len(b)-wrote)))
		size := max(int64(len(f.cache)), from+n)
		if d.mostPages > 0 && d.used()+pages(int(size))-pages(len(f.cache)) > d.mostPages {
			return wrote, &os.PathError{Op: "write", Path: h.name, Err: syscall.ENOSPC}
		}
		f.cache = put(f.cache, from, b[wrote:wrote+int(n)])
		delete(f.pagesOnlyInCache, from/pageSize*pageSize)
		if writeOfThisPage < 0 || writeOfThisPage != len(f.writesSinceSync)-1 {
			writeOfThisPage = len(f.writesSinceSync)
			f.writesSinceSync = append(f.writesSinceSync, simWrite{at: from})
		}
		w := &f.writesSinceSync[writeOfThisPage]
		w.sizeAfter, w.data = size, append(w.data, b[wrote:wrote+int(n)]...)
		wrote += int(n)
		if f.pageHalfCopied = (from+n)%pageSize != 0 && wrote < len(b); !f.pageHalfCopied {
			writeOfThisPage = -1
		}
	}
	return len(b), nil
}

func (h *simHandle) Truncate(size int64) error {
	if err := h.before("truncate", size, 0, false); err != nil {
		return err
	}
	h.file.writesSinceSync = append(h.file.writesSinceSync, simWrite{sizeAfter: size})
	h.file.cache = put(h.file.cache, size, nil)[:size]
	return nil
}

func (h *simHandle) size() (int64, error) {
	err := h.before("fstat", 0, 0, false)
	if err != nil {
		return 0, err
	}
	return int64(len(h.file.cache)), nil
}

func (h *simHandle) own(dir handle) error {
	switch h.v.user {
	case logsOwner:
		return nil
	case rootUser:
		if err := h.before("chown", 0, 0, false); err != nil {
			return err
		}
		h.file.owner = logsOwner
		return nil
	}
	return fmt.Errorf("%s/ belongs to the user %d, and this process runs as %d", dir.(*simHandle).name, logsOwner, h.v.user)
}

func (h *simHandle) datasync() error { return h.syncAs("datasync") }

func (h *simHandle) Sync() error {
	err := h.syncAs("sync")
	if err == nil && !h.isDirectory() {
		h.file.ownerOnDisk = h.file.owner
	}
	return err
}

func (h *simHandle) syncAs(op string) error {
	err := h.before(op, 0, 0, false)
	if h.isDirectory() {
		if err == nil {
			for _, c := range h.v.d.renamedSinceSync {
				c.land(h.v.d.onDisk)
			}
			h.v.d.renamedSinceSync = nil
		}
		return err
	}
	if err == nil && h.file.failureUntold {
		err = &os.PathError{Op: op, Path: h.name, Err: syscall.EIO}
	}
	h.file.failureUntold = false
	h.file.writeBack(h.v.d.r, err != nil)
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
	if err := h.before("list", 0, 0, false); err != nil {
		return nil, err
	}
	before := list()
	if err := h.before("list", 0, 0, true); err != nil {
		return nil, err
	}
	return h.v.d.listing(before, list()), nil
}

func (h *simHandle) lock() error {
	for range 1_000_000 {
		if err := h.before("lock", 0, 0, false); err != nil {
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
		_ = h.before("unlock", 0, 0, false)
		delete(h.v.d.locks, h.name)
	}
	return nil
}
