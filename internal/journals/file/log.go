package file

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"go.kitva.io/kitva/journal"
)

// A log is a directory of files numbered from 1 and read in order, the last of which is the tail. Each has one writer,
// the journal that began it; nothing written is ever changed, and a number is never used twice, so that the last file
// is never removed. docs/decisions/journals.md says what that is for.

const (
	// partMost is the size at which a file of a log is left and the next one begun.
	partMost = 16 << 20
	// zerosLeast and zerosMost bound the zeros laid out ahead of the records: a sync that changes a file's size flushes
	// the disk twice, and one that does not once.
	zerosLeast, zerosMost = 4 << 10, 1 << 20
)

// buffers and zeros are what appends write from: memory of its own for each would stay with the process until the next
// collection of garbage.
var (
	buffers = sync.Pool{New: func() any { return new([]byte) }}
	zeros   [zerosMost]byte
)

// errLock ends a look taken without the lock at what only the lock's holder can judge.
var errLock = errors.New("file: the log must be read under its lock")

// log is what this journal knows of one log. One call at a time has it, for as long as it has the turn.
type log struct {
	turn chan struct{}
	view
}

// view is what the log's files held at the last look.
type view struct {
	dir   string
	parts []*part
	// tail is the last part, open; nil before the first look and in a log with no file.
	tail handle
	at   map[uint64]place
	// trimmed is the highest index a trim named.
	trimmed uint64

	// end is where the certain records of the tail end, and doubt the whole record behind them, if another journal wrote
	// one: its sync may not have happened, or have failed. All before it are on the disk, for a writer writes a record
	// only once the one before it is there.
	end   int64
	doubt *record
	// mine says that this journal began the tail and that no write or sync of it has failed, and laid how far its zeros
	// go.
	mine bool
	laid int64
	// clean says that only zeros were behind the tail's records when they were first read, which a look without the lock
	// goes by, and durable that the directory was synced since the tail was met.
	clean, durable bool
}

// part is a file of a log: how many entries it was given, how many of them live there, and the highest index of all.
type part struct {
	seq, highest  uint64
	entries, live int
}

type place struct {
	part *part
	at   int64
	size uint32
}

func partName(dir string, seq uint64) string { return fmt.Sprintf("%s/%020d.log", dir, seq) }

func damaged(dir string, seq uint64, at int64) error {
	return fmt.Errorf("file: %s is damaged at byte %d", partName(dir, seq), at)
}

func (v *view) last() *part { return v.parts[len(v.parts)-1] }

func (v *view) damaged(at int64) error { return damaged(v.dir, v.last().seq, at) }

// forget leaves the log to be read anew.
func (v *view) forget() {
	if v.tail != nil {
		v.tail.Close()
	}
	*v = view{dir: v.dir, at: map[uint64]place{}}
}

func (v *view) adopt(seq uint64, f handle) {
	if v.tail != nil {
		v.tail.Close()
	}
	v.parts = append(v.parts, &part{seq: seq})
	v.tail, v.end, v.doubt = f, newRecord(kindFile, 0, nil).whole(), nil
	v.mine, v.laid, v.clean, v.durable = false, 0, false, false
}

// count takes the record at the end of what is certain in the tail for certain too. Of an entry it needs the header
// alone.
func (v *view) count(r record) {
	switch r.kind {
	case kindEntry:
		v.drop(r.index)
		p := v.last()
		v.at[r.index] = place{p, v.end, r.size}
		p.entries++
		p.live++
		p.highest = max(p.highest, r.index)
	case kindTrim:
		for _, index := range r.trimmed() {
			v.drop(index)
			v.trimmed = max(v.trimmed, index)
		}
	}
	v.end += r.whole()
}

func (v *view) drop(index uint64) {
	if old, ok := v.at[index]; ok {
		old.part.live--
		delete(v.at, index)
	}
}

// turn runs fn on what this journal knows of the log, for one call at a time. A call has the turn until the sync of
// what it wrote has answered, for a writer writes a record only once the one before it is on the disk.
func (j *Journal) turn(ctx context.Context, name string, fn func(v *view) error) error {
	dir, err := encode(name + "log")
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	l := j.log(dir)
	select {
	case l.turn <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-l.turn }()
	if err := j.check(); err != nil {
		return err
	}
	return fn(&l.view)
}

func (j *Journal) log(dir string) *log {
	j.mu.Lock()
	defer j.mu.Unlock()
	l := j.logs[dir]
	if l == nil {
		l = &log{turn: make(chan struct{}, 1), view: view{dir: dir, at: map[uint64]place{}}}
		j.logs[dir] = l
	}
	return l
}

// look brings v up to what the log's files hold. Without the lock it answers errLock where only its holder can tell what
// is there.
func (j *Journal) look(v *view, locked bool) error {
	listed := uint64(0)
	for {
		if v.tail == nil {
			if found, err := j.oldest(v, locked); err != nil || !found {
				return err
			}
		}
		ended, err := j.readOn(v, locked)
		if err != nil {
			return err
		}
		if !ended {
			continue
		}
		if listed > v.last().seq {
			return fmt.Errorf("file: %s misses the file behind %s", v.dir, partName(v.dir, v.last().seq))
		}
		if v.durable {
			return nil
		}
		seqs, err := j.list(v.dir)
		if err != nil {
			return err
		}
		if n := len(seqs); n > 0 && seqs[n-1] > v.last().seq {
			listed = seqs[n-1]
			continue
		}
		err = j.sync(v.dir)
		v.durable = err == nil
		return err
	}
}

// readOn reads what is new in the tail, or moves on to the file behind it, and reports whether the log ended there.
// Files are removed oldest first and never the last, so a tail that still has its name after no file was found behind it
// was the last.
func (j *Journal) readOn(v *view, locked bool) (ended bool, err error) {
	if found, err := j.next(v); err != nil || found {
		return false, err
	}
	if err := v.readTail(locked); err != nil {
		return false, err
	}
	ended, err = j.disk.named(partName(v.dir, v.last().seq), v.tail)
	if err == nil && !ended {
		v.forget()
	}
	return ended, err
}

// list returns the numbers of the log's files in order. It is not of one moment: a file begun or removed meanwhile may
// be in it or not, and XFS was seen to give later names without earlier ones.
func (j *Journal) list(dir string) ([]uint64, error) {
	d, err := j.disk.open(dir, os.O_RDONLY)
	if errors.Is(err, syscall.ENOENT) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer d.Close()
	names, err := d.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	var seqs []uint64
	for _, name := range names {
		seq, err := strconv.ParseUint(strings.TrimSuffix(name, ".log"), 10, 64)
		if err == nil && partName(dir, seq) == dir+"/"+name {
			seqs = append(seqs, seq)
		}
	}
	slices.Sort(seqs)
	return seqs, nil
}

// oldest opens the log's first file. The lowest number listed is the first one only if the file before it is absent
// after this one was opened, since the files are removed in order.
func (j *Journal) oldest(v *view, locked bool) (found bool, err error) {
	for {
		seqs, err := j.list(v.dir)
		if err != nil {
			return false, err
		}
		if len(seqs) == 0 {
			if !locked {
				// The list may miss a file begun while it was taken, and under the lock none is.
				return false, errLock
			}
			return false, nil
		}
		f, _, err := j.openPart(v.dir, seqs[0])
		if errors.Is(err, syscall.ENOENT) {
			continue
		}
		if err != nil {
			return false, err
		}
		if seqs[0] > 1 {
			before, _, err := j.openPart(v.dir, seqs[0]-1)
			if !errors.Is(err, syscall.ENOENT) {
				f.Close()
				if err != nil {
					return false, err
				}
				before.Close()
				continue
			}
		}
		v.adopt(seqs[0], f)
		return true, nil
	}
}

// next moves on to the file behind the tail, if there is one, whose first record says where the tail ends. The one
// record this journal may have counted past that place is the tail's last, and the next file begins with it.
func (j *Journal) next(v *view) (found bool, err error) {
	seq := v.last().seq + 1
	f, before, err := j.openPart(v.dir, seq)
	if errors.Is(err, syscall.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := v.readTo(before); err != nil {
		f.Close()
		return false, err
	}
	v.adopt(seq, f)
	return true, nil
}

// openPart opens a file of the log and returns where the file before it ends. A file has its name only once it is
// whole.
func (j *Journal) openPart(dir string, seq uint64) (f handle, before int64, err error) {
	f, err = j.disk.open(partName(dir, seq), os.O_RDONLY)
	if err != nil {
		return nil, 0, err
	}
	b, err := readAt(f, 0, headerSize)
	if err == nil {
		if h, ok := parse(b, seq, 0); ok && h.kind == kindFile {
			return f, int64(h.index), nil
		}
		err = damaged(dir, seq, 0)
	}
	f.Close()
	return nil, 0, err
}

// readTo counts the tail's records up to end, where the next file says that they end.
func (v *view) readTo(end int64) error {
	for v.end < end {
		h, ok, err := v.headerAt(v.end)
		if err != nil {
			return err
		}
		if !ok || v.end+h.whole() > end {
			return v.damaged(v.end)
		}
		if err := v.read(h); err != nil {
			return err
		}
	}
	return nil
}

// readTail counts the records of a tail that has no next file, but for the last one, which it leaves in doubt.
func (v *view) readTail(locked bool) error {
	if v.mine {
		return nil
	}
	v.doubt = nil
	for {
		h, ok, err := v.headerAt(v.end)
		if err != nil {
			return err
		}
		if !ok {
			return v.judge(v.end, locked)
		}
		_, followed, err := v.headerAt(v.end + h.whole())
		if err != nil {
			return err
		}
		if !followed {
			return v.readLast(h, locked)
		}
		if err := v.read(h); err != nil {
			return err
		}
	}
}

// read counts the record whose header h stands at the end of what is certain.
func (v *view) read(h header) error {
	r := record{header: h}
	if h.kind == kindTrim {
		body, err := readAt(v.tail, v.end+headerSize, int64(h.size))
		if err != nil {
			return err
		}
		if !h.holds(body) {
			return v.damaged(v.end)
		}
		r.body = body
	}
	v.count(r)
	return nil
}

func (v *view) readLast(h header, locked bool) error {
	b, err := readAt(v.tail, v.end, h.whole())
	if err != nil {
		return err
	}
	if !h.complete(b, v.end) || !h.holds(b[headerSize:headerSize+int64(h.size)]) {
		return v.judge(v.end, locked)
	}
	if err := v.judge(v.end+h.whole(), locked); err != nil {
		return err
	}
	v.doubt = &record{h, b[headerSize : headerSize+int64(h.size)]}
	return nil
}

func (v *view) headerAt(at int64) (h header, ok bool, err error) {
	b, err := readAt(v.tail, at, headerSize)
	if err != nil {
		return header{}, false, err
	}
	h, ok = parse(b, v.last().seq, at)
	if ok && !h.isEntryOrTrim() {
		return header{}, false, v.damaged(at)
	}
	return h, ok, nil
}

// judge tells, of what the tail holds from at on, behind its last whole record, the rest of a write that died, which is
// nothing, from damage. Only the lock's holder can tell either from a write on its way, and it reads all of it each
// time, since the file it may begin ends the log there.
func (v *view) judge(at int64, locked bool) error {
	if v.clean && !locked {
		b, err := readAt(v.tail, at, headerSize)
		if err != nil || zero(b) {
			return err
		}
	}
	size, err := v.tail.size()
	if err != nil {
		return err
	}
	b, err := readAt(v.tail, at, max(0, size-at))
	if err != nil {
		return err
	}
	switch {
	case zero(b):
		v.clean = true
		return nil
	case !locked:
		return errLock
	case !cutShort(b, v.last().seq, at):
		return v.damaged(at)
	}
	return nil
}

func readAt(f handle, at, n int64) ([]byte, error) {
	b := make([]byte, n)
	got, err := f.ReadAt(b, at)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return b[:got], err
}

// change looks at the log under its lock, writes the records plan asks for, and returns once they are on the disk.
// With settle the record in doubt is written again even where there are no others, so that what plan answers from it is
// certain.
func (j *Journal) change(v *view, missing error, plan func() (records []record, settle bool, err error)) error {
	if v.tail == nil {
		// The first look reads the whole log, and nobody else has to wait for that.
		if err := j.look(v, false); err != nil && !errors.Is(err, errLock) {
			return err
		}
	}
	unsynced := false
	var records []record
	err := j.locked(v.dir, missing, func(dir handle) error {
		if err := j.look(v, true); err != nil {
			return err
		}
		var settle bool
		var err error
		if records, settle, err = plan(); err != nil || len(records) == 0 && !settle {
			return err
		}
		if unsynced, err = v.write(records, j.partMost, j.zerosMost); unsynced || err != nil {
			return err
		}
		return j.begin(v, dir, records)
	})
	if err != nil || !unsynced {
		return err
	}
	if err := v.tail.datasync(); err != nil {
		v.mine = false
		return err
	}
	v.count(records[0])
	return nil
}

// write writes a record to the tail's end, where the tail is this journal's own and has room for it, and then zeros
// ahead of the next ones, as many as the file holds, where none are left. The sync of both is the caller's.
func (v *view) write(records []record, partMost, zerosMost int64) (wrote bool, err error) {
	if !v.mine || len(records) != 1 {
		return false, nil
	}
	to := v.end + records[0].whole()
	if to > partMost {
		return false, nil
	}
	b := buffers.Get().(*[]byte)
	*b = records[0].appendTo((*b)[:0], v.last().seq, v.end)
	_, err = v.tail.WriteAt(*b, v.end)
	buffers.Put(b)
	if err == nil && to > v.laid {
		v.laid = to + min(max(to, zerosLeast), zerosMost)
		_, err = v.tail.WriteAt(zeros[:v.laid-to], to)
	}
	if err != nil {
		v.mine = false
		// On ext4 a write that fails keeps all the room that was left, and no one has answered from what is cut. A cut
		// that fails leaves an append that is not known.
		_ = v.tail.Truncate(v.end)
		return false, err
	}
	return true, nil
}

// begin begins the next file, which holds the record in doubt, so that it is certain, and then records. It has its name
// only once all of that is on the disk, and nothing is answered from it before its name is.
func (j *Journal) begin(v *view, dir handle, records []record) error {
	if v.doubt != nil {
		records = append([]record{*v.doubt}, records...)
	}
	seq := uint64(1)
	if v.tail != nil {
		seq = v.last().seq + 1
	}
	b := newRecord(kindFile, uint64(v.end), nil).appendTo(nil, seq, 0)
	for _, r := range records {
		b = r.appendTo(b, seq, int64(len(b)))
	}
	f, err := j.linkPart(dir, partName(v.dir, seq), b)
	if err != nil {
		return err
	}
	if err := j.fsync(dir); err != nil {
		f.Close()
		return err
	}
	v.adopt(seq, f)
	for _, r := range records {
		v.count(r)
	}
	v.mine, v.laid, v.clean, v.durable = true, int64(len(b)), true, true
	return nil
}

func (j *Journal) linkPart(dir handle, name string, b []byte) (handle, error) {
	staged, err := j.stage(b, dir)
	if err == nil {
		err = j.disk.link(staged, name)
		if rerr := j.disk.remove(staged); err == nil && !errors.Is(rerr, syscall.ENOENT) {
			err = rerr
		}
	}
	if err != nil {
		return nil, fmt.Errorf("file: %s was not begun: %w", name, withoutName(err))
	}
	return j.disk.open(name, os.O_RDWR)
}

// withoutName leaves out of err the name of a staged file, which says nothing.
func withoutName(err error) error {
	var path *fs.PathError
	var link *os.LinkError
	switch {
	case errors.As(err, &path):
		return path.Err
	case errors.As(err, &link):
		return link.Err
	}
	return err
}

func (j *Journal) load(v *view, p place) ([]byte, error) {
	f := v.tail
	if p.part != v.last() {
		var err error
		if f, err = j.disk.open(partName(v.dir, p.part.seq), os.O_RDONLY); err != nil {
			return nil, err
		}
		defer f.Close()
	}
	b, err := readAt(f, p.at, headerSize+int64(p.size))
	if err != nil {
		return nil, err
	}
	if h, ok := parse(b, p.part.seq, p.at); !ok || !h.holds(b[headerSize:]) {
		return nil, damaged(v.dir, p.part.seq, p.at)
	}
	return b[headerSize:], nil
}

func (j *Journal) Append(ctx context.Context, name string, index uint64, data []byte) error {
	return j.turn(ctx, name, func(v *view) error {
		if err := j.prepare(v.dir); err != nil {
			return err
		}
		refused := false
		err := j.change(v, errors.New("file: the log's directory is gone"), func() ([]record, bool, error) {
			_, refused = v.at[index]
			if v.doubt.about(index) {
				refused = v.doubt.kind == kindEntry
			}
			if refused {
				return nil, v.doubt.about(index), nil
			}
			return []record{newRecord(kindEntry, index, data)}, false, nil
		})
		if err == nil && refused {
			return journal.ErrRefused
		}
		return err
	})
}

func (j *Journal) Read(ctx context.Context, name string, index uint64) (data []byte, err error) {
	err = j.turn(ctx, name, func(v *view) error {
		for {
			err := j.look(v, false)
			if errors.Is(err, errLock) || err == nil && v.doubt.about(index) {
				err = j.change(v, journal.ErrNotFound, func() ([]record, bool, error) { return nil, v.doubt.about(index), nil })
			}
			if err != nil {
				return err
			}
			at, ok := v.at[index]
			if !ok {
				return cmp.Or(j.inPlace(), journal.ErrNotFound)
			}
			if data, err = j.load(v, at); !errors.Is(err, syscall.ENOENT) {
				return err
			}
			// The entry was moved or trimmed since the look, and its file removed.
			v.forget()
		}
	})
	return data, err
}

// Trim writes a record that names the entries, and then removes the files that it has gone past. The turn is given up
// between two removals.
func (j *Journal) Trim(ctx context.Context, name string, indexes ...uint64) error {
	through := uint64(0)
	err := j.turn(ctx, name, func(v *view) error {
		absent := false
		err := j.change(v, nil, func() ([]record, bool, error) {
			var live []uint64
			settle := false
			for _, index := range indexes {
				_, ok := v.at[index]
				if v.doubt.about(index) {
					ok, settle = v.doubt.kind == kindEntry, true
				}
				if ok {
					live = append(live, index)
				} else {
					absent = true
				}
			}
			if len(live) == 0 {
				return nil, settle, nil
			}
			return []record{newTrim(live)}, settle, nil
		})
		if err == nil && (absent || v.tail == nil) {
			err = j.inPlace()
		}
		if err == nil && v.tail != nil {
			through, err = j.empty(v)
		}
		return err
	})
	for more := through > 0; more && err == nil; {
		err = j.turn(ctx, name, func(v *view) (err error) {
			more, err = j.removeOldest(v, through)
			return err
		})
	}
	return err
}

// passed returns the number up to which a trim has gone past the files, 0 where they hold nothing to give back, and
// whether entries live there that the trims left out.
func (v *view) passed() (through uint64, live bool) {
	dead := false
	for _, p := range v.parts[:len(v.parts)-1] {
		if p.live > 0 && p.highest > v.trimmed {
			break
		}
		through, live = p.seq, live || p.live > 0
		dead = dead || p.entries == 0 || p.live < p.entries
	}
	if !dead {
		return 0, false
	}
	return through, live
}

// empty returns the number up to which the files can go, after it has written what still lives there once more, all of
// it in one new file.
func (j *Journal) empty(v *view) (through uint64, err error) {
	through, live := v.passed()
	if !live {
		return through, nil
	}
	return through, j.change(v, nil, func() ([]record, bool, error) {
		var left []uint64
		settle := false
		for index, at := range v.at {
			switch {
			case at.part.seq > through:
			case v.doubt.about(index):
				settle = true
			default:
				left = append(left, index)
			}
		}
		slices.Sort(left)
		var records []record
		for _, index := range left {
			body, err := j.load(v, v.at[index])
			if err != nil {
				return nil, false, err
			}
			records = append(records, newRecord(kindEntry, index, body))
		}
		return records, settle, nil
	})
}

// removeOldest removes the log's first file if its number is through at most. The removal is durable before the next
// one, so that no trim goes before the entries it names.
func (j *Journal) removeOldest(v *view, through uint64) (bool, error) {
	if len(v.parts) < 2 || v.parts[0].seq > through {
		return false, nil
	}
	if err := j.disk.remove(partName(v.dir, v.parts[0].seq)); err != nil && !errors.Is(err, syscall.ENOENT) {
		return false, err
	}
	if err := j.sync(v.dir); err != nil {
		return false, err
	}
	v.parts = v.parts[1:]
	return true, nil
}
