package file

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"

	"go.kitva.io/kitva/journal"
)

func appends(t *testing.T, j *Journal, index uint64, value string) {
	t.Helper()
	if err := j.Append(t.Context(), "t/", index, []byte(value)); err != nil {
		t.Fatalf("an append of %d answered %v", index, err)
	}
}

func trims(t *testing.T, j *Journal, indexes ...uint64) {
	t.Helper()
	if err := j.Trim(t.Context(), "t/", indexes...); err != nil {
		t.Fatalf("a trim of %v answered %v", indexes, err)
	}
}

func newDisk(t *testing.T) *simDisk {
	return newSimDisk(t, rand.New(rand.NewPCG(1, 1)), partMost, zerosMost)
}

func TestWhatAFileLostOrHasWrongIsDamageAndARecordCutShortIsNone(t *testing.T) {
	value := func(size int) string { return strings.Repeat("x", size) }
	zeros := value(100) + strings.Repeat("\x00", 2*sectorSize) + value(100)
	// Where the records of the one file stand, in order: the entries 1 to 3, a trim of 1 and the entries 4 to 7.
	const first, second, third, trim, fourth, fifth, sixth, seventh, end = 64, 512, 1024, 1536, 1600, 2048, 3584, 4096, 4608
	one := func(t *testing.T, d *simDisk) *Journal {
		j := d.open("", nil)
		for i, size := range []int{400, 450, 450} {
			appends(t, j, uint64(i+1), value(size))
		}
		trims(t, j, 1)
		for i, size := range []int{400, 1480, 450, 450} {
			appends(t, j, uint64(i+4), value(size))
		}
		return j
	}
	// Three files, the second of which begins with the entry 3 again and the third with the entry 4.
	three := func(t *testing.T, d *simDisk) *Journal {
		a, b := d.open("", nil), d.open("", nil)
		for i, size := range []int{400, 450, 450} {
			appends(t, a, uint64(i+1), value(size))
		}
		appends(t, b, 4, value(450))
		appends(t, a, 5, value(450))
		return a
	}
	flip := func(at int) func(b []byte) []byte {
		return func(b []byte) []byte {
			b[at] ^= 4
			return b
		}
	}
	clearing := func(from, to int) func(b []byte) []byte {
		return func(b []byte) []byte {
			clear(b[from:to])
			return b
		}
	}
	const every = -1
	for _, c := range []struct {
		name string
		log  func(t *testing.T, d *simDisk) *Journal
		then func(t *testing.T, j *Journal)
		hurt func(b []byte) []byte
		// part is the file hurt, the first where it is 0.
		part uint64
		// fails is the entry whose read fails, or every call on the log, with says in the error, and lost the entry that
		// reads as one never written.
		fails int
		says  string
		lost  uint64
	}{
		{name: "a byte of the first record", log: one, hurt: flip(8), fails: every, says: "1.log is damaged at byte 0"},
		{name: "a byte of a header", log: one, hurt: flip(third + 8), fails: every, says: "1.log is damaged at byte 1024"},
		{name: "a byte of a header's sum", log: one, hurt: flip(third), fails: every, says: "1.log is damaged at byte 1024"},
		{name: "a byte of a trim", log: one, hurt: flip(trim + headerSize), fails: every, says: "1.log is damaged at byte 1536"},
		{name: "a byte of a trim that is the last record", log: one, hurt: flip(end + headerSize), fails: every, says: "1.log is damaged at byte 4608",
			then: func(t *testing.T, j *Journal) { trims(t, j, 2) }},
		{name: "a byte of an entry with others behind it", log: one, hurt: flip(third + 100), fails: 3, says: "1.log is damaged at byte 1024"},
		{name: "a byte of the last entry", log: one, hurt: flip(seventh + 100), fails: every, says: "1.log is damaged at byte 4096"},
		{name: "a byte of the last entry, which holds sectors of zeros", log: one, hurt: flip(end + headerSize + 100 + 2*sectorSize + 50), fails: every, says: "1.log is damaged at byte 4608",
			then: func(t *testing.T, j *Journal) { appends(t, j, 8, zeros) }},
		{name: "the last byte of the last header", log: one, hurt: clearing(seventh+headerSize-1, seventh+headerSize), fails: every, says: "1.log is damaged at byte 4096"},
		{name: "the last byte of the last record, whose sums are right", log: one, hurt: clearing(end-1, end)},
		{name: "a sector of zeros where a record begins, and records behind it", log: one, hurt: clearing(second, third), fails: every, says: "1.log is damaged at byte 512"},
		{name: "a record without a sector, a lost one, and a whole one behind them", log: one, fails: every, says: "1.log is damaged at byte 2048",
			hurt: func(b []byte) []byte {
				return clearing(sixth, seventh)(clearing(fifth+sectorSize, fifth+2*sectorSize)(b))
			}},
		{name: "a record where another belongs", log: one, fails: every, says: "1.log is damaged at byte 512",
			hurt: func(b []byte) []byte { copy(b[second:third], b[third:trim]); return b }},
		{name: "a record of a kind that is not known", log: one, fails: every, says: "1.log is damaged at byte 4096",
			hurt: func(b []byte) []byte {
				copy(b[seventh:], newRecord(kindTrim+1, 7, make([]byte, 450)).appendTo(nil, 1, seventh))
				return b
			}},
		{name: "a file cut short before the next one", log: three, hurt: func(b []byte) []byte { return b[:second] }, fails: every, says: "1.log is damaged at byte 512"},
		{name: "a file that is gone", log: three, part: 2, hurt: func([]byte) []byte { return nil }, fails: every, says: "t/log misses the file behind t/log/00000000000000000001.log"},
		{name: "a file that holds what another does", log: three, part: 2, fails: every, says: "2.log is damaged at byte 0",
			hurt: func([]byte) []byte { return newRecord(kindFile, third, nil).appendTo(nil, 3, 0) }},

		{name: "the last record cut in its header", log: one, hurt: clearing(seventh+10, end), lost: 7},
		{name: "the last record cut in its header, at the file's end", log: one, hurt: func(b []byte) []byte { return b[:seventh+10] }, lost: 7},
		{name: "the last record cut in its body", log: one, hurt: clearing(seventh+200, end), lost: 7},
		{name: "the last record cut in its body, at the file's end", log: one, hurt: func(b []byte) []byte { return b[:seventh+200] }, lost: 7},
		{name: "the last record without its last byte", log: one, hurt: func(b []byte) []byte { b[end-2], b[end-1] = 0, 0; return b }},
		{name: "the last record without one of its sectors", log: one, hurt: clearing(end+sectorSize, end+2*sectorSize), lost: 8,
			then: func(t *testing.T, j *Journal) { appends(t, j, 8, value(1480)) }},
		{name: "the last record without the sector of its header", log: one, hurt: clearing(end, end+sectorSize), lost: 8,
			then: func(t *testing.T, j *Journal) { appends(t, j, 8, value(1480)) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := newDisk(t)
			if j := c.log(t, d); c.then != nil {
				c.then(t, j)
			}
			name := partName("t/log", max(1, c.part))
			f := d.files[name]
			if f.cache = c.hurt(f.cache); f.cache == nil {
				delete(d.files, name)
			}
			j := d.open("", nil)
			said := func(what string, err error) {
				t.Helper()
				if err == nil || errors.Is(err, journal.ErrNotFound) || errors.Is(err, journal.ErrRefused) || !strings.Contains(err.Error(), c.says) {
					t.Errorf("%s answered %v, not %q", what, err, c.says)
				}
			}
			for index := uint64(2); index <= 5; index++ {
				data, err := j.Read(t.Context(), "t/", index)
				switch {
				case c.fails == every || c.fails == int(index):
					said(fmt.Sprint("a read of ", index), err)
				case err != nil || strings.Trim(string(data), "x") != "":
					t.Errorf("a read of %d answered %d bytes, %v", index, len(data), err)
				}
			}
			appended, trimmed := j.Append(t.Context(), "t/", 9, []byte("9")), j.Trim(t.Context(), "t/", 2)
			if c.fails == every {
				said("an append", appended)
				said("a trim", trimmed)
			} else if appended != nil || trimmed != nil {
				t.Errorf("an append answered %v and a trim %v", appended, trimmed)
			}
			if c.lost == 0 {
				return
			}
			if _, err := j.Read(t.Context(), "t/", c.lost); !errors.Is(err, journal.ErrNotFound) {
				t.Errorf("a read of the entry cut short answered %v", err)
			}
			appends(t, j, c.lost, "again")
			if data, err := d.open("", nil).Read(t.Context(), "t/", c.lost); string(data) != "again" {
				t.Errorf("a read of the entry appended again answered %.20q, %v", data, err)
			}
		})
	}
}

// Of the first files of a log these are the first places where the sum of a header of zeros is 0.
func TestZerosAreNoHeaderWhereTheirSumIsRight(t *testing.T) {
	zeros := make([]byte, headerSize)
	for seq, at := range map[uint64]int64{68940: 10710720, 72957: 11550656} {
		if sum := headerSum(zeros, seq, at); sum != 0 {
			t.Errorf("the sum at byte %d of the file %d is %x", at, seq, sum)
		}
		if h, ok := parse(zeros, seq, at); ok {
			t.Errorf("at byte %d of the file %d zeros were read as %+v", at, seq, h)
		}
	}
}

func TestTheEntriesThatTrimsLeaveOutMoveOnSoThatOldFilesGo(t *testing.T) {
	d := newSimDisk(t, rand.New(rand.NewPCG(1, 1)), 8<<10, 2<<10)
	j := d.open("", nil)
	const last = 200
	left := func(index uint64) bool { return index%40 == 1 || index > last-10 }
	for index := uint64(1); index <= last; index++ {
		appends(t, j, index, fmt.Sprint(index)+strings.Repeat("x", 1000))
		if index%10 != 0 || index == last {
			continue
		}
		var trim []uint64
		for n := index - 9; n <= index; n++ {
			if !left(n) {
				trim = append(trim, n)
			}
		}
		trims(t, j, trim...)
	}
	if parts := d.parts(); len(parts) > 5 {
		t.Errorf("with 15 entries left, 10 of them the last ones, the log keeps the files %v", parts)
	}
	got := holds(t, d.open("", nil), last)
	for index := uint64(1); index <= last; index++ {
		if _, ok := got[index]; ok != left(index) || ok && !strings.HasPrefix(got[index], fmt.Sprint(index, "x")) {
			t.Errorf("the entry %d is there: %v, %.5q", index, ok, got[index])
		}
	}
}

func TestATrimThatWouldMoveADamagedEntryFailsAndKeepsItsFile(t *testing.T) {
	d := newSimDisk(t, rand.New(rand.NewPCG(1, 1)), 4<<10, 1<<10)
	j := d.open("", nil)
	for index := range uint64(5) {
		appends(t, j, index+1, strings.Repeat("x", 1000))
	}
	d.files[partName("t/log", 1)].cache[500] ^= 1
	if err := j.Trim(t.Context(), "t/", 2, 3, 4); err == nil || !strings.Contains(err.Error(), "1.log is damaged at byte 64") {
		t.Errorf("the trim answered %v", err)
	}
	if parts := d.parts(); parts[0] != partName("t/log", 1) {
		t.Errorf("the log's files are %v", parts)
	}
}

func TestAnEmptyListIsBelievedOnlyUnderTheLock(t *testing.T) {
	d := newDisk(t)
	appends(t, d.open("", nil), 1, "1")
	lists, listing := 0, d.listing
	d.listing = func(before, after []string) []string {
		if lists++; len(d.locks) == 0 {
			return nil
		}
		return listing(before, after)
	}
	if data, err := d.open("", nil).Read(t.Context(), "t/", 1); string(data) != "1" || lists < 2 {
		t.Errorf("a read answered %q, %v, after %d lists", data, err, lists)
	}
}

// XFS was seen to give such a list: the process that took it was stopped in the middle, while the log was begun.
func TestAListWithLaterFilesAndWithoutTheFirstIsNotBelieved(t *testing.T) {
	d := newDisk(t)
	a, b := d.open("", nil), d.open("", nil)
	begun := false
	late := d.open("", func(call sysCall) error {
		if call.op == "list" && call.more && !begun {
			begun = true
			for index := uint64(1); index <= 6; index += 2 {
				appends(t, a, index, fmt.Sprint(index))
				appends(t, b, index+1, fmt.Sprint(index+1))
			}
		}
		return nil
	})
	listing := d.listing
	d.listing = func(before, after []string) []string {
		if len(before) == 0 && len(after) > 3 {
			return after[3:]
		}
		return listing(before, after)
	}
	if data, err := late.Read(t.Context(), "t/", 1); string(data) != "1" {
		t.Errorf("a read of the first entry answered %q, %v", data, err)
	}
	if err := late.Append(t.Context(), "t/", 1, []byte("another")); !errors.Is(err, journal.ErrRefused) {
		t.Errorf("a second append at 1 answered %v", err)
	}
}

func TestWhatWasAnsweredBesideAWriterOutlivesThePower(t *testing.T) {
	const value = "what the writer appends"
	read := func(index uint64, want string) func(*testing.T, *Journal) {
		return func(t *testing.T, j *Journal) {
			t.Helper()
			data, err := j.Read(t.Context(), "t/", index)
			if want == "" && !errors.Is(err, journal.ErrNotFound) || want != "" && err != nil || string(data) != want {
				t.Fatalf("a read of %d answered %.30q, %v, not %.30q", index, data, err, want)
			}
		}
	}
	appending := func(t *testing.T, j *Journal) error { return j.Append(t.Context(), "t/", 9, []byte(value)) }
	trimming := func(indexes ...uint64) func(*testing.T, *Journal) error {
		return func(t *testing.T, j *Journal) error { return j.Trim(t.Context(), "t/", indexes...) }
	}
	old := strings.Repeat("x", 1500)
	for _, c := range []struct {
		name   string
		writer func(t *testing.T, j *Journal) error
		// sync is the writer's sync, counted from 1, before which the others answer.
		sync   int
		others func(t *testing.T, d *simDisk)
		after  func(t *testing.T, j *Journal)
	}{
		{"a read of an entry", appending, 1, func(t *testing.T, d *simDisk) { read(9, value)(t, d.open("", nil)) }, read(9, value)},
		{"a refused append", appending, 1, func(t *testing.T, d *simDisk) {
			if err := d.open("", nil).Append(t.Context(), "t/", 9, nil); !errors.Is(err, journal.ErrRefused) {
				t.Fatalf("an append at an index that is taken answered %v", err)
			}
		}, read(9, value)},
		{"a read of an entry that is trimmed", trimming(8), 1, func(t *testing.T, d *simDisk) { read(8, "")(t, d.open("", nil)) }, read(8, "")},
		{"a trim of an entry that is trimmed", trimming(8), 1, func(t *testing.T, d *simDisk) { trims(t, d.open("", nil), 8) }, read(8, "")},
		{"a removal of the file whose last entry moves", trimming(2, 3, 4, 5, 6, 7), 2,
			func(t *testing.T, d *simDisk) {
				trims(t, d.open("", nil), 2, 3, 4, 5, 6, 7)
				parts := d.parts()
				if n := strings.Count(string(d.files[parts[len(parts)-1]].cache), old); n != 1 {
					t.Fatalf("the entry that moved stands %d times in the new file", n)
				}
			}, read(1, old)},
		{"a read of an entry that a third process carries", appending, 1, func(t *testing.T, d *simDisk) {
			third := d.open("", func(call sysCall) error {
				if call.op == "sync" && call.name == "t/log" {
					read(9, value)(t, d.open("", nil))
					return syscall.EIO
				}
				return nil
			})
			_ = third.Append(t.Context(), "t/", 10, []byte("10"))
		}, read(9, value)},
	} {
		t.Run(c.name, func(t *testing.T) {
			template := newSimDisk(t, nil, 12<<10, 2<<10)
			for seed := range uint64(40) {
				d := template.fresh(rand.New(rand.NewPCG(seed, 1)))
				var after *simDisk
				syncs, counting := 0, false
				writer := d.open("", func(call sysCall) error {
					if call.op != "datasync" || !counting {
						return nil
					}
					if syncs++; syncs == c.sync {
						c.others(t, d)
						after = d.clone(d.r)
						after.cutPower()
					}
					return nil
				})
				for index := uint64(1); index <= 8; index++ {
					appends(t, writer, index, old)
				}
				counting = true
				_ = c.writer(t, writer)
				if after == nil {
					t.Fatalf("the writer synced %d times", syncs)
				}
				c.after(t, after.open("", nil))
			}
		})
	}
}

func TestALogIsOneThroughEitherRootOfItsDirectory(t *testing.T) {
	d := newDisk(t)
	above, below := d.open("", nil), d.open("t", nil)
	appends(t, above, 1, "1")
	if err := below.Append(t.Context(), "", 1, []byte("another")); !errors.Is(err, journal.ErrRefused) {
		t.Errorf("an append through the other root at an index that is taken answered %v", err)
	}
	if err := below.Append(t.Context(), "", 2, []byte("2")); err != nil {
		t.Errorf("an append through the other root answered %v", err)
	}
	if got := holds(t, above, 3); got[1] != "1" || got[2] != "2" || len(got) != 2 {
		t.Errorf("the log holds %v", got)
	}
}

func TestAReadFollowsAnEntryThatMovesBeforeItsFileIsOpened(t *testing.T) {
	d := newSimDisk(t, rand.New(rand.NewPCG(1, 1)), 4<<10, 1<<10)
	writer := d.open("", nil)
	for index := uint64(1); index <= 6; index++ {
		appends(t, writer, index, fmt.Sprint(index)+strings.Repeat("x", 1000))
	}
	first, opened := partName("t/log", 1), 0
	reader := d.open("", func(call sysCall) error {
		if call.op == "open" && call.name == first {
			// The first time it looks for the log's files, the second for the entry.
			if opened++; opened == 2 {
				trims(t, writer, 2, 3, 4, 5)
			}
		}
		return nil
	})
	if data, err := reader.Read(t.Context(), "t/", 1); !strings.HasPrefix(string(data), "1x") || opened < 2 || slices.Contains(d.parts(), first) {
		t.Errorf("a read answered %.5q, %v, and the log has the files %v", data, err, d.parts())
	}
}

func TestACallWaitsForItsTurnNoLongerThanItsContext(t *testing.T) {
	d := newDisk(t)
	synctest.Test(t, func(t *testing.T) {
		hold := make(chan struct{})
		j := d.open("", func(call sysCall) error {
			if call.op == "datasync" {
				<-hold
			}
			return nil
		})
		appends(t, j, 1, "1")
		appended := make(chan error, 1)
		go func() { appended <- j.Append(t.Context(), "t/", 2, []byte("2")) }()
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		read := make(chan error, 1)
		go func() {
			_, err := j.Read(ctx, "t/", 1)
			read <- err
		}()
		synctest.Wait()
		select {
		case err := <-read:
			t.Errorf("a read beside an append that waits for the disk answered %v", err)
		default:
		}
		cancel()
		if err := <-read; !errors.Is(err, context.Canceled) {
			t.Errorf("a read whose context ended answered %v", err)
		}
		close(hold)
		if err := <-appended; err != nil {
			t.Errorf("the append answered %v", err)
		}
	})
}

func TestACallWhoseContextHasEndedDoesNothing(t *testing.T) {
	d := newDisk(t)
	j := d.open("", nil)
	appends(t, j, 1, "1")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for range 50 {
		if err := j.Append(ctx, "t/", 2, []byte("2")); !errors.Is(err, context.Canceled) {
			t.Fatalf("an append answered %v", err)
		}
	}
	if got := holds(t, d.open("", nil), 3); len(got) != 1 {
		t.Errorf("the log holds %v", got)
	}
}

func TestAnAppendIsOneWriteAndOneSyncOutsideTheLock(t *testing.T) {
	d := newDisk(t)
	calls, grown := map[string]int{}, 0
	j := d.open("", func(call sysCall) error {
		if call.more {
			return nil
		}
		calls[call.op]++
		switch f := d.files[call.name]; {
		case call.op == "write" && call.at+call.n > int64(len(f.cache)):
			grown++
		case call.op == "datasync" && len(d.locks) > 0:
			t.Error("a sync under the log's lock")
		}
		return nil
	})
	appends(t, j, 1, "1")
	clear(calls)
	grown = 0
	for index := uint64(2); index <= 1001; index++ {
		appends(t, j, index, strings.Repeat("x", 1000))
	}
	if calls["write"] != 1000 || calls["datasync"] != 1000 || calls["sync"] != 0 {
		t.Errorf("1000 appends made the calls %v", calls)
	}
	// The zeros laid out double from 4 KiB to 1 MiB.
	if grown > 10 {
		t.Errorf("%d of 1000 writes went past the file's end", grown)
	}

	clear(calls)
	reader := d.open("", func(call sysCall) error { calls[call.op]++; return nil })
	for index := uint64(1); index <= 1000; index++ {
		if _, err := reader.Read(t.Context(), "t/", index); err != nil {
			t.Fatal(err)
		}
	}
	if calls["lock"] != 0 || calls["sync"] != 1 {
		t.Errorf("a reader that another's last record did not concern made the calls %v", calls)
	}
}

func TestAFirstAppendReadsTheLogBeforeItTakesTheLock(t *testing.T) {
	d := newDisk(t)
	j := d.open("", nil)
	for index := uint64(1); index <= 100; index++ {
		appends(t, j, index, "x")
	}
	before, under := 0, 0
	appends(t, d.open("", func(call sysCall) error {
		switch {
		case call.op != "read":
		case len(d.locks) > 0:
			under++
		default:
			before++
		}
		return nil
	}), 101, "x")
	if before < 100 || under > 10 {
		t.Errorf("a log of 100 entries was read in %d reads before the lock and %d under it", before, under)
	}
}

func TestAnotherCallHasItsTurnBetweenTwoRemovals(t *testing.T) {
	d := newSimDisk(t, rand.New(rand.NewPCG(1, 1)), 4<<10, 1<<10)
	synctest.Test(t, func(t *testing.T) {
		removed, appended := 0, make(chan error, 1)
		var j *Journal
		j = d.open("", func(call sysCall) error {
			if call.op != "remove" || path.Ext(call.name) != ".log" {
				return nil
			}
			switch removed++; removed {
			case 1:
				go func() { appended <- j.Append(t.Context(), "t/", 100, []byte("100")) }()
				synctest.Wait()
			case 3:
				select {
				case err := <-appended:
					if err != nil {
						t.Errorf("the append answered %v", err)
					}
				default:
					t.Error("an append waited for two removals")
				}
			}
			return nil
		})
		var trim []uint64
		for index := uint64(1); index <= 20; index++ {
			appends(t, j, index, strings.Repeat("x", 1000))
			trim = append(trim, index)
		}
		trims(t, j, trim...)
		if removed < 3 {
			t.Errorf("the trim removed %d files", removed)
		}
	})
}

func TestASyncThatFailsEndsItsCallAndADirectorysTheJournal(t *testing.T) {
	d := newDisk(t)
	failing := ""
	j := d.open("", func(call sysCall) error {
		if call.op == failing && call.name != ".tmp" && path.Dir(call.name) != ".tmp" {
			return syscall.EIO
		}
		return nil
	})
	appends(t, j, 1, "1")
	failing = "datasync"
	if err := j.Append(t.Context(), "t/", 2, []byte("2")); !errors.Is(err, syscall.EIO) {
		t.Errorf("an append whose sync failed answered %v", err)
	}
	failing = ""
	appends(t, j, 3, "3")
	if parts := d.parts(); len(parts) != 2 {
		t.Errorf("after a failed sync the next append left the files %v", parts)
	}

	another := d.open("", nil)
	appends(t, another, 4, "4")
	failing = "sync"
	if _, err := j.Read(t.Context(), "t/", 1); !errors.Is(err, syscall.EIO) {
		t.Errorf("a read that met another's file and could not sync the directory answered %v", err)
	}
	failing = ""
	_, read := j.Read(t.Context(), "t/", 1)
	for call, err := range map[string]error{"a read": read, "an append": j.Append(t.Context(), "t/", 5, nil), "a trim": j.Trim(t.Context(), "t/", 1)} {
		if err == nil || errors.Is(err, journal.ErrNotFound) {
			t.Errorf("%s after that answered %v", call, err)
		}
	}
	appends(t, another, 5, "5")
}

func TestAFullDiskKeepsNothingOfAWriteThatFailedAndTheLogGoesOnWithWhatFits(t *testing.T) {
	d := newDisk(t)
	j := d.open("", nil)
	large := strings.Repeat("x", 20*pageSize)
	for index := uint64(1); index <= 3; index++ {
		appends(t, j, index, large)
	}
	full := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, syscall.ENOSPC) || strings.Contains(err.Error(), staging) || !strings.Contains(err.Error(), "t/log/0000000000000000000") {
			t.Errorf("%s answered %v", what, err)
		}
	}
	readable := func(what string, j *Journal, indexes ...uint64) {
		t.Helper()
		for _, index := range indexes {
			if _, err := j.Read(t.Context(), "t/", index); err != nil {
				t.Errorf("%s: a read of %d answered %v", what, index, err)
			}
		}
	}
	used := d.used()
	d.room = used + 4
	full("an append larger than the room", j.Append(t.Context(), "t/", 4, []byte(strings.Repeat("y", 90*pageSize))))
	if d.used() > used {
		t.Errorf("the failed append left %d pages of %d, where %d were in use", d.used(), d.room, used)
	}
	d.room = d.used() + 4
	appends(t, j, 4, "4")
	full("the next append larger than the room", j.Append(t.Context(), "t/", 5, []byte(large)))
	appends(t, j, 5, "5")
	readable("with a little room", j, 1, 2, 3, 4, 5)

	d = newDisk(t)
	j = d.open("", nil)
	for index := uint64(1); index <= 3; index++ {
		appends(t, j, index, large)
	}
	d.room = d.used()
	another := d.open("", nil)
	readable("with no room", another, 1, 2)
	if _, err := another.Read(t.Context(), "t/", 3); err == nil {
		t.Error("with no room a read wrote the last record again")
	} else {
		full("a read of the last record by another journal", err)
	}
	trims(t, j, 1)
	full("an append past what is laid out", j.Append(t.Context(), "t/", 4, []byte(large+large)))
	readable("the journal that wrote it", j, 2, 3)
	d.room = d.used()
	full("a trim after a write that failed, with the room it gave back taken", j.Trim(t.Context(), "t/", 2))
	readable("after the trim that failed", j, 2, 3)
	d.room = 0
	trims(t, j, 2, 3)
	if parts := d.parts(); len(parts) != 1 {
		t.Errorf("with room again a trim of all left the files %v", parts)
	}
}
