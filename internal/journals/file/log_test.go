package file

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path"
	"runtime"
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
	withZeros := value(100) + strings.Repeat("\x00", 2*sectorSize) + value(100)
	const entry1, entry2, entry3, trimOf1, entry4, entry5, entry6, entry7, end = 64, 512, 1024, 1536, 1600, 2048, 3584, 4096, 4608
	inOneFile := func(t *testing.T, d *simDisk) *Journal {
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
	inThreeFiles := func(t *testing.T, d *simDisk) *Journal {
		a, b := d.open("", nil), d.open("", nil)
		for i, size := range []int{400, 450, 450} {
			appends(t, a, uint64(i+1), value(size))
		}
		appends(t, b, 4, value(450))
		appends(t, a, 5, value(450))
		return a
	}
	appending := func(values ...string) func(*testing.T, *simDisk, *Journal) {
		return func(t *testing.T, _ *simDisk, writer *Journal) {
			for i, v := range values {
				appends(t, writer, uint64(i+8), v)
			}
		}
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
	withARightSumAt := func(at int64) string {
		b := []byte(value(headerSize))
		binary.LittleEndian.PutUint32(b, headerSum(b, 1, at))
		return string(b)
	}
	const eightBytesWithTheSumOfZeros, fourBytesWithTheSumOfNothing = "abcd\xf6A\xaf\xda", "\xab\x9b\xe0\x9b"
	const everyCall, callsUnderTheLock = -1, -2
	for _, c := range []struct {
		name           string
		log            func(t *testing.T, d *simDisk) *Journal
		askedHasReadIt bool
		then           func(t *testing.T, d *simDisk, writer *Journal)
		hurtPart       uint64
		hurt           func(b []byte) []byte
		fails          int
		says           string
		isNone         uint64
	}{
		{name: "a byte of the first record", log: inOneFile, hurt: flip(8), fails: everyCall, says: "1.log is damaged at byte 0"},
		{name: "a byte of a header", log: inOneFile, hurt: flip(entry3 + 8), fails: everyCall, says: "1.log is damaged at byte 1024"},
		{name: "a byte of a header's sum", log: inOneFile, hurt: flip(entry3), fails: everyCall, says: "1.log is damaged at byte 1024"},
		{name: "a byte of a trim", log: inOneFile, hurt: flip(trimOf1 + headerSize), fails: everyCall, says: "1.log is damaged at byte 1536"},
		{name: "a byte of a trim that is the last record", log: inOneFile, hurt: flip(end + headerSize), fails: everyCall, says: "1.log is damaged at byte 4608",
			then: func(t *testing.T, _ *simDisk, writer *Journal) { trims(t, writer, 2) }},
		{name: "a byte of a trim in a file that has a next one", log: inOneFile, hurt: flip(trimOf1 + headerSize), fails: everyCall, says: "1.log is damaged at byte 1536",
			then: func(t *testing.T, d *simDisk, _ *Journal) { appends(t, d.open("", nil), 8, value(450)) }},
		{name: "a byte of an entry with others behind it", log: inOneFile, hurt: flip(entry3 + 100), fails: 3, says: "1.log is damaged at byte 1024"},
		{name: "a byte of the last entry", log: inOneFile, hurt: flip(entry7 + 100), fails: everyCall, says: "1.log is damaged at byte 4096"},
		{name: "a byte of the last entry, which holds sectors of zeros", log: inOneFile, hurt: flip(end + headerSize + 100 + 2*sectorSize + 50), fails: everyCall, says: "1.log is damaged at byte 4608",
			then: appending(withZeros)},
		{name: "a byte of a sector of zeros in the last entry", log: inOneFile, hurt: flip(end + sectorSize + 100), fails: everyCall, says: "1.log is damaged at byte 4608",
			then: appending(withZeros)},
		{name: "a byte of the last header, before a body with zeros where a short record would end", log: inOneFile, hurt: flip(end + 8), fails: everyCall, says: "1.log is damaged at byte 4608",
			then: appending(value(20) + strings.Repeat("\x00", 20) + value(100))},
		{name: "a byte of the last header, written since the log was read", log: inOneFile, askedHasReadIt: true, hurt: flip(end + 8), fails: everyCall, says: "1.log is damaged at byte 4608",
			then: appending(value(450))},
		{name: "the last byte of the last header", log: inOneFile, hurt: clearing(entry7+headerSize-1, entry7+headerSize), fails: everyCall, says: "1.log is damaged at byte 4096"},
		{name: "the last byte of the last record, whose sums are right", log: inThreeFiles, hurtPart: 3, hurt: clearing(1087, 1088)},
		{name: "a sector of zeros where a record begins, and records behind it", log: inOneFile, hurt: clearing(entry2, entry3), fails: everyCall, says: "1.log is damaged at byte 512"},
		{name: "a sector of zeros where a large record begins, and one behind it in the middle of a sector", log: inOneFile, hurt: clearing(end, end+sectorSize), fails: everyCall, says: "1.log is damaged at byte 4608",
			then: appending(value(2<<20), value(100))},
		{name: "a record of zeros, written with one behind it since the log was read", log: inOneFile, askedHasReadIt: true, hurt: clearing(end, end+512), fails: callsUnderTheLock, says: "1.log is damaged at byte 4608",
			then: appending(value(450), value(450))},
		{name: "a record of zeros, with one behind it in a file begun since the log was read", log: inOneFile, askedHasReadIt: true, hurtPart: 2, hurt: clearing(1088, 1600), fails: everyCall, says: "2.log is damaged at byte 1088",
			then: func(t *testing.T, d *simDisk, _ *Journal) {
				appending(value(450), value(450), value(450))(t, d, d.open("", nil))
			}},
		{name: "a record without a sector, a lost one, and a whole one behind them", log: inOneFile, fails: everyCall, says: "1.log is damaged at byte 2048",
			hurt: func(b []byte) []byte {
				return clearing(entry6, entry7)(clearing(entry5+sectorSize, entry5+2*sectorSize)(b))
			}},
		{name: "a record of zeros with only a trim behind it", log: inOneFile, hurt: clearing(entry7, end), fails: everyCall, says: "1.log is damaged at byte 4096",
			then: func(t *testing.T, _ *simDisk, writer *Journal) { trims(t, writer, 2) }},
		{name: "a byte of the last entry, which ends its file", log: inThreeFiles, hurtPart: 3, hurt: flip(576 + 100), fails: everyCall, says: "3.log is damaged at byte 576"},
		{name: "a record where another belongs", log: inOneFile, fails: everyCall, says: "1.log is damaged at byte 512",
			hurt: func(b []byte) []byte { copy(b[entry2:entry3], b[entry3:trimOf1]); return b }},
		{name: "a record of a kind that is not known", log: inOneFile, fails: everyCall, says: "1.log is damaged at byte 4096",
			hurt: func(b []byte) []byte {
				copy(b[entry7:], newRecord(kindTrim+1, 7, make([]byte, 450)).appendTo(nil, 1, entry7))
				return b
			}},
		{name: "a file that begins with an entry", log: inOneFile, fails: everyCall, says: "1.log is damaged at byte 0",
			hurt: func(b []byte) []byte { copy(b, newRecord(kindEntry, 0, nil).appendTo(nil, 1, 0)); return b }},
		{name: "a file's first record in the middle of it", log: inOneFile, fails: everyCall, says: "1.log is damaged at byte 4096",
			hurt: func(b []byte) []byte {
				copy(b[entry7:], newRecord(kindFile, 7, make([]byte, 450)).appendTo(nil, 1, entry7))
				return b
			}},
		{name: "a file cut short before the next one", log: inThreeFiles, hurt: func(b []byte) []byte { return b[:entry2] }, fails: everyCall, says: "1.log is damaged at byte 512"},
		{name: "a file cut short behind the header of its last entry, whose body has the sum of nothing", hurt: func(b []byte) []byte { return b[:entry3+headerSize] }, fails: 3, says: "1.log is damaged at byte 1024",
			log: func(t *testing.T, d *simDisk) *Journal {
				d.partMost = entry3 + 2*headerSize
				j := d.open("", nil)
				for i, v := range []string{value(400), value(450), fourBytesWithTheSumOfNothing, value(450), value(450)} {
					appends(t, j, uint64(i+1), v)
				}
				return j
			}},
		{name: "a file that is gone", log: inThreeFiles, hurtPart: 2, hurt: func([]byte) []byte { return nil }, fails: everyCall, says: "t/log misses the file behind t/log/00000000000000000001.log"},
		{name: "a file that holds what another does", log: inThreeFiles, hurtPart: 2, fails: everyCall, says: "2.log is damaged at byte 0",
			hurt: func([]byte) []byte { return newRecord(kindFile, entry3, nil).appendTo(nil, 3, 0) }},

		{name: "nothing, beside a name that is no file's of the log", log: inOneFile, hurt: func(b []byte) []byte { return b },
			then: func(_ *testing.T, d *simDisk, _ *Journal) { d.files["t/log/7.log"] = &simFile{} }},
		{name: "the last record cut in its header", log: inOneFile, hurt: clearing(entry7+10, end), isNone: 7},
		{name: "the last record cut in its header, at the file's end", log: inOneFile, hurt: func(b []byte) []byte { return b[:entry7+10] }, isNone: 7},
		{name: "the last record cut in its body", log: inOneFile, hurt: clearing(entry7+200, end), isNone: 7},
		{name: "the last record cut in its body, at the file's end", log: inOneFile, hurt: func(b []byte) []byte { return b[:entry7+200] }, isNone: 7},
		{name: "the last record cut before its body's last byte", log: inOneFile, hurt: clearing(entry7+headerSize+449, end), isNone: 7},
		{name: "the last record cut in its body, which holds bytes with a header's sum", log: inOneFile, hurt: clearing(end+200, end+1088), isNone: 8,
			then: appending(value(32) + withARightSumAt(end+headerSize+32) + value(970))},
		{name: "the last record cut in its body, whose lost end has the sum of zeros", log: inOneFile, hurt: clearing(end+headerSize+100, end+headerSize+128), isNone: 8,
			then: appending(value(100) + eightBytesWithTheSumOfZeros)},
		{name: "the last record without one of its sectors, which has the sum of zeros", log: inOneFile, hurt: clearing(end+sectorSize, end+2*sectorSize), isNone: 8,
			then: appending(value(sectorSize-headerSize) + eightBytesWithTheSumOfZeros + strings.Repeat("\x00", sectorSize-8) + value(488))},
		{name: "the last record without the sector of its header", log: inOneFile, hurt: clearing(end, end+sectorSize), isNone: 8,
			then: appending(value(1480))},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := newDisk(t)
			writer, asked := c.log(t, d), d.open("", nil)
			if c.askedHasReadIt {
				holds(t, asked, 6)
			}
			if c.then != nil {
				c.then(t, d, writer)
			}
			name := partName("t/log", max(1, c.hurtPart))
			f := d.files[name]
			if f.cache = c.hurt(f.cache); f.cache == nil {
				delete(d.files, name)
			}
			said := func(what string, err error) {
				t.Helper()
				if err == nil || errors.Is(err, journal.ErrNotFound) || errors.Is(err, journal.ErrRefused) || !strings.Contains(err.Error(), c.says) {
					t.Errorf("%s answered %v, not %q", what, err, c.says)
				}
			}
			for index := uint64(2); index <= 5; index++ {
				data, err := asked.Read(t.Context(), "t/", index)
				switch {
				case c.fails == everyCall || c.fails == int(index):
					said(fmt.Sprint("a read of ", index), err)
				case err != nil || strings.Trim(string(data), "x") != "":
					t.Errorf("a read of %d answered %d bytes, %v", index, len(data), err)
				}
			}
			appended, trimmed := asked.Append(t.Context(), "t/", 11, []byte("11")), asked.Trim(t.Context(), "t/", 2)
			if c.fails == everyCall || c.fails == callsUnderTheLock {
				said("an append", appended)
				said("a trim", trimmed)
			} else if appended != nil || trimmed != nil {
				t.Errorf("an append answered %v and a trim %v", appended, trimmed)
			}
			if c.isNone == 0 {
				return
			}
			if _, err := asked.Read(t.Context(), "t/", c.isNone); !errors.Is(err, journal.ErrNotFound) {
				t.Errorf("a read of the entry cut short answered %v", err)
			}
			appends(t, asked, c.isNone, "again")
			if data, err := d.open("", nil).Read(t.Context(), "t/", c.isNone); string(data) != "again" {
				t.Errorf("a read of the entry appended again answered %.20q, %v", data, err)
			}
		})
	}
}

func TestZerosAreNoHeaderWhereTheirSumIsRight(t *testing.T) {
	zeros := make([]byte, headerSize)
	firstPlacesWhereTheSumOfZerosIsZero := map[uint64]int64{68940: 10710720, 72957: 11550656}
	for seq, at := range firstPlacesWhereTheSumOfZerosIsZero {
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
	var everySecond []uint64
	for index := uint64(last + 1); index <= last+30; index++ {
		appends(t, j, index, strings.Repeat("x", 1000))
		if index%2 == 0 {
			everySecond = append(everySecond, index)
		}
	}
	trims(t, j, everySecond...)
	trims(t, j, 2)
	newest := slices.Max(d.parts())
	for range 10 {
		trims(t, j, 2)
	}
	if now := slices.Max(d.parts()); now != newest {
		t.Errorf("ten trims of what is gone began the files behind %s up to %s", newest, now)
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

func TestAListWithLaterFilesAndWithoutTheFirstIsNotBelieved(t *testing.T) {
	d := newDisk(t)
	a, b := d.open("", nil), d.open("", nil)
	begun := false
	late := d.open("", func(call sysCall) error {
		if call.op == "list" && call.halfDone && !begun {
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
		name             string
		writer           func(t *testing.T, j *Journal) error
		beforeItsNthSync int
		others           func(t *testing.T, d *simDisk)
		after            func(t *testing.T, j *Journal)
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
					if syncs++; syncs == c.beforeItsNthSync {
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
	const onceForTheLookAndThenForTheEntry = 2
	reader := d.open("", func(call sysCall) error {
		if call.op == "open" && call.name == first {
			if opened++; opened == onceForTheLookAndThenForTheEntry {
				trims(t, writer, 2, 3, 4, 5)
			}
		}
		return nil
	})
	if data, err := reader.Read(t.Context(), "t/", 1); !strings.HasPrefix(string(data), "1x") || opened < onceForTheLookAndThenForTheEntry || slices.Contains(d.parts(), first) {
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

func TestAnAppendIsOneSyncOutsideTheLockAndOneWriteOrTwoWhereItLaysOutZeros(t *testing.T) {
	d := newDisk(t)
	var writes []sysCall
	syncs := map[string]int{}
	j := d.open("", func(call sysCall) error {
		switch {
		case call.halfDone:
		case call.op == "write":
			writes = append(writes, call)
		case call.op == "sync":
			syncs["sync"]++
		case call.op == "datasync":
			if syncs["datasync"]++; len(d.locks) > 0 {
				t.Error("a sync under the log's lock")
			}
		}
		return nil
	})
	appends(t, j, 1, "1")
	laidOut := 0
	for index := uint64(2); index <= 1005; index++ {
		size := 1000
		if index > 1001 {
			size = 3 << 20
		}
		writes = nil
		clear(syncs)
		before := int64(len(d.files[d.parts()[0]].cache))
		appends(t, j, index, strings.Repeat("x", size))
		end := writes[0].at + writes[0].n
		switch {
		case syncs["datasync"] != 1 || syncs["sync"] != 0:
			t.Fatalf("an append made the syncs %v", syncs)
		case end <= before && len(writes) == 1:
		case end > before && len(writes) == 2 && writes[1].at == end && writes[1].n == min(max(end, zerosLeast), zerosMost):
			laidOut++
		default:
			t.Fatalf("an append to a file of %d bytes made the writes %+v", before, writes)
		}
	}
	if laidOut > 15 {
		t.Errorf("%d of 1004 appends laid out zeros", laidOut)
	}
}

func TestAnAppendLeavesNoGarbageOfItsOwnSize(t *testing.T) {
	const appended, size = 2000, 8 << 10
	v := &view{parts: []*part{{seq: 1}}, tail: writesToNowhere{}, mine: true}
	entry := []record{newRecord(kindEntry, 1, make([]byte, size))}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range appended {
		if wrote, err := v.write(entry, partMost, zerosMost); !wrote || err != nil {
			t.Fatalf("a write answered %v, %v", wrote, err)
		}
		v.end += entry[0].whole()
	}
	runtime.ReadMemStats(&after)
	if left := after.TotalAlloc - before.TotalAlloc; left > appended*size*3/4 {
		t.Errorf("%d appends of %d bytes allocated %d", appended, size, left)
	}
}

type writesToNowhere struct{ handle }

func (writesToNowhere) WriteAt(b []byte, _ int64) (int, error) { return len(b), nil }

func TestAReadOfWhatIsCertainTakesNoLock(t *testing.T) {
	d := newDisk(t)
	writer := d.open("", nil)
	for index := uint64(1); index <= 101; index++ {
		appends(t, writer, index, "x")
	}
	calls := map[string]int{}
	reader := d.open("", func(call sysCall) error { calls[call.op]++; return nil })
	for index := uint64(1); index <= 100; index++ {
		if _, err := reader.Read(t.Context(), "t/", index); err != nil {
			t.Fatal(err)
		}
	}
	if calls["lock"] != 0 || calls["sync"] != 1 {
		t.Errorf("the reads made the calls %v", calls)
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
			if len(d.locks) > 0 {
				t.Error("a removal under the log's lock")
			}
			switch removed++; removed {
			case 1:
				go func() { appended <- j.Append(t.Context(), "t/", 100, []byte("100")) }()
				synctest.Wait()
			case 3:
				synctest.Wait()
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

func TestAnAppendWhoseWriteOrSyncFailedIsNotKnownAndTheNextBeginsAFile(t *testing.T) {
	for _, c := range []struct {
		name, op string
		nth      int
	}{{"the write of its record", "write", 1}, {"the write of zeros behind it", "write", 2}, {"its sync", "datasync", 1}} {
		d := newDisk(t)
		fails, made := false, 0
		j := d.open("", func(call sysCall) error {
			if fails && call.op == c.op && !call.halfDone {
				if made++; made == c.nth {
					return syscall.EIO
				}
			}
			return nil
		})
		appends(t, j, 1, "1")
		fails = true
		if err := j.Append(t.Context(), "t/", 2, []byte("2")); !errors.Is(err, syscall.EIO) {
			t.Errorf("an append that failed in %s answered %v", c.name, err)
		}
		fails = false
		appends(t, j, 3, "3")
		if parts := d.parts(); len(parts) != 2 {
			t.Errorf("behind an append that failed in %s the next one left the files %v", c.name, parts)
		}
		if got := holds(t, d.open("", nil), 3); got[1] != "1" || got[3] != "3" {
			t.Errorf("behind an append that failed in %s the log holds %v", c.name, got)
		}
	}
}

func TestAFailedSyncOfTheDirectoryEndsItsCallAndTheJournal(t *testing.T) {
	for _, c := range []struct {
		name   string
		before func(t *testing.T, j, another *Journal)
		call   func(t *testing.T, j *Journal) error
	}{
		{"an append that begins a file", func(*testing.T, *Journal, *Journal) {}, func(t *testing.T, j *Journal) error {
			return j.Append(t.Context(), "t/", 1, []byte("1"))
		}},
		{"a read that meets another's file behind one whose name is certain", func(t *testing.T, j, another *Journal) {
			appends(t, j, 1, "1")
			appends(t, another, 2, "2")
		}, func(t *testing.T, j *Journal) error {
			_, err := j.Read(t.Context(), "t/", 1)
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := newDisk(t)
			fails := false
			j := d.open("", func(call sysCall) error {
				if fails && call.op == "sync" && call.name == "t/log" {
					return syscall.EIO
				}
				return nil
			})
			c.before(t, j, d.open("", nil))
			fails = true
			if err := c.call(t, j); !errors.Is(err, syscall.EIO) {
				t.Errorf("the call answered %v", err)
			}
			fails = false
			_, read := j.Read(t.Context(), "t/", 1)
			for call, err := range map[string]error{"a read": read, "an append": j.Append(t.Context(), "t/", 5, nil), "a trim": j.Trim(t.Context(), "t/", 1)} {
				if err == nil || errors.Is(err, journal.ErrNotFound) {
					t.Errorf("%s after that answered %v", call, err)
				}
			}
			appends(t, d.open("", nil), 5, "5")
		})
	}
}

func TestAFileThatIsNotBegunLeavesNoStagedNameAndItsCallNotKnown(t *testing.T) {
	for _, failing := range []string{"write", "chown", "sync", "link"} {
		d := newDisk(t)
		appends(t, d.open("", nil), 1, "1")
		fails := true
		root := d.openAs(rootUser, "", func(call sysCall) error {
			if fails && call.op == failing && call.name != "t/log" {
				return syscall.EIO
			}
			return nil
		})
		noStagedName := func(what string) {
			t.Helper()
			if len(d.files) > len(d.parts()) {
				t.Errorf("%s left a staged file: %v", what, slices.Sorted(maps.Keys(d.files)))
			}
		}
		if err := root.Append(t.Context(), "t/", 1, nil); !errors.Is(err, syscall.EIO) {
			t.Errorf("an append at an index that is taken, whose refusal needed a file that a failed %s kept from its name, answered %v", failing, err)
		}
		noStagedName("a failed " + failing)
		fails = false
		if err := root.Append(t.Context(), "t/", 1, nil); !errors.Is(err, journal.ErrRefused) {
			t.Errorf("an append at an index that is taken answered %v", err)
		}
		noStagedName("a file that was begun")
	}
}

func TestAnEntryThatTheDiskCannotReadFailsItsOwnReadAndNothingElse(t *testing.T) {
	d := newDisk(t)
	writer := d.open("", nil)
	for index := uint64(1); index <= 4; index++ {
		appends(t, writer, index, strings.Repeat("x", 2000))
	}
	unreadable := writer.logs["t/log"].at[2].at + 1000
	j := d.open("", func(call sysCall) error {
		if call.op == "read" && call.at <= unreadable && unreadable < call.at+call.n {
			return syscall.EIO
		}
		return nil
	})
	for index := uint64(1); index <= 4; index++ {
		if _, err := j.Read(t.Context(), "t/", index); (err != nil) != (index == 2) {
			t.Errorf("a read of %d answered %v", index, err)
		}
	}
	appends(t, j, 5, "5")
	trims(t, j, 1)
}

func TestAnErrorWhereTheLogsEndIsJudgedIsNotTakenForItsEnd(t *testing.T) {
	for _, failing := range []string{"fstat", "read"} {
		d := newDisk(t)
		writer := d.open("", nil)
		appends(t, writer, 1, "1")
		end := writer.logs["t/log"].end
		appends(t, writer, 2, "2")
		d.files[partName("t/log", 1)].cache[end+8] ^= 1
		reader := d.open("", func(call sysCall) error {
			if call.op == failing && (failing == "fstat" || call.at == end && call.n > headerSize) {
				return syscall.EIO
			}
			return nil
		})
		if _, err := reader.Read(t.Context(), "t/", 2); !errors.Is(err, syscall.EIO) {
			t.Errorf("with a failed %s a read of a damaged entry answered %v", failing, err)
		}
	}
}

func TestWhateverCallsFailNoEntryThatIsThereReadsAsAbsent(t *testing.T) {
	whole := newDisk(t)
	a, b := whole.open("", nil), whole.open("", nil)
	appends(t, a, 1, "1")
	appends(t, b, 2, "2")
	appends(t, a, 3, "3")
	for seed := range uint64(2000) {
		r := rand.New(rand.NewPCG(seed, 1))
		d, oneCallOf, withoutItsSecondFile := whole.clone(r), 2+r.IntN(20), r.IntN(2) == 0
		if withoutItsSecondFile {
			delete(d.files, partName("t/log", 2))
		}
		d.listing = func(_, names []string) []string {
			if len(d.locks) > 0 || withoutItsSecondFile {
				return names
			}
			return slices.DeleteFunc(names, func(string) bool { return r.IntN(2) == 0 })
		}
		j := d.open("", func(sysCall) error {
			if r.IntN(oneCallOf) == 0 {
				return syscall.EIO
			}
			return nil
		})
		for _, index := range []uint64{1, 3} {
			if _, err := j.Read(t.Context(), "t/", index); errors.Is(err, journal.ErrNotFound) {
				t.Fatalf("seed %d: a read of %d answered %v", seed, index, err)
			}
			if err := j.Append(t.Context(), "t/", index, nil); err == nil {
				t.Fatalf("seed %d: another append at %d was done", seed, index)
			}
		}
	}
}

func TestTheFirstAppendOfALogSyncsTheDirectoriesAboveIt(t *testing.T) {
	for _, failing := range []string{".", "t"} {
		d := newDisk(t)
		j := d.open("", func(call sysCall) error {
			if call.op == "sync" && call.name == failing {
				return syscall.EIO
			}
			return nil
		})
		clear(j.ready)
		if err := j.Append(t.Context(), "t/", 1, nil); !errors.Is(err, syscall.EIO) {
			t.Errorf("a first append whose sync of %q failed answered %v", failing, err)
		}
	}
}

func TestALogsFileIsTheDirectorysOwnersThoughRootBeginsItAndThePowerGoes(t *testing.T) {
	template := newDisk(t)
	for seed := range uint64(40) {
		d := template.fresh(rand.New(rand.NewPCG(seed, 1)))
		server := d.open("", nil)
		appends(t, server, 1, "1")
		if got := holds(t, d.openAs(rootUser, "", nil), 1); got[1] != "1" || len(d.parts()) != 2 {
			t.Fatalf("root read %v, and the log has the files %v", got, d.parts())
		}
		after := d.clone(d.r)
		after.cutPower()
		appends(t, server, 2, "2")
		appends(t, after.open("", nil), 2, "2")
	}
}

func TestAProcessOfAnotherUserBeginsNoFileOfTheLog(t *testing.T) {
	d := newDisk(t)
	if err := d.openAs(logsOwner+1, "", nil).Append(t.Context(), "t/", 1, []byte("1")); err == nil || errors.Is(err, journal.ErrRefused) {
		t.Errorf("an append of another user answered %v", err)
	}
	if len(d.files) > 0 {
		t.Errorf("it left %v", slices.Sorted(maps.Keys(d.files)))
	}
	appends(t, d.open("", nil), 1, "1")
}

func TestOnTheRealDiskOnlyTheDirectorysOwnerOrRootBeginsAFile(t *testing.T) {
	staged, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer staged.Close()
	given := func(dir string, closed bool) (before, after syscall.Stat_t, err error) {
		t.Helper()
		f, err := rootDisk{staged}.open("f", os.O_RDWR|os.O_CREATE)
		if err != nil {
			t.Fatal(err)
		}
		d, err := os.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		was, err := staged.Stat("f")
		if err != nil {
			t.Fatal(err)
		}
		if closed {
			f.Close()
		}
		owned := f.own(osFile{d})
		is, err := staged.Stat("f")
		if err := errors.Join(err, d.Close(), staged.Remove("f")); err != nil {
			t.Fatal(err)
		}
		f.Close()
		return *was.Sys().(*syscall.Stat_t), *is.Sys().(*syscall.Stat_t), owned
	}
	user, own := os.Geteuid(), t.TempDir()
	for _, closed := range []bool{false, true} {
		if before, after, err := given(own, closed); err != nil || after.Uid != before.Uid || after.Gid != before.Gid || after.Mode != before.Mode {
			t.Errorf("in its own directory a file that is closed %v answered %v and went from %d:%d %o to %d:%d %o", closed, err, before.Uid, before.Gid, before.Mode, after.Uid, after.Gid, after.Mode)
		}
	}
	if user != rootUser {
		_, _, err := given("/", false)
		if says := fmt.Sprintf("belongs to the user 0, and this process runs as %d", user); err == nil || !strings.Contains(err.Error(), says) {
			t.Errorf("in root's directory a file answered %v, not %q", err, says)
		}
		return
	}
	anothers := t.TempDir()
	if err := os.Chown(anothers, logsOwner, logsOwner+1000); err != nil {
		t.Fatal(err)
	}
	if _, after, err := given(anothers, false); err != nil || after.Uid != logsOwner || after.Gid != logsOwner+1000 || after.Mode&0o777 != 0o600 {
		t.Errorf("in a directory of %d:%d a file of root answered %v and is %d:%d's with the mode %o", logsOwner, logsOwner+1000, err, after.Uid, after.Gid, after.Mode)
	}
	if _, _, err := given(anothers, true); !errors.Is(err, os.ErrClosed) {
		t.Errorf("in a directory of another user a file of root that is closed answered %v", err)
	}
}

func TestTheRealDiskTellsAFilesSizeWhetherANameIsItsAndWhereItsSyncFailed(t *testing.T) {
	dir, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	f, err := rootDisk{dir}.open("f", os.O_RDWR|os.O_CREATE)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("12345"), 0); err != nil {
		t.Fatal(err)
	}
	if size, err := f.size(); size != 5 || err != nil {
		t.Errorf("the size of a file of 5 bytes is %d, %v", size, err)
	}
	if err := dir.WriteFile("another", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, its := range map[string]bool{"f": true, "another": false, "gone": false} {
		if named, err := (rootDisk{dir}).named(name, f); named != its || err != nil {
			t.Errorf("that %s is the file's name is %v, %v", name, named, err)
		}
	}
	f.Close()
	if err := f.datasync(); err == nil {
		t.Error("a sync of a file that is closed answered done")
	}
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
	d.mostPages = used + 4
	full("an append larger than the room", j.Append(t.Context(), "t/", 4, []byte(strings.Repeat("y", 90*pageSize))))
	if d.used() > used {
		t.Errorf("the failed append left %d pages of %d, where %d were in use", d.used(), d.mostPages, used)
	}
	d.mostPages = d.used() + 4
	appends(t, j, 4, "4")
	full("the next append larger than the room", j.Append(t.Context(), "t/", 5, []byte(large)))
	appends(t, j, 5, "5")
	readable("with a little room", j, 1, 2, 3, 4, 5)

	d = newDisk(t)
	j = d.open("", nil)
	appends(t, j, 1, large)
	used = d.used()
	d.mostPages = used + 4
	full("an append that fits without the zeros behind it", j.Append(t.Context(), "t/", 2, []byte("2")))
	if d.used() > used {
		t.Errorf("the append that failed at its zeros left %d pages where %d were in use", d.used(), used)
	}
	appends(t, j, 2, "2")

	d = newDisk(t)
	j = d.open("", nil)
	for index := uint64(1); index <= 3; index++ {
		appends(t, j, index, large)
	}
	d.mostPages = d.used()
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
	d.mostPages = d.used()
	full("a trim after a write that failed, with the room it gave back taken", j.Trim(t.Context(), "t/", 2))
	readable("after the trim that failed", j, 2, 3)
	d.mostPages = 0
	trims(t, j, 2, 3)
	if parts := d.parts(); len(parts) != 1 {
		t.Errorf("with room again a trim of all left the files %v", parts)
	}
}
