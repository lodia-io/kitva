package journaltest

import (
	"fmt"
	"slices"
	"strings"

	"go.kitva.io/kitva/journal"
)

func outcomes(e *env) {
	a, b := e.a, e.b
	key, log := e.dir+"k", e.dir+"l/"

	if _, _, err := e.get(a, key); err == nil {
		e.fail("a get of the absent %s answered nil, want not found", e.rel(key))
	}
	if _, err := e.read(b, log, 1); err == nil {
		e.fail("a read of an entry of the empty %s answered nil, want not found", e.rel(log))
	}
	if keys := e.list(a, e.dir+"empty/"); len(keys) > 0 {
		e.fail("a list of the empty %s holds %s", e.rel(e.dir+"empty/"), some(e.rels(keys)))
	}
	e.remove(b, key)
	e.trim(a, log, 1)
	e.refusedReplace(a, key, e.data("replace"), `"0"`, "a missing key")
	e.absent(b, key)

	first, second := e.data("first"), e.data("second")
	tag := e.mustCreate(a, key, first)
	e.holds(b, key, first)
	e.refusedCreate(b, key, second)
	e.holds(a, key, first)
	third := e.data("third")
	e.mustReplace(b, key, third, tag, "create")
	e.holds(a, key, third)

	entry := e.data("entry")
	e.mustAppend(a, log, 1, entry)
	e.entryHolds(b, log, 1, entry)
	e.entryAbsent(a, log, 2)
	e.refusedAppend(b, log, 1, e.data("again"))
	e.entryHolds(a, log, 1, entry)

	e.remove(a, key)
	e.absent(b, key)
	e.trim(b, log, 1)
	e.entryAbsent(a, log, 1)

	fourth, anew := e.data("fourth"), e.data("anew")
	e.mustCreate(b, key, fourth)
	e.holds(a, key, fourth)
	e.mustAppend(a, log, 1, anew)
	e.entryHolds(b, log, 1, anew)
}

func settledRefusals(e *env) {
	for i := range 4 {
		w, r := e.client(i), e.client(i+1)
		key, log := fmt.Sprintf("%sk%d", e.dir, i), fmt.Sprintf("%sl%d/", e.dir, i)
		first, second, entry := e.data("first"), e.data("second"), e.data("entry")
		tag := e.mustCreate(w, key, first)
		e.holds(r, key, first)
		e.mustReplace(r, key, second, tag, "create")
		e.holds(w, key, second)
		e.mustAppend(w, log, 1, entry)
		e.entryHolds(r, log, 1, entry)
	}
}

func replaceOfMissing(e *env) {
	a, b := e.a, e.b
	other, missing := e.dir+"other", e.dir+"missing"
	otherTag := e.mustCreate(a, other, e.data("other"))
	e.refusedReplace(a, missing, e.data("one"), otherTag, "a missing key")
	e.refusedReplace(b, missing, e.data("two"), `"0"`, "a missing key, under \"0\"")
	e.absent(a, missing)
	e.absent(b, missing)
	if keys := e.list(a, e.dir); slices.Contains(keys, missing) {
		e.fail("%s is in a list of %s though every write of it was refused", e.rel(missing), e.rel(e.dir))
	}

	gone := e.dir + "gone"
	tag := e.mustCreate(a, gone, e.data("gone"))
	e.remove(b, gone)
	e.refusedReplace(a, gone, e.data("three"), tag, "a deleted key")
	e.absent(b, gone)
}

func absentDeletes(e *env) {
	a, b := e.a, e.b
	absent, here, log := e.dir+"absent", e.dir+"here", e.dir+"l/"
	for range 2 {
		e.remove(a, absent)
		e.remove(b, absent)
	}
	e.mustCreate(a, here, e.data("here"))
	e.remove(b, absent, here)
	e.absent(a, here)
	e.remove(a, here)
	e.absent(b, here)

	for range 2 {
		e.trim(a, log, 1)
		e.trim(b, log, 1, 2, 3)
	}
	kept := e.data("kept")
	e.mustAppend(a, log, 5, e.data("five"))
	e.mustAppend(a, log, 6, kept)
	e.trim(b, log, 4, 5, 7)
	e.entryAbsent(a, log, 5)
	e.entryHolds(a, log, 6, kept)
	e.trim(a, log, 5)
	e.entryAbsent(b, log, 5)

	pa, abc, lbc := e.dir+"pa", e.dir+"abc", e.dir+"lbc/"
	dpa, dabc, entry := e.data("pa"), e.data("abc"), e.data("lbc")
	e.mustCreate(a, pa, dpa)
	e.mustCreate(b, abc, dabc)
	e.mustAppend(a, lbc, 1, entry)
	for _, key := range []string{e.dir + "p", e.dir + "a_c", e.dir + "a.c"} {
		e.remove(b, key)
		e.holds(a, pa, dpa)
		e.holds(a, abc, dabc)
		e.absent(b, key)
	}
	for _, l := range []string{e.dir + "l_c/", e.dir + "l.c/"} {
		e.trim(b, l, 1)
		e.entryHolds(a, lbc, 1, entry)
		e.entryAbsent(b, l, 1)
	}
}

func tags(e *env) {
	a, b := e.a, e.b
	key := e.dir + "t"
	d1, d2, d3, d4, d5 := []byte("aaaaaaaa"), []byte("aaaaaaab"), []byte("aaaaaaac"), []byte("aaaaaaad"), []byte("aaaaaaae")

	created := e.mustCreate(a, key, d1)
	afterCreate := e.mustReplace(b, key, d2, created, "create")
	afterReplace := e.mustReplace(a, key, d3, afterCreate, "replace")
	got := e.holds(b, key, d3)
	latest := e.mustReplace(b, key, d4, got, "get")

	for _, old := range []struct{ tag, state string }{
		{created, "a tag from a create, since replaced"},
		{afterCreate, "a tag from a replace, since replaced"},
		{afterReplace, "a tag from a replace, since replaced"},
		{got, "a tag from a get, since replaced"},
		{`"0"`, `"0"`},
	} {
		e.refusedReplace(a, key, e.data("old"), old.tag, old.state)
		e.holds(b, key, d4)
	}
	e.holds(a, key, d4)

	e.mustReplace(a, key, d5, latest, "replace")
	e.holds(b, key, d5)
}

func secondWrites(e *env) {
	a, b := e.a, e.b
	key, log := e.dir+"k", e.dir+"l/"
	first, entry := e.data("first"), e.data("entry")
	e.mustCreate(a, key, first)
	e.refusedCreate(b, key, e.data("second"))
	e.holds(a, key, first)
	e.holds(b, key, first)
	e.mustAppend(b, log, 1, entry)
	e.refusedAppend(a, log, 1, e.data("second"))
	e.entryHolds(b, log, 1, entry)
	e.entryHolds(a, log, 1, entry)
}

func namesInCase(e *env) {
	a, b := e.a, e.b
	upper, lower := e.dir+"case/K", e.dir+"case/k"
	du, dl := e.data("upper"), e.data("lower")
	tag := e.createAs("case", a, upper, du)
	e.createAs("case", b, lower, dl)
	e.holds(b, upper, du)
	e.holds(a, lower, dl)
	keys := e.list(a, e.dir+"case/")
	for _, k := range []string{upper, lower} {
		if !slices.Contains(keys, k) {
			e.fail("a list of %s misses %s", e.rel(e.dir+"case/"), e.rel(k))
		}
	}
	e.mustReplace(a, upper, e.data("upper again"), tag, "create")
	e.holds(b, lower, dl)
	e.remove(b, upper)
	e.absent(a, upper)
	e.holds(a, lower, dl)

	upperLog, lowerLog := e.dir+"Log/", e.dir+"log/"
	eu, el := e.data("upper"), e.data("lower")
	e.appendAs("case", a, upperLog, 1, eu)
	e.appendAs("case", b, lowerLog, 1, el)
	e.entryHolds(b, upperLog, 1, eu)
	e.entryHolds(a, lowerLog, 1, el)
	e.trim(a, upperLog, 1)
	e.entryAbsent(b, upperLog, 1)
	e.entryHolds(b, lowerLog, 1, el)
}

// long returns a name of n bytes under dir, less the one byte its caller adds to its last segment, which is then as
// long as a segment may be. Its letters are upper case, which a store that folds case writes longer.
func long(dir string, n int) string {
	var b strings.Builder
	b.WriteString(dir)
	for fill := n - journal.MaxSegment - 1; b.Len() < fill; b.WriteByte('/') {
		segment := min(journal.MaxSegment, fill-b.Len())
		if fill-b.Len()-segment == 1 {
			segment--
		}
		b.WriteString(strings.Repeat("N", segment))
	}
	b.WriteString(strings.Repeat("N", journal.MaxSegment-1))
	return b.String()
}

// namesOf300Bytes writes two keys and two logs as long as a name may be, each pair alike but for the last byte of
// its last segment, which a store that cuts a name or a segment short takes for one.
func namesOf300Bytes(e *env) {
	a, b := e.a, e.b
	key := long(e.dir, journal.MaxName)
	x, y := key+"x", key+"y"
	dx, dy := e.data("x"), e.data("y")
	tag := e.createAs("length", a, x, dx)
	e.absent(b, y)
	e.createAs("length", b, y, dy)
	e.holds(b, x, dx)
	e.holds(a, y, dy)
	dir := key[:strings.LastIndexByte(key, '/')+1]
	keys := e.list(a, dir)
	for _, k := range []string{x, y} {
		if !slices.Contains(keys, k) {
			e.fail("a list of %s misses %s", e.rel(dir), e.rel(k))
		}
	}
	e.mustReplace(a, x, e.data("x again"), tag, "create")
	e.holds(b, y, dy)
	e.remove(b, x)
	e.absent(a, x)
	e.holds(a, y, dy)

	log := long(e.dir+"l/", journal.MaxName-1)
	lx, ly := log+"x/", log+"y/"
	ex, ey := e.data("x"), e.data("y")
	e.appendAs("length", a, lx, 1, ex)
	e.entryAbsent(b, ly, 1)
	e.appendAs("length", b, ly, 1, ey)
	e.entryHolds(b, lx, 1, ex)
	e.entryHolds(a, ly, 1, ey)
	e.trim(a, lx, 1)
	e.entryAbsent(b, lx, 1)
	e.entryHolds(b, ly, 1, ey)
}

func objectOf400KiB(e *env) {
	key := e.dir + "k"
	data := payload(400<<10, 1)
	e.mustCreate(e.a, key, data)
	e.holds(e.b, key, data)
	e.remove(e.b, key)
	e.absent(e.a, key)
}

func bodiesOf8MiB(e *env) {
	key, log := e.dir+"k", e.dir+"l/"
	object, entry := payload(e.large, 2), payload(e.large, 3)
	e.mustCreate(e.a, key, object)
	e.holds(e.b, key, object)
	e.mustAppend(e.b, log, 1, entry)
	e.entryHolds(e.a, log, 1, entry)
	e.remove(e.a, key)
	e.trim(e.b, log, 1)
	e.absent(e.b, key)
	e.entryAbsent(e.a, log, 1)
}

func seenThroughTheOther(e *env) {
	log := e.dir + "l/"
	for i := range 20 {
		w, r := e.client(i), e.client(i+1)
		key, index := fmt.Sprintf("%sk%d", e.dir, i), uint64(i+1)
		d1, d2, d3 := e.data("one"), e.data("two"), e.data("entry")
		tag := e.mustCreate(w, key, d1)
		e.holds(r, key, d1)
		e.mustReplace(w, key, d2, tag, "create")
		e.holds(r, key, d2)
		e.mustAppend(w, log, index, d3)
		e.entryHolds(r, log, index, d3)
		e.remove(w, key)
		e.absent(r, key)
		e.trim(w, log, index)
		e.entryAbsent(r, log, index)
	}
}
