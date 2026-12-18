package journaltest

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

func entriesApart(e *env) {
	a, b := e.a, e.b

	bare := e.dir + "bare/"
	for i := uint64(1); i <= 5; i++ {
		e.appendAs("rule 11", a, bare, i, e.data("entry"))
	}
	for _, dir := range []string{bare + "checkpoint/", bare + "pins/"} {
		if keys := e.list(b, dir); len(keys) > 0 {
			e.fail("a list of %s, which holds no object, holds %s: an entry is in it", e.rel(dir), some(e.rels(keys)))
		}
	}

	kept := e.dir + "kept/"
	checkpoint := func(i uint64) string { return fmt.Sprintf("%scheckpoint/%020d", kept, i) }
	pin := kept + "pins/p"
	entries, objects, parts, partKeys := map[uint64][]byte{}, map[uint64][]byte{}, map[uint64][]byte{}, map[uint64]string{}
	var want []string
	for i := uint64(1); i <= 5; i++ {
		entries[i], objects[i], parts[i] = e.data("entry"), e.data("object"), e.data("part")
		sum := sha256.Sum256(parts[i])
		partKeys[i] = checkpoint(i) + "." + hex.EncodeToString(sum[:])
		e.appendAs("rule 11", b, kept, i, entries[i])
		e.createAs("rule 11", a, partKeys[i], parts[i])
		e.createAs("rule 11", a, checkpoint(i), objects[i])
		want = append(want, checkpoint(i), partKeys[i])
	}
	pinned := e.data("pin")
	e.createAs("rule 11", a, pin, pinned)
	for i := uint64(1); i <= 5; i++ {
		e.holds(b, checkpoint(i), objects[i])
		e.holds(b, partKeys[i], parts[i])
		e.entryHolds(a, kept, i, entries[i])
	}
	e.sameKeys(b, kept+"checkpoint/", want, nil)
	e.sameKeys(a, kept+"pins/", []string{pin}, nil)
	e.remove(a, checkpoint(3), partKeys[3])
	e.entryHolds(b, kept, 3, entries[3])
	e.trim(b, kept, 4)
	e.holds(a, checkpoint(4), objects[4])
	e.holds(a, partKeys[4], parts[4])
	e.entryHolds(a, kept, 5, entries[5])
	e.holds(b, checkpoint(5), objects[5])

	logs := []string{e.dir + "x/", e.dir + "x/y/", e.dir + "z/"}
	own := make([][]byte, len(logs))
	for i, log := range logs {
		own[i] = e.data("own")
		e.appendAs("rule 11", e.client(i), log, 1, own[i])
	}
	for i, log := range logs {
		e.entryHolds(e.client(i+1), log, 1, own[i])
	}
	e.refusedAppend(b, logs[0], 1, e.data("again"))
	e.trim(a, logs[0], 1)
	e.entryAbsent(b, logs[0], 1)
	for i := 1; i < len(logs); i++ {
		e.entryHolds(b, logs[i], 1, own[i])
	}
}
