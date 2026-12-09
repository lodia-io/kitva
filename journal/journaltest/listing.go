package journaltest

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"sync"

	"go.kitva.io/kitva/journal"
)

func listing(e *env) {
	many(e)
	siblings(e)
	asYouGo(e)
}

func many(e *env) {
	dir := e.dir + "many/"
	names := make([]string, e.listed)
	for i := range names {
		names[i] = fmt.Sprintf("%so%05d", dir, i)
	}
	var wg sync.WaitGroup
	for w := range 8 {
		e.spawn(&wg, func() {
			for i := w; i < len(names); i += 8 {
				e.mustCreate(e.client(w), names[i], bytes.Repeat([]byte(names[i]+"|"), 1024/(len(names[i])+1)+1)[:1024])
			}
		})
	}
	wg.Wait()
	e.abortIfFailed()

	var gone, want []string
	for i, name := range names {
		if i%25 == 0 {
			gone = append(gone, name)
		} else {
			want = append(want, name)
		}
	}
	for batch := range slices.Chunk(gone, 100) {
		e.remove(e.b, batch...)
	}
	for _, j := range []journal.Journal{e.a, e.b} {
		e.sameKeys(j, dir, want, gone)
	}
}

func siblings(e *env) {
	dir := e.dir + "siblings/"
	under := func(d string, names ...string) []string {
		var keys []string
		for _, n := range names {
			keys = append(keys, d+n)
		}
		return keys
	}
	a, ab := under(dir+"a/", "x1", "x2"), under(dir+"ab/", "y1", "y2")
	underscore, dot, abc := under(dir+"a_c/", "u1"), under(dir+"a.c/", "d1"), under(dir+"abc/", "z1")
	for i, key := range slices.Concat(ab, a, abc, underscore, dot) {
		e.mustCreate(e.client(i), key, e.data("sibling"))
	}
	e.sameKeys(e.b, dir+"a/", a, nil)
	e.sameKeys(e.a, dir+"ab/", ab, nil)
	e.sameKeys(e.b, dir+"a_c/", underscore, nil)
	e.sameKeys(e.a, dir+"a.c/", dot, nil)
	e.sameKeys(e.b, dir+"abc/", abc, nil)
}

func asYouGo(e *env) {
	dir := e.dir + "as-you-go/"
	var live []string
	for i := range 20 {
		w, r := e.client(i), e.client(i+1)
		key := fmt.Sprintf("%sk%02d", dir, i)
		e.mustCreate(w, key, e.data("object"))
		live = append(live, key)
		e.sameKeys(r, dir, live, nil)
		if i > 0 {
			e.remove(r, live[0])
			e.sameKeys(w, dir, live[1:], live[:1])
			live = live[1:]
		}
	}
}

func (e *env) sameKeys(j journal.Journal, dir string, want, deleted []string) {
	e.whole(e.rule, "a list of "+e.rel(dir), e.list(j, dir), want, deleted)
}

func (e *env) whole(rule, what string, got, want, deleted []string) {
	count := map[string]int{}
	for _, k := range got {
		count[k]++
	}
	known := map[string]bool{}
	var missing, listedDeleted, strangers, twice []string
	for _, k := range want {
		known[k] = true
		if count[k] == 0 {
			missing = append(missing, e.rel(k))
		}
	}
	for _, k := range deleted {
		known[k] = true
		if count[k] > 0 && len(e.mayHold(name{key: k})) == 0 {
			listedDeleted = append(listedDeleted, e.rel(k))
		}
	}
	for k, n := range count {
		if n > 1 {
			twice = append(twice, e.rel(k))
		}
		if !known[k] && len(e.mayHold(name{key: k})) == 0 {
			strangers = append(strangers, e.rel(k))
		}
	}
	slices.Sort(strangers)
	slices.Sort(twice)
	var seen []string
	for _, f := range []struct {
		what string
		keys []string
	}{
		{"misses", missing}, {"lists the deleted", listedDeleted}, {"lists what was never created there", strangers}, {"lists twice", twice},
	} {
		if len(f.keys) > 0 {
			seen = append(seen, fmt.Sprintf("%s %d (%s)", f.what, len(f.keys), some(f.keys)))
		}
	}
	if len(seen) > 0 {
		e.failAs(rule, "%s holds %d keys, want %d: %s", what, len(got), len(want), strings.Join(seen, "; "))
	}
}
