package journaltest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"go.kitva.io/kitva/journal"
)

// cancelledCalls cancels each of the eight calls at several points of its course. A cancelled call is not known: it
// may answer anything but a refusal or a not found that no write of the kit's explains, and a nil answer must hold as
// for any call.
func cancelledCalls(e *env) {
	delays := []time.Duration{0, 100 * time.Microsecond, time.Millisecond, 5 * time.Millisecond, 20 * time.Millisecond, 60 * time.Millisecond}
	body, old := payload(e.large, 4), e.data("old")
	log, trimmed := e.dir+"l/", e.dir+"t/"
	big, bigLog, listed := e.dir+"big", e.dir+"b/", e.dir+"listed/"
	e.mustCreate(e.a, big, body)
	e.mustAppend(e.a, bigLog, 1, body)
	var names []string
	for i := range 3 {
		names = append(names, fmt.Sprintf("%sk%d", listed, i))
		e.mustCreate(e.a, names[i], e.data("listed"))
	}
	var again []func()
	for i, delay := range delays {
		created, replaced, deleted, index := fmt.Sprintf("%sc%d", e.dir, i), fmt.Sprintf("%sr%d", e.dir, i), fmt.Sprintf("%sd%d", e.dir, i), uint64(i+1)

		e.trackKey(created)
		err := cancelAfter(e.ctx, delay, func(ctx context.Context) error {
			_, err := e.a.Create(ctx, created, body)
			return err
		})
		e.cancelledWrite("a create of the absent "+e.rel(created), err, func() bool { return e.holdsBody(created, body) })
		again = append(again, func() { e.objectWhole(e.client(i), created, nil, body) })

		tag := e.mustCreate(e.a, replaced, old)
		err = cancelAfter(e.ctx, delay, func(ctx context.Context) error {
			_, err := e.a.Replace(ctx, replaced, body, tag)
			return err
		})
		e.cancelledWrite("a replace of "+e.rel(replaced), err, func() bool { return e.holdsBody(replaced, body) })
		again = append(again, func() { e.objectWhole(e.client(i), replaced, old, body) })

		e.trackEntry(log, index)
		err = cancelAfter(e.ctx, delay, func(ctx context.Context) error {
			return e.a.Append(ctx, log, index, body)
		})
		e.cancelledWrite(fmt.Sprintf("an append of the absent entry %d of %s", index, e.rel(log)), err, func() bool {
			got, err := e.read(e.b, log, index)
			return err == nil && bytes.Equal(got, body)
		})
		again = append(again, func() { e.entryWhole(e.client(i), log, index, body) })

		var got []byte
		err = cancelAfter(e.ctx, delay, func(ctx context.Context) (err error) {
			got, _, err = e.a.Get(ctx, big)
			return err
		})
		e.cancelledRead("a get of the existing "+e.rel(big), got, err, body)
		err = cancelAfter(e.ctx, delay, func(ctx context.Context) (err error) {
			got, err = e.a.Read(ctx, bigLog, 1)
			return err
		})
		e.cancelledRead("a read of the existing entry 1 of "+e.rel(bigLog), got, err, body)

		e.mustCreate(e.a, deleted, e.data("deleted"))
		err = cancelAfter(e.ctx, delay, func(ctx context.Context) error { return e.a.Delete(ctx, deleted) })
		e.cancelledRemoval("a delete of "+e.rel(deleted), err, func() bool {
			e.removed(name{key: deleted})
			_, ok := e.left(e.b, deleted)
			return ok
		})

		e.mustAppend(e.a, trimmed, index, e.data("trimmed"))
		err = cancelAfter(e.ctx, delay, func(ctx context.Context) error { return e.a.Trim(ctx, trimmed, index) })
		e.cancelledRemoval(fmt.Sprintf("a trim of entry %d of %s", index, e.rel(trimmed)), err, func() bool {
			e.removed(name{trimmed, index})
			_, ok := e.entryLeft(e.b, trimmed, index)
			return ok
		})

		var keys []string
		err = cancelAfter(e.ctx, delay, func(ctx context.Context) (err error) {
			keys, err = e.a.List(ctx, listed)
			return err
		})
		what := "a list of " + e.rel(listed) + ", cancelled,"
		e.never(what, err)
		if err == nil {
			e.whole("rule 8", what, keys, names, nil)
		}
	}
	for _, check := range again {
		check()
	}
	// a cancelled write may land after its call returned: read again once it has had time to
	time.Sleep(100 * time.Millisecond)
	for _, check := range again {
		check()
	}
}

func cancelAfter(ctx context.Context, delay time.Duration, call func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if delay == 0 {
		cancel()
	} else {
		defer time.AfterFunc(delay, cancel).Stop()
	}
	return call(ctx)
}

// cancelledWrite fails what a cancelled write may not answer: not found; refused when reading finds no write of the
// kit's there, since a refusal may be the call's own write whose answer was lost; and nil when reading does not find
// its bytes.
func (e *env) cancelledWrite(what string, err error, landed func() bool) {
	e.never(what+", cancelled,", err, journal.ErrRefused)
	switch {
	case errors.Is(err, journal.ErrRefused) && !landed():
		e.failAs("rule 2", "%s, cancelled, answered refused and reading finds no write of the kit's there: a cancelled call is not known", what)
	case err == nil && !landed():
		e.failAs("rule 1", "%s, cancelled, answered nil and reading does not find its bytes", what)
	}
}

func (e *env) cancelledRead(what string, got []byte, err error, want []byte) {
	e.never(what+", cancelled,", err, journal.ErrNotFound)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		e.failAs("rule 2", "%s, cancelled, answered not found: a cancelled call is not known", what)
	case err == nil && !bytes.Equal(got, want):
		e.fail("%s, cancelled, answered nil with %s", what, describe(got, want))
	}
}

func (e *env) cancelledRemoval(what string, err error, there func() bool) {
	e.never(what+", cancelled,", err)
	if err == nil && there() {
		e.failAs("rule 1", "%s, cancelled, answered nil and reading still finds it", what)
	}
}

func (e *env) holdsBody(key string, want []byte) bool {
	got, _, err := e.get(e.b, key)
	return err == nil && bytes.Equal(got, want)
}

func (e *env) objectWhole(j journal.Journal, key string, old, want []byte) {
	got, _, err := e.get(j, key)
	switch {
	case err != nil && old == nil:
	case err != nil:
		e.fail("a get of %s finds nothing after a replace cancelled midway: the old or the new bytes were due", e.rel(key))
	case bytes.Equal(got, want), old != nil && bytes.Equal(got, old):
	default:
		e.fail("a get of %s finds %s after a write cancelled midway: all or nothing was due", e.rel(key), describe(got, want))
	}
}

func (e *env) entryWhole(j journal.Journal, log string, index uint64, want []byte) {
	got, err := e.read(j, log, index)
	if err == nil && !bytes.Equal(got, want) {
		e.fail("a read of entry %d of %s finds %s after an append cancelled midway: all or nothing was due", index, e.rel(log), describe(got, want))
	}
}
