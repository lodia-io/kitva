package journaltest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"go.kitva.io/kitva/journal"
)

func cancelledWrites(e *env) {
	delays := []time.Duration{0, 100 * time.Microsecond, time.Millisecond, 5 * time.Millisecond, 20 * time.Millisecond, 60 * time.Millisecond}
	body, old := payload(8<<20, 4), e.data("old")
	log := e.dir + "l/"
	var again []func()
	for i, delay := range delays {
		created, replaced, index := fmt.Sprintf("%sc%d", e.dir, i), fmt.Sprintf("%sr%d", e.dir, i), uint64(i+1)

		e.trackKey(created)
		err := cancelAfter(e.ctx, delay, func(ctx context.Context) error {
			_, err := e.a.Create(ctx, created, body)
			return err
		})
		e.cancelledAnswer("a create of the absent "+e.rel(created), err, func() bool { return e.holdsBody(created, body) })
		again = append(again, func() { e.objectWhole(e.client(i), created, nil, body) })

		tag := e.mustCreate(e.a, replaced, old)
		err = cancelAfter(e.ctx, delay, func(ctx context.Context) error {
			_, err := e.a.Replace(ctx, replaced, body, tag)
			return err
		})
		e.cancelledAnswer("a replace of "+e.rel(replaced), err, func() bool { return e.holdsBody(replaced, body) })
		again = append(again, func() { e.objectWhole(e.client(i), replaced, old, body) })

		e.trackEntry(log, index)
		err = cancelAfter(e.ctx, delay, func(ctx context.Context) error {
			return e.a.Append(ctx, log, index, body)
		})
		e.cancelledAnswer(fmt.Sprintf("an append of the absent entry %d of %s", index, e.rel(log)), err, func() bool {
			got, err := e.read(e.b, log, index)
			return err == nil && bytes.Equal(got, body)
		})
		again = append(again, func() { e.entryWhole(e.client(i), log, index, body) })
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

// cancelledAnswer fails an answer that a cancelled call may not give: not found, or refused when reading finds no
// write of the kit's there, since a refusal may be the call's own write whose answer was lost.
func (e *env) cancelledAnswer(what string, err error, landed func() bool) {
	switch {
	case errors.Is(err, journal.ErrNotFound):
		e.failAs("rule 1", "%s, cancelled, answered not found, which that call never answers: %v", what, err)
	case errors.Is(err, journal.ErrRefused) && !landed():
		e.failAs("rule 2", "%s, cancelled, answered refused and reading finds no write of the kit's there: a cancelled call is not known", what)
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
