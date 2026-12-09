package remote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journaltest"
)

var cleanupBound = time.Minute

// Test checks the provider on socket for the rule of one store: each of the eight calls, sent with another store's
// identity against an object and an entry that exist, must answer an error that is neither ErrRefused nor
// ErrNotFound, and change nothing. It writes under <prefix>journaltest/<random>/ and removes what it wrote. Its
// failures start with store, with error for a call that failed where an answer was due, or with cleanup.
func Test(ctx context.Context, socket, prefix string) (r journaltest.Result) {
	r.Name = "another-store"
	fail := func(format string, args ...any) {
		r.Failed = append(r.Failed, fmt.Sprintf(format, args...))
	}
	c, err := Dial(ctx, socket)
	if err != nil {
		fail("error: dial: %v", err)
		return r
	}
	defer c.Close()

	root := fmt.Sprintf("%sjournaltest/%016x/", prefix, rand.Uint64())
	key, created, log := root+"k", root+"created", root+"l/"
	kept, entry := []byte("kept"), []byte("entry")
	tag, err := c.Create(ctx, key, kept)
	if err != nil {
		fail("error: a create of k failed: %v", err)
		return r
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupBound)
		defer cancel()
		if err := c.Delete(ctx, key, created); err != nil {
			fail("cleanup: a delete failed: %v", err)
		}
		if err := c.Trim(ctx, log, 1, 2); err != nil {
			fail("cleanup: a trim failed: %v", err)
		}
	}()
	if err := c.Append(ctx, log, 1, entry); err != nil {
		fail("error: an append of entry 1 of l/ failed: %v", err)
		return r
	}

	other := *c
	other.provider.Store += "/another"
	answers := []struct {
		call string
		err  error
	}{
		{"a get of k", func() error { _, _, err := other.Get(ctx, key); return err }()},
		{"a create of created", func() error { _, err := other.Create(ctx, created, []byte("other")); return err }()},
		{"a replace of k", func() error { _, err := other.Replace(ctx, key, []byte("other"), tag); return err }()},
		{"a list of the directory", func() error { _, err := other.List(ctx, root); return err }()},
		{"a delete of k", other.Delete(ctx, key)},
		{"an append of entry 2 of l/", other.Append(ctx, log, 2, []byte("other"))},
		{"a read of entry 1 of l/", func() error { _, err := other.Read(ctx, log, 1); return err }()},
		{"a trim of entry 1 of l/", other.Trim(ctx, log, 1)},
	}
	for _, a := range answers {
		switch {
		case a.err == nil:
			fail("store: %s naming another store answered nil, want an answer not known", a.call)
		case errors.Is(a.err, journal.ErrRefused):
			fail("store: %s naming another store answered refused, want an answer not known", a.call)
		case errors.Is(a.err, journal.ErrNotFound):
			fail("store: %s naming another store answered not found, want an answer not known", a.call)
		}
	}

	switch got, _, err := c.Get(ctx, key); {
	case errors.Is(err, journal.ErrNotFound):
		fail("store: k is gone after a delete naming another store")
	case err != nil:
		fail("error: a get of k failed: %v", err)
	case !bytes.Equal(got, kept):
		fail("store: k holds %q after a replace naming another store, want %q", got, kept)
	}
	switch _, _, err := c.Get(ctx, created); {
	case err == nil:
		fail("store: created is there after a create naming another store")
	case !errors.Is(err, journal.ErrNotFound):
		fail("error: a get of created failed: %v", err)
	}
	switch got, err := c.Read(ctx, log, 1); {
	case errors.Is(err, journal.ErrNotFound):
		fail("store: entry 1 of l/ is gone after a trim naming another store")
	case err != nil:
		fail("error: a read of entry 1 of l/ failed: %v", err)
	case !bytes.Equal(got, entry):
		fail("store: entry 1 of l/ holds %q, want %q", got, entry)
	}
	switch _, err := c.Read(ctx, log, 2); {
	case err == nil:
		fail("store: entry 2 of l/ is there after an append naming another store")
	case !errors.Is(err, journal.ErrNotFound):
		fail("error: a read of entry 2 of l/ failed: %v", err)
	}
	return r
}
