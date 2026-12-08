package journals

import (
	"context"
	"errors"
	"maps"
	"testing"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/journal"
)

func TestAbsentGetsAndReadsAreCountedAsRequestsAndNotAsFailures(t *testing.T) {
	ctx := context.Background()
	c := &Counted{Journal: mem.New()}
	for range 3 {
		if _, _, err := c.Get(ctx, "k"); !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("get: %v", err)
		}
		if _, err := c.Read(ctx, "l/", 1); !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("read: %v", err)
		}
	}
	if c.Gets.Load() != 3 || c.Reads.Load() != 3 {
		t.Errorf("%d gets and %d reads, want 3 and 3", c.Gets.Load(), c.Reads.Load())
	}
	if got := c.Failed(); len(got) != 0 {
		t.Errorf("failed: %v, want none", got)
	}
	times := c.Times()
	for _, op := range []string{"get", "read"} {
		var n int64
		for _, k := range times[op] {
			n += k
		}
		if n != 3 {
			t.Errorf("%d %ss timed, want 3", n, op)
		}
	}
}

type failing struct {
	journal.Journal
	err error
}

func (f failing) Get(context.Context, string) ([]byte, string, error)  { return nil, "", f.err }
func (f failing) Read(context.Context, string, uint64) ([]byte, error) { return nil, f.err }

func TestRefusalsAndAnswersNotKnownAreStillCountedAsFailures(t *testing.T) {
	ctx := context.Background()
	c := &Counted{Journal: mem.New()}
	if _, err := c.Create(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Create(ctx, "k", []byte("w")); !errors.Is(err, journal.ErrRefused) {
		t.Fatalf("a second create: %v", err)
	}
	if err := c.Append(ctx, "l/", 1, []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := c.Append(ctx, "l/", 1, []byte("w")); !errors.Is(err, journal.ErrRefused) {
		t.Fatalf("a second append: %v", err)
	}
	c.Journal = failing{Journal: c.Journal, err: errors.New("the store answered 503")}
	if _, _, err := c.Get(ctx, "k"); err == nil {
		t.Fatal("get answered nil")
	}
	if _, err := c.Read(ctx, "l/", 1); err == nil {
		t.Fatal("read answered nil")
	}
	want := map[[2]string]int64{{"create", "412"}: 1, {"append", "412"}: 1, {"get", "transport"}: 1, {"read", "transport"}: 1}
	if got := c.Failed(); !maps.Equal(got, want) {
		t.Errorf("failed: %v, want %v", got, want)
	}
}
