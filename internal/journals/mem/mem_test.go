package mem

import (
	"testing"

	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journaltest"
)

func TestWritingIntoWhatAReadReturnedChangesNothingStored(t *testing.T) {
	m := New()
	ctx := t.Context()
	if _, err := m.Create(ctx, "k", []byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := m.Append(ctx, "l/", 1, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	data, _, err := m.Get(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 'X'
	entry, err := m.Read(ctx, "l/", 1)
	if err != nil {
		t.Fatal(err)
	}
	entry[0] = 'Y'
	object, _, _ := m.Get(ctx, "k")
	entry, _ = m.Read(ctx, "l/", 1)
	if string(object) != "abc" || string(entry) != "abc" {
		t.Errorf("after writing into the slices Get and Read returned, the object holds %q and the entry %q", object, entry)
	}
}

func TestTheKitPassesOnTheMemoryJournal(t *testing.T) {
	m := New()
	journaltest.Run(t, func() journal.Journal { return m })
}
