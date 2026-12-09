package journals

import (
	"os"
	"testing"

	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/journaltest"
)

func TestTheKitPassesOnTheJournalOfTheEnvironment(t *testing.T) {
	raw := os.Getenv("KITVA_TEST_JOURNAL")
	if raw == "" {
		t.Skip("KITVA_TEST_JOURNAL names a journal to check")
	}
	u := parsed(t, raw)
	if u.Scheme == "mem" {
		t.Skip("the kit runs on the memory journal in its own package")
	}
	open := func() journal.Journal {
		opened, err := Open(t.Context(), u)
		if err != nil {
			t.Fatal(err)
		}
		return opened.Journal
	}
	for _, r := range journaltest.Test(t.Context(), u.Prefix, open) {
		t.Run(r.Name, func(t *testing.T) {
			for _, f := range r.Retried {
				t.Log(f)
			}
			for _, f := range r.Failed {
				t.Error(f)
			}
		})
	}
}
