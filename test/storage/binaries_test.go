package storage

import (
	"debug/buildinfo"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
)

const fixture = "./testdata/results"

var fixtureTests = []string{"TestFails", "TestFirst", "TestSkips"}

func buildFixture(t *testing.T, tags string) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "results.test")
	if err := Go(t.Context(), ".", "test", "-c", "-tags", tags, "-o", out, fixture); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestCheckNoServer(t *testing.T) {
	symbol := "go.kitva.io/kitva/test/storage/testdata/results.TestFirst"
	clean := buildFixture(t, "")
	notBinary := filepath.Join(t.TempDir(), "text")
	if err := os.WriteFile(notBinary, []byte("not a binary"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, binary, symbol, want string
	}{
		{name: "a binary without the server", binary: clean, symbol: symbol},
		{name: "a binary that holds embed.StartEtcd", binary: buildFixture(t, "start"), symbol: symbol, want: "holds etcd's server constructor"},
		{name: "a binary that holds etcdserver.NewServer", binary: buildFixture(t, "server"), symbol: symbol, want: "holds etcd's server constructor"},
		{name: "a binary without the symbol asked for", binary: clean, symbol: "no.such.Symbol", want: "lists no no.such.Symbol"},
		{name: "a file that nm cannot read", binary: notBinary, symbol: symbol, want: "go tool nm failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckNoServer(t.Context(), tc.binary, tc.symbol)
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("got %v, want a refusal holding %q", err, tc.want)
			}
		})
	}
}

func TestRunPackage(t *testing.T) {
	binary := buildFixture(t, "")
	dir, err := filepath.Abs(filepath.FromSlash(fixture))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		env    []string
		status int
		events []Event
	}{
		{name: "tests that pass and skip", events: []Event{{Action: "pass", Test: "TestFirst"}, {Action: "skip", Test: "TestSkips/skipped"}, {Action: "pass", Test: "TestFails"}}},
		{name: "a test that fails", env: []string{"FIXTURE=fail"}, status: 1, events: []Event{{Action: "fail", Test: "TestFails"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := RunPackage(t.Context(), binary, dir, "fixture", tc.env...)
			if err != nil {
				t.Fatal(err)
			}
			if r.Package != "fixture" || r.Status != tc.status {
				t.Fatalf("got package %q and status %d, want fixture and %d", r.Package, r.Status, tc.status)
			}
			if listed := slices.Sorted(slices.Values(r.Listed)); !slices.Equal(listed, fixtureTests) {
				t.Fatalf("listed %q, want %q", listed, fixtureTests)
			}
			for _, want := range tc.events {
				if !slices.ContainsFunc(r.Events, func(e Event) bool { return e.Action == want.Action && e.Test == want.Test }) {
					t.Fatalf("no %s event of %s in %v", want.Action, want.Test, r.Events)
				}
			}
		})
	}
}

func TestKitvaIsBuiltWithTheRaceDetector(t *testing.T) {
	out := filepath.Join(t.TempDir(), "kitva")
	if err := BuildKitva(t.Context(), filepath.Join("..", ".."), out); err != nil {
		t.Fatal(err)
	}
	info, err := buildinfo.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(info.Settings, func(s debug.BuildSetting) bool { return s.Key == "-race" })
	if i < 0 || info.Settings[i].Value != "true" {
		t.Fatalf("kitva's build settings are %v, want -race=true", info.Settings)
	}
}
