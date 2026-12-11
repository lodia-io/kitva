package storage

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestVersion(t *testing.T) {
	for _, tc := range []struct {
		name, goMod, want, wantErr string
	}{
		{name: "a requirement", goMod: "module m\n\nrequire (\n\t" + Module + " v1.2.3\n\texample.com/x v1.5.6\n)\n", want: "v1.2.3"},
		{name: "no requirement", goMod: "module m\n\nrequire example.com/x v1.5.6\n", wantErr: "requires no " + Module},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "go.mod")
			if err := os.WriteFile(path, []byte(tc.goMod), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := Version(path)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("got %v, want an error holding %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("got %q, %v, want %q", got, err, tc.want)
			}
		})
	}
}

func TestCheckPin(t *testing.T) {
	path := filepath.Join(t.TempDir(), "upstream.go")
	if err := os.WriteFile(path, []byte("upstream"), 0o600); err != nil {
		t.Fatal(err)
	}
	pinned, err := SHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckPin(path, pinned); err != nil {
		t.Fatalf("the pinned file was refused: %v", err)
	}
	if err := os.WriteFile(path, []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckPin(path, pinned); err == nil || !strings.Contains(err.Error(), "test_server.go changed") {
		t.Fatalf("got %v, want a refusal of a changed file", err)
	}
}

func TestPrepareSwapsUpstreamsFileAtItsPin(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "apiserver")
	if err := Prepare(t.Context(), ".", dst, UpstreamSHA256); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dst, SwappedFile))
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(filepath.Join("testserver", "test_server.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatal("the swapped file is not testserver/test_server.go")
	}
	if _, err := os.Stat(filepath.Join(dst, "pkg", "storage", "etcd3", "store.go")); err != nil {
		t.Fatalf("the rest of the module was not copied: %v", err)
	}
}

func TestPrepareRefusesAnotherPinAndSwapsNothing(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "apiserver")
	err := Prepare(t.Context(), ".", dst, strings.Repeat("0", len(UpstreamSHA256)))
	if err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("got %v, want a refusal of a file that is not at the pin", err)
	}
	got, err := SHA256(filepath.Join(dst, SwappedFile))
	if err != nil {
		t.Fatal(err)
	}
	if got != UpstreamSHA256 {
		t.Fatalf("the copy's %s has sha256 %s after the refusal, want upstream's %s", SwappedFile, got, UpstreamSHA256)
	}
}
