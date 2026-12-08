package dynamodb_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"go.kitva.io/kitva/internal/journals"
	"go.kitva.io/kitva/journal"
)

func TestDynamoLargeObject(t *testing.T) {
	raw := os.Getenv("KITVA_TEST_JOURNAL")
	if !strings.HasPrefix(raw, "dynamodb://") {
		t.Skip("KITVA_TEST_JOURNAL names a table and its bucket as dynamodb://<table>?bucket=<bucket>")
	}
	u, err := journals.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	table, err := journals.Open(t.Context(), u)
	if err != nil {
		t.Fatal(err)
	}
	b := table.Journal
	large, err := journals.Open(t.Context(), &journals.URL{Scheme: "s3", Name: u.Params["bucket"],
		Params: map[string]string{"endpoint": u.Params["bucket_endpoint"], "region": u.Params["region"]}})
	if err != nil {
		t.Fatal(err)
	}
	bucket := large.Journal
	dir := fmt.Sprintf("%stest/%d/", u.Prefix, time.Now().UnixNano())
	big := bytes.Repeat([]byte("x"), 400<<10)

	tag, err := b.Create(t.Context(), dir+"a", big)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Create(t.Context(), dir+"a", []byte("y")); !errors.Is(err, journal.ErrRefused) {
		t.Fatalf("a second create: %v", err)
	}
	data, got, err := b.Get(t.Context(), dir+"a")
	if err != nil || got != tag || !bytes.Equal(data, big) {
		t.Fatalf("get: %d bytes, tag %q of %q, %v", len(data), got, tag, err)
	}
	if _, err := b.Replace(t.Context(), dir+"a", []byte("small"), tag); err != nil {
		t.Fatal(err)
	}
	if keys, err := bucket.List(t.Context(), "large/"+dir); err != nil || len(keys) != 0 {
		t.Fatalf("the replaced object stays in the bucket: %v %v", keys, err)
	}
	if _, err := b.Create(t.Context(), dir+"b", big); err != nil {
		t.Fatal(err)
	}
	if keys, err := b.List(t.Context(), dir); err != nil || !slices.Equal(slices.Sorted(slices.Values(keys)), []string{dir + "a", dir + "b"}) {
		t.Fatalf("list: %v %v", keys, err)
	}
	if err := b.Delete(t.Context(), dir+"a", dir+"b"); err != nil {
		t.Fatal(err)
	}
	if err := b.Append(t.Context(), dir, 1, big); err != nil {
		t.Fatal(err)
	}
	if err := b.Append(t.Context(), dir, 1, []byte("y")); !errors.Is(err, journal.ErrRefused) {
		t.Fatalf("a second append: %v", err)
	}
	if data, err := b.Read(t.Context(), dir, 1); err != nil || !bytes.Equal(data, big) {
		t.Fatalf("read: %d bytes, %v", len(data), err)
	}
	if keys, err := b.List(t.Context(), dir+"log/"); err != nil || len(keys) != 0 {
		t.Fatalf("a list holds entries: %v %v", keys, err)
	}
	if err := b.Trim(t.Context(), dir, 1); err != nil {
		t.Fatal(err)
	}
	if keys, err := bucket.List(t.Context(), "large/"+dir); err != nil || len(keys) != 0 {
		t.Fatalf("a deleted object or a trimmed entry stays in the bucket: %v %v", keys, err)
	}
	if _, _, err := b.Get(t.Context(), dir+"b"); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("get after delete: %v", err)
	}
	if _, err := b.Read(t.Context(), dir, 1); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("read after trim: %v", err)
	}
}
