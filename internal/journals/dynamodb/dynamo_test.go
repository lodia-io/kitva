package dynamodb

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"go.kitva.io/kitva/internal/journals/s3"
	"go.kitva.io/kitva/journal"
)

func TestDynamoLargeObject(t *testing.T) {
	table, name := os.Getenv("KITVA_TEST_DYNAMODB_TABLE"), os.Getenv("KITVA_TEST_S3_BUCKET")
	if table == "" || name == "" {
		t.Skip("KITVA_TEST_DYNAMODB_TABLE and KITVA_TEST_S3_BUCKET name a table and a bucket")
	}
	bucket, err := s3.New(t.Context(), "", name)
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(t.Context(), table, bucket)
	if err != nil {
		t.Fatal(err)
	}
	dir := fmt.Sprintf("test/%d/", time.Now().UnixNano())
	big := bytes.Repeat([]byte("x"), itemMax+1)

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
