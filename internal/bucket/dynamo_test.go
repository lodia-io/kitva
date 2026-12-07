package bucket

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestDynamoLargeObject(t *testing.T) {
	table, name := os.Getenv("KITVA_TEST_DYNAMODB_TABLE"), os.Getenv("KITVA_TEST_S3_BUCKET")
	if table == "" || name == "" {
		t.Skip("KITVA_TEST_DYNAMODB_TABLE and KITVA_TEST_S3_BUCKET name a table and a bucket")
	}
	s3, err := NewS3(t.Context(), "", name)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewDynamo(t.Context(), table, s3)
	if err != nil {
		t.Fatal(err)
	}
	dir := fmt.Sprintf("test/%d/", time.Now().UnixNano())
	big := bytes.Repeat([]byte("x"), itemMax+1)

	tag, err := b.PutIfAbsent(t.Context(), dir+"a", big)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.PutIfAbsent(t.Context(), dir+"a", []byte("y")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("a second create: %v", err)
	}
	data, got, err := b.Get(t.Context(), dir+"a")
	if err != nil || got != tag || !bytes.Equal(data, big) {
		t.Fatalf("get: %d bytes, tag %q of %q, %v", len(data), got, tag, err)
	}
	if _, err := b.PutIfMatch(t.Context(), dir+"a", []byte("small"), tag); err != nil {
		t.Fatal(err)
	}
	if keys, err := s3.List(t.Context(), "large/"+dir, ""); err != nil || len(keys) != 0 {
		t.Fatalf("the replaced object stays in the bucket: %v %v", keys, err)
	}
	if _, err := b.PutIfAbsent(t.Context(), dir+"b", big); err != nil {
		t.Fatal(err)
	}
	if keys, err := b.List(t.Context(), dir, dir+"a"); err != nil || len(keys) != 1 || keys[0] != dir+"b" {
		t.Fatalf("list after a: %v %v", keys, err)
	}
	if err := b.Delete(t.Context(), dir+"a", dir+"b"); err != nil {
		t.Fatal(err)
	}
	if keys, err := s3.List(t.Context(), "large/"+dir, ""); err != nil || len(keys) != 0 {
		t.Fatalf("a deleted object stays in the bucket: %v %v", keys, err)
	}
	if _, _, err := b.Get(t.Context(), dir+"b"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get after delete: %v", err)
	}
}
