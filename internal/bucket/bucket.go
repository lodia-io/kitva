// Package bucket is what Kitva asks of an object store: whole objects, and two conditional writes.
package bucket

import (
	"context"
	"errors"
)

var (
	ErrNotFound     = errors.New("bucket: no such object")
	ErrPrecondition = errors.New("bucket: the condition of the write did not hold")
)

type Bucket interface {
	// Get returns an object and the tag a later PutIfMatch names.
	Get(ctx context.Context, key string) (data []byte, tag string, err error)
	// PutIfAbsent creates an object, or fails with ErrPrecondition when the key exists.
	PutIfAbsent(ctx context.Context, key string, data []byte) (tag string, err error)
	// PutIfMatch replaces the object that has the tag, or fails with ErrPrecondition.
	PutIfMatch(ctx context.Context, key string, data []byte, tag string) (newTag string, err error)
	// List returns the keys under prefix that sort after the key named, in order.
	List(ctx context.Context, prefix, after string) ([]string, error)
	Delete(ctx context.Context, keys ...string) error
}
