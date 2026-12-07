package bucket

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"sync"
)

// Memory is a bucket in memory with the conditional writes of S3, for tests. As on S3, an object's tag is a
// digest of its content, so writing the same bytes again leaves the tag as it was.
// Before, when set, runs ahead of every call and may fail it; After runs once the call has taken effect and
// may turn its answer into an error, which is a write whose answer was lost.
type Memory struct {
	mu      sync.Mutex
	objects map[string]memObject
	Before  func(op, key string) error
	After   func(op, key string) error
}

type memObject struct {
	data []byte
	tag  string
}

func NewMemory() *Memory { return &Memory{objects: map[string]memObject{}} }

func (m *Memory) call(op, key string, do func() error) error {
	if m.Before != nil {
		if err := m.Before(op, key); err != nil {
			return err
		}
	}
	m.mu.Lock()
	err := do()
	m.mu.Unlock()
	if err == nil && m.After != nil {
		return m.After(op, key)
	}
	return err
}

func (m *Memory) store(key string, data []byte) string {
	sum := sha256.Sum256(data)
	tag := hex.EncodeToString(sum[:])
	m.objects[key] = memObject{data: append([]byte(nil), data...), tag: tag}
	return tag
}

func (m *Memory) Get(_ context.Context, key string) (data []byte, tag string, err error) {
	err = m.call("get", key, func() error {
		o, ok := m.objects[key]
		if !ok {
			return ErrNotFound
		}
		data, tag = o.data, o.tag
		return nil
	})
	return data, tag, err
}

func (m *Memory) PutIfAbsent(_ context.Context, key string, data []byte) (tag string, err error) {
	err = m.call("create", key, func() error {
		if _, ok := m.objects[key]; ok {
			return ErrPrecondition
		}
		tag = m.store(key, data)
		return nil
	})
	return tag, err
}

func (m *Memory) PutIfMatch(_ context.Context, key string, data []byte, old string) (tag string, err error) {
	err = m.call("replace", key, func() error {
		if o, ok := m.objects[key]; !ok || o.tag != old {
			return ErrPrecondition
		}
		tag = m.store(key, data)
		return nil
	})
	return tag, err
}

func (m *Memory) List(_ context.Context, prefix, after string) (keys []string, err error) {
	err = m.call("list", prefix, func() error {
		for key := range m.objects {
			if strings.HasPrefix(key, prefix) && key > after {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		return nil
	})
	return keys, err
}

func (m *Memory) Delete(_ context.Context, keys ...string) error {
	return m.call("delete", strings.Join(keys, ","), func() error {
		for _, key := range keys {
			delete(m.objects, key)
		}
		return nil
	})
}
