// Package mem is a journal in memory, for tests.
package mem

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"

	"go.kitva.io/kitva/journal"
)

// Journal keeps objects and logs in memory with the conditional writes of S3. As on S3, an object's tag is a
// digest of its content, so writing the same bytes again leaves the tag as it was. It lists in a random order.
// Before, when set, runs ahead of every call and may fail it; After runs once the call has taken effect and may
// turn its answer into an error, which is a write whose answer was lost.
type Journal struct {
	mu      sync.Mutex
	objects map[string]object
	logs    map[string]map[uint64][]byte
	Before  func(Call) error
	After   func(Call) error
}

// Call is what a hook is shown of a call: its operation, and its keys, the directory of a list, or its log and
// indexes, and the tag a replace names.
type Call struct {
	Op      string
	Keys    []string
	Log     string
	Indexes []uint64
	Tag     string
}

type object struct {
	data []byte
	tag  string
}

func New() *Journal {
	return &Journal{objects: map[string]object{}, logs: map[string]map[uint64][]byte{}}
}

func (m *Journal) call(c Call, do func() error) error {
	if m.Before != nil {
		if err := m.Before(c); err != nil {
			return err
		}
	}
	m.mu.Lock()
	err := do()
	m.mu.Unlock()
	if err == nil && m.After != nil {
		return m.After(c)
	}
	return err
}

func (m *Journal) store(key string, data []byte) string {
	sum := sha256.Sum256(data)
	tag := hex.EncodeToString(sum[:])
	m.objects[key] = object{data: append([]byte(nil), data...), tag: tag}
	return tag
}

func (m *Journal) Get(_ context.Context, key string) (data []byte, tag string, err error) {
	err = m.call(Call{Op: "get", Keys: []string{key}}, func() error {
		o, ok := m.objects[key]
		if !ok {
			return journal.ErrNotFound
		}
		data, tag = slices.Clone(o.data), o.tag
		return nil
	})
	return data, tag, err
}

func (m *Journal) Create(_ context.Context, key string, data []byte) (tag string, err error) {
	err = m.call(Call{Op: "create", Keys: []string{key}}, func() error {
		if _, ok := m.objects[key]; ok {
			return journal.ErrRefused
		}
		tag = m.store(key, data)
		return nil
	})
	return tag, err
}

func (m *Journal) Replace(_ context.Context, key string, data []byte, old string) (tag string, err error) {
	err = m.call(Call{Op: "replace", Keys: []string{key}, Tag: old}, func() error {
		if o, ok := m.objects[key]; !ok || o.tag != old {
			return journal.ErrRefused
		}
		tag = m.store(key, data)
		return nil
	})
	return tag, err
}

// List returns every object under dir, at every level below it.
func (m *Journal) List(_ context.Context, dir string) (keys []string, err error) {
	err = m.call(Call{Op: "list", Keys: []string{dir}}, func() error {
		for key := range m.objects {
			if strings.HasPrefix(key, dir) {
				keys = append(keys, key)
			}
		}
		rand.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
		return nil
	})
	return keys, err
}

func (m *Journal) Delete(_ context.Context, keys ...string) error {
	return m.call(Call{Op: "delete", Keys: keys}, func() error {
		for _, key := range keys {
			delete(m.objects, key)
		}
		return nil
	})
}

func (m *Journal) Append(_ context.Context, log string, index uint64, data []byte) error {
	return m.call(Call{Op: "append", Log: log, Indexes: []uint64{index}}, func() error {
		entries := m.logs[log]
		if entries == nil {
			entries = map[uint64][]byte{}
			m.logs[log] = entries
		}
		if _, ok := entries[index]; ok {
			return journal.ErrRefused
		}
		entries[index] = append([]byte(nil), data...)
		return nil
	})
}

func (m *Journal) Read(_ context.Context, log string, index uint64) (data []byte, err error) {
	err = m.call(Call{Op: "read", Log: log, Indexes: []uint64{index}}, func() error {
		e, ok := m.logs[log][index]
		if !ok {
			return journal.ErrNotFound
		}
		data = slices.Clone(e)
		return nil
	})
	return data, err
}

func (m *Journal) Trim(_ context.Context, log string, indexes ...uint64) error {
	return m.call(Call{Op: "trim", Log: log, Indexes: indexes}, func() error {
		for _, index := range indexes {
			delete(m.logs[log], index)
		}
		return nil
	})
}

// Indexes returns the indexes log holds, in order. It is for tests: the contract lists no log.
func (m *Journal) Indexes(log string) []uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []uint64
	for index := range m.logs[log] {
		out = append(out, index)
	}
	slices.Sort(out)
	return out
}
