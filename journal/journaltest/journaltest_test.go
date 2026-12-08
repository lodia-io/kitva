package journaltest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/journal"
)

type rogue struct {
	*mem.Journal
	onGet     func(ctx context.Context, key string) ([]byte, string, error)
	onCreate  func(ctx context.Context, key string, data []byte) (string, error)
	onReplace func(ctx context.Context, key string, data []byte, tag string) (string, error)
	onList    func(ctx context.Context, dir string) ([]string, error)
	onDelete  func(ctx context.Context, keys ...string) error
	onAppend  func(ctx context.Context, log string, index uint64, data []byte) error
	onRead    func(ctx context.Context, log string, index uint64) ([]byte, error)
	onTrim    func(ctx context.Context, log string, indexes ...uint64) error
}

func (r *rogue) Get(ctx context.Context, key string) ([]byte, string, error) {
	if r.onGet != nil {
		return r.onGet(ctx, key)
	}
	return r.Journal.Get(ctx, key)
}

func (r *rogue) Create(ctx context.Context, key string, data []byte) (string, error) {
	if r.onCreate != nil {
		return r.onCreate(ctx, key, data)
	}
	return r.Journal.Create(ctx, key, data)
}

func (r *rogue) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	if r.onReplace != nil {
		return r.onReplace(ctx, key, data, tag)
	}
	return r.Journal.Replace(ctx, key, data, tag)
}

func (r *rogue) List(ctx context.Context, dir string) ([]string, error) {
	if r.onList != nil {
		return r.onList(ctx, dir)
	}
	return r.Journal.List(ctx, dir)
}

func (r *rogue) Delete(ctx context.Context, keys ...string) error {
	if r.onDelete != nil {
		return r.onDelete(ctx, keys...)
	}
	return r.Journal.Delete(ctx, keys...)
}

func (r *rogue) Append(ctx context.Context, log string, index uint64, data []byte) error {
	if r.onAppend != nil {
		return r.onAppend(ctx, log, index, data)
	}
	return r.Journal.Append(ctx, log, index, data)
}

func (r *rogue) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	if r.onRead != nil {
		return r.onRead(ctx, log, index)
	}
	return r.Journal.Read(ctx, log, index)
}

func (r *rogue) Trim(ctx context.Context, log string, indexes ...uint64) error {
	if r.onTrim != nil {
		return r.onTrim(ctx, log, indexes...)
	}
	return r.Journal.Trim(ctx, log, indexes...)
}

var errUnknown = errors.New("the store answered 503")

func firstTime() func(...any) bool {
	var mu sync.Mutex
	seen := map[string]bool{}
	return func(parts ...any) bool {
		mu.Lock()
		defer mu.Unlock()
		k := fmt.Sprint(parts...)
		if seen[k] {
			return false
		}
		seen[k] = true
		return true
	}
}

func (r *rogue) missing(ctx context.Context, key string) bool {
	_, _, err := r.Journal.Get(ctx, key)
	return errors.Is(err, journal.ErrNotFound)
}

func (r *rogue) entryMissing(ctx context.Context, log string, index uint64) bool {
	_, err := r.Journal.Read(ctx, log, index)
	return errors.Is(err, journal.ErrNotFound)
}

func digits(index uint64) string {
	return fmt.Sprintf("%020d", index)
}

func isHot(key string) bool {
	return strings.HasSuffix(key, "/hot")
}

type row struct {
	name   string
	check  string
	rule   string
	breaks func(r *rogue, client int)
	dirty  bool
}

var rows = []row{
	{"a get of an absent key answers nil", "outcomes", "rule 1", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			if errors.Is(err, journal.ErrNotFound) {
				return []byte{}, "t", nil
			}
			return data, tag, err
		}
	}, false},
	{"a delete of an absent key answers not found", "outcomes", "rule 1", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			if slices.ContainsFunc(keys, func(k string) bool { return r.missing(ctx, k) }) {
				return journal.ErrNotFound
			}
			return r.Journal.Delete(ctx, keys...)
		}
	}, true},
	{"a read of an absent entry answers refused", "outcomes", "rule 1", func(r *rogue, _ int) {
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			data, err := r.Journal.Read(ctx, log, index)
			if errors.Is(err, journal.ErrNotFound) {
				return nil, journal.ErrRefused
			}
			return data, err
		}
	}, false},
	{"a create answered nil that wrote nothing", "outcomes", "rule 1", func(r *rogue, _ int) {
		r.onCreate = func(context.Context, string, []byte) (string, error) { return "t", nil }
	}, false},
	{"a replace of a missing key answers not found", "outcomes", "rule 1", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if r.missing(ctx, key) {
				return "", journal.ErrNotFound
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},
	{"an append answered nil that wrote nothing", "outcomes", "rule 1", func(r *rogue, _ int) {
		r.onAppend = func(context.Context, string, uint64, []byte) error { return nil }
	}, false},
	{"a trim answered nil that trimmed nothing", "outcomes", "rule 1", func(r *rogue, _ int) {
		r.onTrim = func(context.Context, string, ...uint64) error { return nil }
	}, true},

	{"a create refused though the key is absent", "settled-refusals", "rule 3", func(r *rogue, _ int) {
		first := firstTime()
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if first(key) {
				return "", journal.ErrRefused
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"a create refused over bytes the kit never wrote", "settled-refusals", "rule 3", func(r *rogue, _ int) {
		first := firstTime()
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if first(key) {
				_, _ = r.Journal.Create(ctx, key, []byte("z"))
				return "", journal.ErrRefused
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"an append refused though the entry is absent", "settled-refusals", "rule 3", func(r *rogue, _ int) {
		first := firstTime()
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if first(log, index) {
				return journal.ErrRefused
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}, false},
	{"a replace refused under the tag it held, nothing written", "settled-refusals", "rule 7", func(r *rogue, _ int) {
		first := firstTime()
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if first(key) {
				return "", journal.ErrRefused
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},

	{"a replace of a missing key creates it", "replace-of-missing", "rule 4", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if r.missing(ctx, key) {
				return r.Journal.Create(ctx, key, data)
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},
	{"a replace of a missing key applied though refused", "replace-of-missing", "rule 4", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if r.missing(ctx, key) {
				_, _ = r.Journal.Create(ctx, key, data)
				return "", journal.ErrRefused
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},

	{"a delete of an absent key fails", "absent-deletes", "rule 5", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			if slices.ContainsFunc(keys, func(k string) bool { return r.missing(ctx, k) }) {
				return errUnknown
			}
			return r.Journal.Delete(ctx, keys...)
		}
	}, false},
	{"a delete of several keys stops at the first absent one", "absent-deletes", "rule 5", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			for i, k := range keys {
				if r.missing(ctx, k) {
					return r.Journal.Delete(ctx, keys[:i]...)
				}
			}
			return r.Journal.Delete(ctx, keys...)
		}
	}, false},
	{"a trim of an absent entry fails", "absent-deletes", "rule 5", func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			if slices.ContainsFunc(indexes, func(i uint64) bool { return r.entryMissing(ctx, log, i) }) {
				return errUnknown
			}
			return r.Journal.Trim(ctx, log, indexes...)
		}
	}, false},
	{"a trim of several entries stops at the first absent one", "absent-deletes", "rule 5", func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			for i, index := range indexes {
				if r.entryMissing(ctx, log, index) {
					return r.Journal.Trim(ctx, log, indexes[:i]...)
				}
			}
			return r.Journal.Trim(ctx, log, indexes...)
		}
	}, false},

	{"an empty tag from a create", "tags", "rule 7", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			_, err := r.Journal.Create(ctx, key, data)
			return "", err
		}
	}, false},
	{"an empty tag from a get", "tags", "rule 7", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, _, err := r.Journal.Get(ctx, key)
			return data, "", err
		}
	}, false},
	{"an empty tag from a replace", "tags", "rule 7", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			_, err := r.Journal.Replace(ctx, key, data, tag)
			return "", err
		}
	}, false},
	{"a replace that answers the tag it was given", "tags", "rule 7", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			_, err := r.Journal.Replace(ctx, key, data, tag)
			return tag, err
		}
	}, false},
	{"a tag from a create that no replace accepts", "tags", "rule 7", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			_, err := r.Journal.Create(ctx, key, data)
			return "bogus", err
		}
	}, false},
	{"a tag from a replace that no replace accepts", "tags", "rule 7", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			_, err := r.Journal.Replace(ctx, key, data, tag)
			return "bogus", err
		}
	}, false},
	{"a tag from a get that no replace accepts", "tags", "rule 7", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			return data, tag + "x", err
		}
	}, false},
	{"a replace under a tag the object no longer has is accepted", "tags", "rule 7", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if _, now, err := r.Journal.Get(ctx, key); err == nil && tag != `"0"` {
				tag = now
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},
	{`a replace under "0" is accepted`, "tags", "rule 7", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if _, now, err := r.Journal.Get(ctx, key); err == nil && tag == `"0"` {
				tag = now
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},

	{"a listing that misses a name", "listing", "rule 8", func(r *rogue, _ int) {
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			keys, err := r.Journal.List(ctx, dir)
			return keys[:max(len(keys)-1, 0)], err
		}
	}, false},
	{"a listing that stops at 1,000 keys", "listing", "rule 8", func(r *rogue, _ int) {
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			keys, err := r.Journal.List(ctx, dir)
			return keys[:min(len(keys), 1000)], err
		}
	}, false},
	{"a listing that still holds a deleted object", "listing", "rule 8", func(r *rogue, _ int) {
		var mu sync.Mutex
		var ghosts []string
		r.onDelete = func(ctx context.Context, keys ...string) error {
			mu.Lock()
			ghosts = append(ghosts, keys...)
			mu.Unlock()
			return r.Journal.Delete(ctx, keys...)
		}
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			keys, err := r.Journal.List(ctx, dir)
			mu.Lock()
			defer mu.Unlock()
			for _, g := range ghosts {
				if strings.HasPrefix(g, dir) && !slices.Contains(keys, g) {
					keys = append(keys, g)
				}
			}
			return keys, err
		}
	}, false},
	{"a listing of a directory that holds a sibling that starts alike", "listing", "rule 8", func(r *rogue, _ int) {
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			return r.Journal.List(ctx, strings.TrimSuffix(dir, "/"))
		}
	}, false},
	{"a listing that holds a key twice", "listing", "rule 8", func(r *rogue, _ int) {
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			keys, err := r.Journal.List(ctx, dir)
			if len(keys) > 0 {
				keys = append(keys, keys[0])
			}
			return keys, err
		}
	}, false},

	{"a read that lags the other client's writes", "seen-through-the-other", "rule 9", func(r *rogue, client int) {
		if client != 1 {
			return
		}
		objects, entries := map[string][2]any{}, map[string][]byte{}
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			if c, ok := objects[key]; ok {
				return c[0].([]byte), c[1].(string), nil
			}
			data, tag, err := r.Journal.Get(ctx, key)
			if err == nil {
				objects[key] = [2]any{data, tag}
			}
			return data, tag, err
		}
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			k := fmt.Sprint(log, index)
			if data, ok := entries[k]; ok {
				return data, nil
			}
			data, err := r.Journal.Read(ctx, log, index)
			if err == nil {
				entries[k] = data
			}
			return data, err
		}
	}, false},

	{"two creates of one key both succeed", "create-race", "rules 9 and 12", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if !r.missing(ctx, key) {
				return "", journal.ErrRefused
			}
			time.Sleep(time.Millisecond)
			_ = r.Journal.Delete(ctx, key)
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"two appends of one index both succeed", "append-race", "rules 9 and 12", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if !r.entryMissing(ctx, log, index) {
				return journal.ErrRefused
			}
			time.Sleep(time.Millisecond)
			_ = r.Journal.Trim(ctx, log, index)
			return r.Journal.Append(ctx, log, index, data)
		}
	}, false},
	{"two replaces under one tag both succeed", "replace-race", "rules 9 and 12", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if _, now, err := r.Journal.Get(ctx, key); err != nil || now != tag {
				return "", journal.ErrRefused
			}
			time.Sleep(time.Millisecond)
			_ = r.Journal.Delete(ctx, key)
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"a read cut short beside replaces", "readers-beside-replaces", "rules 9 and 12", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			if err == nil && isHot(key) {
				data = data[:len(data)-1]
			}
			return data, tag, err
		}
	}, false},
	{"a read that mixes two writes beside replaces", "readers-beside-replaces", "rules 9 and 12", func(r *rogue, _ int) {
		var mu sync.Mutex
		var previous []byte
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			if err != nil || !isHot(key) {
				return data, tag, err
			}
			mu.Lock()
			defer mu.Unlock()
			mixed := data
			if previous != nil {
				mixed = slices.Concat(data[:len(data)/2], previous[len(previous)/2:])
			}
			previous = data
			return mixed, tag, nil
		}
	}, false},
	{"a read that goes back to an older write beside replaces", "readers-beside-replaces", "rules 9 and 12", func(r *rogue, _ int) {
		var mu sync.Mutex
		var versions [][]byte
		var n int
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			if err != nil || !isHot(key) {
				return data, tag, err
			}
			mu.Lock()
			defer mu.Unlock()
			if len(versions) == 0 || !slices.Equal(versions[len(versions)-1], data) {
				versions = append(versions, data)
			}
			n++
			if n%3 == 0 && len(versions) > 1 {
				return versions[len(versions)-2], tag, nil
			}
			return data, tag, nil
		}
	}, false},

	{"an entry listed under checkpoint/", "entries-apart", "rule 11", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if err := r.Journal.Append(ctx, log, index, data); err != nil {
				return err
			}
			_, err := r.Journal.Create(ctx, log+"checkpoint/entry-"+digits(index), data)
			return err
		}
	}, true},
	{"entries kept as objects under checkpoint/", "entries-apart", "rule 11", func(r *rogue, _ int) {
		name := func(log string, index uint64) string { return log + "checkpoint/" + digits(index) }
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			_, err := r.Journal.Create(ctx, name(log, index), data)
			return err
		}
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			data, _, err := r.Journal.Get(ctx, name(log, index))
			return data, err
		}
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			for _, index := range indexes {
				if err := r.Journal.Delete(ctx, name(log, index)); err != nil {
					return err
				}
			}
			return nil
		}
	}, false},
	{"logs that share their indexes", "entries-apart", "rule 11", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, _ string, index uint64, data []byte) error {
			return r.Journal.Append(ctx, "shared/", index, data)
		}
		r.onRead = func(ctx context.Context, _ string, index uint64) ([]byte, error) {
			return r.Journal.Read(ctx, "shared/", index)
		}
		r.onTrim = func(ctx context.Context, _ string, indexes ...uint64) error {
			return r.Journal.Trim(ctx, "shared/", indexes...)
		}
	}, true},

	{"names that differ only in case", "names-in-case", "case", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			return r.Journal.Get(ctx, strings.ToLower(key))
		}
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			return r.Journal.Create(ctx, strings.ToLower(key), data)
		}
	}, false},
	{"logs that differ only in case", "names-in-case", "case", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			return r.Journal.Append(ctx, strings.ToLower(log), index, data)
		}
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			return r.Journal.Read(ctx, strings.ToLower(log), index)
		}
	}, false},

	{"a second create accepted", "second-writes", "rules 1 and 9", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if _, tag, err := r.Journal.Get(ctx, key); err == nil {
				return r.Journal.Replace(ctx, key, data, tag)
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"a second create refused that kept its bytes", "second-writes", "rules 1 and 9", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if _, tag, err := r.Journal.Get(ctx, key); err == nil {
				_, _ = r.Journal.Replace(ctx, key, data, tag)
				return "", journal.ErrRefused
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"a second append accepted", "second-writes", "rules 1 and 9", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if err := r.Journal.Trim(ctx, log, index); err != nil {
				return err
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}, false},
	{"a second append refused that kept its bytes", "second-writes", "rules 1 and 9", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			err := r.Journal.Append(ctx, log, index, data)
			if errors.Is(err, journal.ErrRefused) {
				_ = r.Journal.Trim(ctx, log, index)
				_ = r.Journal.Append(ctx, log, index, data)
			}
			return err
		}
	}, false},

	{"an object of 400 KiB read back cut", "object-of-400kib", "size", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			return data[:min(len(data), 300<<10)], tag, err
		}
	}, false},
	{"an object of 8 MiB read back cut", "bodies-of-8mib", "size", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			return data[:min(len(data), 4<<20)], tag, err
		}
	}, false},
	{"an entry of 8 MiB read back cut", "bodies-of-8mib", "size", func(r *rogue, _ int) {
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			data, err := r.Journal.Read(ctx, log, index)
			return data[:min(len(data), 4<<20)], err
		}
	}, false},

	{"a create cancelled that leaves half its bytes", "cancelled-writes", "rule 9", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if ctx.Err() != nil {
				_, _ = r.Journal.Create(context.Background(), key, data[:len(data)/2])
				return "", ctx.Err()
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"a replace cancelled that leaves half its bytes", "cancelled-writes", "rule 9", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if ctx.Err() != nil {
				_, _ = r.Journal.Replace(context.Background(), key, data[:len(data)/2], tag)
				return "", ctx.Err()
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},
	{"an append cancelled that leaves half its bytes", "cancelled-writes", "rule 9", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if ctx.Err() != nil {
				_ = r.Journal.Append(context.Background(), log, index, data[:len(data)/2])
				return ctx.Err()
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}, false},
	{"a create cancelled that answers refused", "cancelled-writes", "rule 2", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if ctx.Err() != nil {
				return "", journal.ErrRefused
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
}

func TestEveryCheckHasARow(t *testing.T) {
	for _, c := range checks {
		if !slices.ContainsFunc(rows, func(r row) bool { return r.check == c.name }) {
			t.Errorf("no broken journal fails the check %s", c.name)
		}
	}
	for _, r := range rows {
		if !slices.ContainsFunc(checks, func(c check) bool { return c.name == r.check }) {
			t.Errorf("the row %q names the check %s, which does not exist", r.name, r.check)
		}
	}
}

func openRogue(m *mem.Journal, breaks func(r *rogue, client int)) func() journal.Journal {
	var mu sync.Mutex
	opened := 0
	return func() journal.Journal {
		mu.Lock()
		defer mu.Unlock()
		r := &rogue{Journal: m}
		breaks(r, opened)
		opened++
		return r
	}
}

func leftBehind(ctx context.Context, m *mem.Journal, logs []string) (keys []string, entries int) {
	keys, _ = m.List(ctx, "")
	for _, log := range logs {
		entries += len(m.Indexes(log))
	}
	return keys, entries
}

func recordLogs(m *mem.Journal) *[]string {
	var mu sync.Mutex
	logs := new([]string)
	m.After = func(c mem.Call) error {
		if c.Op == "append" {
			mu.Lock()
			if !slices.Contains(*logs, c.Log) {
				*logs = append(*logs, c.Log)
			}
			mu.Unlock()
		}
		return nil
	}
	return logs
}

func TestEachBrokenJournalFailsItsCheck(t *testing.T) {
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			m := mem.New()
			logs := recordLogs(m)
			var failed []string
			for _, c := range checks {
				if c.name == row.check {
					failed = newKit("", openRogue(m, row.breaks), nil).run(t.Context(), c)
				}
			}
			t.Logf("%s: %s", row.check, strings.Join(failed, "\n\t"))
			if !slices.ContainsFunc(failed, func(f string) bool { return strings.HasPrefix(f, row.rule+":") }) {
				t.Errorf("%s with a journal that has %s: %q, want one that names %s", row.check, row.name, failed, row.rule)
			}
			if keys, entries := leftBehind(t.Context(), m, *logs); !row.dirty && (len(keys) > 0 || entries > 0) {
				t.Errorf("the kit left %v and %d entries behind", keys, entries)
			}
		})
	}
}

func TestTheKitPassesWholeOnTheMemoryJournalWithTwoClientsOfOneStore(t *testing.T) {
	m := mem.New()
	logs := recordLogs(m)
	var outside []string
	var mu sync.Mutex
	m.Before = func(c mem.Call) error {
		if c.Op == "get" || c.Op == "read" || c.Op == "list" {
			return nil
		}
		for _, name := range append(slices.Clone(c.Keys), c.Log) {
			if name != "" && !strings.HasPrefix(name, "p/journaltest/") {
				mu.Lock()
				outside = append(outside, name)
				mu.Unlock()
			}
		}
		return nil
	}
	started := time.Now()
	results := Test(t.Context(), "p/", func() journal.Journal { return m })
	t.Logf("the kit took %s on the memory journal", time.Since(started).Round(time.Millisecond))
	if len(results) != len(checks) {
		t.Fatalf("%d results for %d checks", len(results), len(checks))
	}
	for _, r := range results {
		for _, f := range r.Failed {
			t.Errorf("%s: %s", r.Name, f)
		}
	}
	if len(outside) > 0 {
		t.Errorf("the kit wrote outside p/journaltest/: %v", outside)
	}
	if keys, entries := leftBehind(t.Context(), m, *logs); len(keys) > 0 || entries > 0 {
		t.Errorf("the kit left %v and %d entries behind", keys, entries)
	}
	if len(*logs) == 0 {
		t.Error("the kit appended to no log")
	}
}

func TestTheKitPassesWhereItsOwnWritesExplainARefusal(t *testing.T) {
	for _, c := range []struct {
		name   string
		breaks func(r *rogue, client int)
	}{
		{"a create refused after it landed", func(r *rogue, _ int) {
			first := firstTime()
			r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
				tag, err := r.Journal.Create(ctx, key, data)
				if first(key) && ctx.Err() == nil {
					return "", journal.ErrRefused
				}
				return tag, err
			}
		}},
		{"a replace refused after it landed", func(r *rogue, _ int) {
			first := firstTime()
			r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				newTag, err := r.Journal.Replace(ctx, key, data, tag)
				if first(key, tag) && ctx.Err() == nil {
					return "", journal.ErrRefused
				}
				return newTag, err
			}
		}},
		{"an append refused after it landed", func(r *rogue, _ int) {
			first := firstTime()
			r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
				err := r.Journal.Append(ctx, log, index, data)
				if first(log, index) && ctx.Err() == nil {
					return journal.ErrRefused
				}
				return err
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := mem.New()
			for _, r := range Test(t.Context(), "", openRogue(m, c.breaks)) {
				for _, f := range r.Failed {
					t.Errorf("%s: %s", r.Name, f)
				}
			}
		})
	}
}

func TestListedSetsHowManyObjectsTheListingCreates(t *testing.T) {
	m := mem.New()
	var created atomic.Int32
	m.Before = func(c mem.Call) error {
		if c.Op == "create" && strings.Contains(c.Keys[0], "/many/") {
			created.Add(1)
		}
		return nil
	}
	for _, c := range checks {
		if c.name == "listing" {
			if failed := newKit("", func() journal.Journal { return m }, []Option{Listed(40)}).run(t.Context(), c); len(failed) > 0 {
				t.Errorf("the listing check failed: %v", failed)
			}
		}
	}
	if n := created.Load(); n != 40 {
		t.Errorf("the listing check created %d objects, want 40", n)
	}
}

func TestTheModelsRejectWhatNoLinearizationExplains(t *testing.T) {
	op := func(call, ret int64, in, out any) porcupine.Operation {
		return porcupine.Operation{Input: in, Call: call, Output: out, Return: ret}
	}
	write := func(data string) onceIn { return onceIn{data: data} }
	read := onceIn{read: true}
	for _, c := range []struct {
		name    string
		model   porcupine.Model
		history []porcupine.Operation
		legal   bool
	}{
		{"one winner, a loser and a read of the winner", onceModel, []porcupine.Operation{
			op(0, 1, write("x"), onceOut{ok: true}), op(2, 3, write("y"), onceOut{}), op(4, 5, read, onceOut{found: true, data: "x"}),
		}, true},
		{"a read before the create lands", onceModel, []porcupine.Operation{
			op(0, 5, write("x"), onceOut{ok: true}), op(1, 2, read, onceOut{}),
		}, true},
		{"two creates both succeed", onceModel, []porcupine.Operation{
			op(0, 3, write("x"), onceOut{ok: true}), op(0, 3, write("y"), onceOut{ok: true}),
		}, false},
		{"a read that finds nothing after the create returned", onceModel, []porcupine.Operation{
			op(0, 1, write("x"), onceOut{ok: true}), op(2, 3, read, onceOut{}),
		}, false},
		{"a read that finds bytes nobody wrote", onceModel, []porcupine.Operation{
			op(0, 1, write("x"), onceOut{ok: true}), op(2, 3, read, onceOut{found: true, data: "z"}),
		}, false},
		{"a refused create with nothing there", onceModel, []porcupine.Operation{
			op(0, 1, write("x"), onceOut{}),
		}, false},
		{"two replaces under one version, one refused", registerModel("0"), []porcupine.Operation{
			op(0, 3, registerIn{replace: true, expected: "0", data: "1"}, registerOut{ok: true}),
			op(0, 3, registerIn{replace: true, expected: "0", data: "2"}, registerOut{}),
			op(4, 5, registerIn{}, registerOut{data: "1"}),
		}, true},
		{"two replaces under one version both succeed", registerModel("0"), []porcupine.Operation{
			op(0, 3, registerIn{replace: true, expected: "0", data: "1"}, registerOut{ok: true}),
			op(0, 3, registerIn{replace: true, expected: "0", data: "2"}, registerOut{ok: true}),
		}, false},
		{"a read of an older version after a replace returned", registerModel("0"), []porcupine.Operation{
			op(0, 1, registerIn{replace: true, expected: "0", data: "1"}, registerOut{ok: true}),
			op(2, 3, registerIn{}, registerOut{data: "0"}),
		}, false},
		{"a replace refused under the current version", registerModel("0"), []porcupine.Operation{
			op(0, 1, registerIn{replace: true, expected: "0", data: "1"}, registerOut{}),
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := porcupine.CheckOperations(c.model, c.history); got != c.legal {
				t.Errorf("linearizable: %v, want %v", got, c.legal)
			}
		})
	}
}
