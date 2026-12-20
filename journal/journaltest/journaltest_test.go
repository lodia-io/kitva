package journaltest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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

const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-"

func wild(c byte, names ...string) []string {
	var out []string
	for _, n := range names {
		i := strings.IndexByte(n, c)
		if i < 0 {
			out = append(out, n)
			continue
		}
		for _, rest := range wild(c, n[i+1:]) {
			for _, b := range []byte(alphabet) {
				out = append(out, n[:i]+string(b)+rest)
			}
		}
	}
	return out
}

func getsWild(c byte) func(*rogue, int) {
	return func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			for _, k := range append([]string{key}, wild(c, key)...) {
				if data, tag, err := r.Journal.Get(ctx, k); !errors.Is(err, journal.ErrNotFound) {
					return data, tag, err
				}
			}
			return nil, "", journal.ErrNotFound
		}
	}
}

func readsWild(c byte) func(*rogue, int) {
	return func(r *rogue, _ int) {
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			for _, l := range append([]string{log}, wild(c, log)...) {
				if data, err := r.Journal.Read(ctx, l, index); !errors.Is(err, journal.ErrNotFound) {
					return data, err
				}
			}
			return nil, journal.ErrNotFound
		}
	}
}

func like(pattern string) *regexp.Regexp {
	var b strings.Builder
	for _, c := range pattern {
		switch c {
		case '_':
			b.WriteString(".")
		case '%':
			b.WriteString(".*")
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	return regexp.MustCompile("^" + b.String() + "$")
}

func (r *rogue) listMatching(ctx context.Context, re *regexp.Regexp) ([]string, error) {
	all, err := r.Journal.List(ctx, "")
	var keys []string
	for _, k := range all {
		if re.MatchString(k) {
			keys = append(keys, k)
		}
	}
	return keys, err
}

func deletesMark(absent bool) func(r *rogue, _ int) {
	var marked sync.Map
	return func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			for _, k := range keys {
				if r.missing(ctx, k) == absent {
					marked.Store(k, true)
				}
			}
			return r.Journal.Delete(ctx, keys...)
		}
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if _, ok := marked.Load(key); ok {
				return "", journal.ErrRefused
			}
			return r.Journal.Create(ctx, key, data)
		}
	}
}

func trimsMark(absent bool) func(r *rogue, _ int) {
	var marked sync.Map
	return func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			for _, i := range indexes {
				if r.entryMissing(ctx, log, i) == absent {
					marked.Store(log+digits(i), true)
				}
			}
			return r.Journal.Trim(ctx, log, indexes...)
		}
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if _, ok := marked.Load(log + digits(index)); ok {
				return journal.ErrRefused
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}
}

func createsNothingAfterADelete() func(r *rogue, _ int) {
	var removed sync.Map
	return func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			for _, k := range keys {
				if !r.missing(ctx, k) {
					removed.Store(k, true)
				}
			}
			return r.Journal.Delete(ctx, keys...)
		}
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if _, ok := removed.Load(key); ok {
				return "lost", nil
			}
			return r.Journal.Create(ctx, key, data)
		}
	}
}

func appendsNothingAfterATrim() func(r *rogue, _ int) {
	var removed sync.Map
	return func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			for _, i := range indexes {
				if !r.entryMissing(ctx, log, i) {
					removed.Store(log+digits(i), true)
				}
			}
			return r.Journal.Trim(ctx, log, indexes...)
		}
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if _, ok := removed.Load(log + digits(index)); ok {
				return nil
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}
}

func keepsAsAbsentAKeyItDeleted(r *rogue, _ int) {
	var gone sync.Map
	r.onDelete = func(ctx context.Context, keys ...string) error {
		for _, k := range keys {
			if !r.missing(ctx, k) {
				gone.Store(k, true)
			}
		}
		return r.Journal.Delete(ctx, keys...)
	}
	r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
		gone.Delete(key)
		return r.Journal.Create(ctx, key, data)
	}
	r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
		if _, ok := gone.Load(key); ok {
			return nil, "", journal.ErrNotFound
		}
		return r.Journal.Get(ctx, key)
	}
}

func keepsAsAbsentAnEntryItTrimmed(r *rogue, _ int) {
	var gone sync.Map
	r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
		for _, i := range indexes {
			if !r.entryMissing(ctx, log, i) {
				gone.Store(log+digits(i), true)
			}
		}
		return r.Journal.Trim(ctx, log, indexes...)
	}
	r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
		gone.Delete(log + digits(index))
		return r.Journal.Append(ctx, log, index, data)
	}
	r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
		if _, ok := gone.Load(log + digits(index)); ok {
			return nil, journal.ErrNotFound
		}
		return r.Journal.Read(ctx, log, index)
	}
}

func nameCut(name string) string {
	if len(name) < journal.MaxName {
		return name
	}
	if strings.HasSuffix(name, "/") {
		return name[:journal.MaxName-2] + "/"
	}
	return name[:journal.MaxName-1]
}

func segmentsCut(name string) string {
	segments := strings.Split(name, "/")
	for i, s := range segments {
		segments[i] = s[:min(len(s), journal.MaxSegment-1)]
	}
	return strings.Join(segments, "/")
}

func keysCut(cut func(string) string) func(r *rogue, _ int) {
	return func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			return r.Journal.Get(ctx, cut(key))
		}
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			return r.Journal.Create(ctx, cut(key), data)
		}
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			return r.Journal.Replace(ctx, cut(key), data, tag)
		}
		r.onDelete = func(ctx context.Context, keys ...string) error {
			short := make([]string, len(keys))
			for i, k := range keys {
				short[i] = cut(k)
			}
			return r.Journal.Delete(ctx, short...)
		}
	}
}

func logsCut(cut func(string) string) func(r *rogue, _ int) {
	return func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			return r.Journal.Append(ctx, cut(log), index, data)
		}
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			return r.Journal.Read(ctx, cut(log), index)
		}
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			return r.Journal.Trim(ctx, cut(log), indexes...)
		}
	}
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
	{"a delete that leaves a marker that refuses a later create", "outcomes", "rule 3", deletesMark(false), false},
	{"a delete of an absent key that leaves a marker that refuses a later create", "outcomes", "rule 3", deletesMark(true), false},
	{"a trim that leaves a marker that refuses a later append", "outcomes", "rule 3", trimsMark(false), false},
	{"a trim of an absent entry that leaves a marker that refuses a later append", "outcomes", "rule 3", trimsMark(true), false},
	{"a create of a key deleted that answers nil and writes nothing", "outcomes", "rule 1", createsNothingAfterADelete(), false},
	{"an append at an index trimmed that answers nil and writes nothing", "outcomes", "rule 1", appendsNothingAfterATrim(), false},
	{"a client that keeps as absent a key it deleted and the other created again", "outcomes", "rule 1", keepsAsAbsentAKeyItDeleted, false},
	{"a client that keeps as absent an entry it trimmed and the other appended again", "outcomes", "rule 1", keepsAsAbsentAnEntryItTrimmed, false},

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

	{"a delete of an absent key fails", "absent-deletes", "error", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			if slices.ContainsFunc(keys, func(k string) bool { return r.missing(ctx, k) }) {
				return errUnknown
			}
			return r.Journal.Delete(ctx, keys...)
		}
	}, false},
	{"a delete of several keys stops at the first absent one", "absent-deletes", "rules 5 and 9", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			for i, k := range keys {
				if r.missing(ctx, k) {
					return r.Journal.Delete(ctx, keys[:i]...)
				}
			}
			return r.Journal.Delete(ctx, keys...)
		}
	}, false},
	{"a trim of an absent entry fails", "absent-deletes", "error", func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			if slices.ContainsFunc(indexes, func(i uint64) bool { return r.entryMissing(ctx, log, i) }) {
				return errUnknown
			}
			return r.Journal.Trim(ctx, log, indexes...)
		}
	}, false},
	{"a trim of several entries stops at the first absent one", "absent-deletes", "rules 5 and 9", func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			for i, index := range indexes {
				if r.entryMissing(ctx, log, index) {
					return r.Journal.Trim(ctx, log, indexes[:i]...)
				}
			}
			return r.Journal.Trim(ctx, log, indexes...)
		}
	}, false},
	{"a delete that takes each key as a prefix", "absent-deletes", "rules 5 and 9", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			all, err := r.Journal.List(ctx, "")
			if err != nil {
				return err
			}
			gone := slices.Clone(keys)
			for _, k := range all {
				if slices.ContainsFunc(keys, func(d string) bool { return strings.HasPrefix(k, d) }) {
					gone = append(gone, k)
				}
			}
			return r.Journal.Delete(ctx, gone...)
		}
	}, false},
	{"a delete that takes _ as any byte", "absent-deletes", "rules 5 and 9", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			return r.Journal.Delete(ctx, wild('_', keys...)...)
		}
	}, false},
	{"a delete that takes . as any byte", "absent-deletes", "rules 5 and 9", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			return r.Journal.Delete(ctx, wild('.', keys...)...)
		}
	}, false},
	{"a get that takes _ as any byte", "absent-deletes", "rules 5 and 9", getsWild('_'), false},
	{"a get that takes . as any byte", "absent-deletes", "rules 5 and 9", getsWild('.'), false},
	{"a get that takes its key as a prefix", "absent-deletes", "rules 5 and 9", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			if data, tag, err := r.Journal.Get(ctx, key); !errors.Is(err, journal.ErrNotFound) {
				return data, tag, err
			}
			all, err := r.Journal.List(ctx, "")
			if err != nil {
				return nil, "", err
			}
			for _, k := range slices.Sorted(slices.Values(all)) {
				if strings.HasPrefix(k, key) {
					return r.Journal.Get(ctx, k)
				}
			}
			return nil, "", journal.ErrNotFound
		}
	}, false},
	{"a trim that takes _ in a log's name as any byte", "absent-deletes", "rules 5 and 9", func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			for _, l := range wild('_', log) {
				if err := r.Journal.Trim(ctx, l, indexes...); err != nil {
					return err
				}
			}
			return nil
		}
	}, false},
	{"a trim that takes . in a log's name as any byte", "absent-deletes", "rules 5 and 9", func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			for _, l := range wild('.', log) {
				if err := r.Journal.Trim(ctx, l, indexes...); err != nil {
					return err
				}
			}
			return nil
		}
	}, false},
	{"a read that takes _ in a log's name as any byte", "absent-deletes", "rules 5 and 9", readsWild('_'), false},
	{"a read that takes . in a log's name as any byte", "absent-deletes", "rules 5 and 9", readsWild('.'), false},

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
	{"a listing that takes its directory as a LIKE pattern", "listing", "rule 8", func(r *rogue, _ int) {
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			return r.listMatching(ctx, like(dir+"%"))
		}
	}, false},
	{"a listing that takes its directory as a regular expression", "listing", "rule 8", func(r *rogue, _ int) {
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			return r.listMatching(ctx, regexp.MustCompile("^"+dir))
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
		var mu sync.Mutex
		objects, entries := map[string][2]any{}, map[string][]byte{}
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			mu.Lock()
			defer mu.Unlock()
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
			mu.Lock()
			defer mu.Unlock()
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
			_, now, _ := r.Journal.Get(ctx, key)
			return r.Journal.Replace(ctx, key, data, now)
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
	{"a second client that serves the hot key one write behind", "readers-beside-replaces", "rules 9 and 12", func(r *rogue, client int) {
		if client != 1 {
			return
		}
		var mu sync.Mutex
		var seen [][]byte
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			if err != nil || !isHot(key) || data[7] == hotWrites {
				return data, tag, err
			}
			mu.Lock()
			defer mu.Unlock()
			if len(seen) == 0 || !bytes.Equal(seen[len(seen)-1], data) {
				seen = append(seen, data)
			}
			if len(seen) < 2 {
				return data, tag, nil
			}
			return seen[len(seen)-2], tag, nil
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
	{"a trim that takes its log as a prefix", "entries-apart", "rule 11", func(r *rogue, _ int) {
		name := func(log string, index uint64) string { return "entries/" + log + digits(index) }
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			_, err := r.Journal.Create(ctx, name(log, index), data)
			return err
		}
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			data, _, err := r.Journal.Get(ctx, name(log, index))
			return data, err
		}
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			keys, err := r.Journal.List(ctx, "entries/"+log)
			if err != nil {
				return err
			}
			var gone []string
			for _, k := range keys {
				if slices.ContainsFunc(indexes, func(i uint64) bool { return strings.HasSuffix(k, digits(i)) }) {
					gone = append(gone, k)
				}
			}
			return r.Journal.Delete(ctx, gone...)
		}
	}, false},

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

	{"a key taken by its first 299 bytes", "names-of-300-bytes", "length", keysCut(nameCut), false},
	{"each segment of a key taken by its first 99 bytes", "names-of-300-bytes", "length", keysCut(segmentsCut), false},
	{"a log's name taken by its first 299 bytes", "names-of-300-bytes", "length", logsCut(nameCut), false},
	{"each segment of a log's name taken by its first 99 bytes", "names-of-300-bytes", "length", logsCut(segmentsCut), false},
	{"a create of a key of 300 bytes refused", "names-of-300-bytes", "length", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if len(key) == journal.MaxName {
				return "", journal.ErrRefused
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"a replace of a key of 300 bytes refused", "names-of-300-bytes", "rule 7", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if len(key) == journal.MaxName {
				return "", journal.ErrRefused
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},
	{"a list that cuts a key of 300 bytes", "names-of-300-bytes", "length", func(r *rogue, _ int) {
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			keys, err := r.Journal.List(ctx, dir)
			for i, k := range keys {
				keys[i] = nameCut(k)
			}
			return keys, err
		}
	}, false},
	{"a delete that leaves a key of 300 bytes", "names-of-300-bytes", "length", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			return r.Journal.Delete(ctx, slices.DeleteFunc(slices.Clone(keys), func(k string) bool { return len(k) == journal.MaxName })...)
		}
	}, true},
	{"an append to a log whose name is 300 bytes refused", "names-of-300-bytes", "length", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if len(log) == journal.MaxName {
				return journal.ErrRefused
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}, false},
	{"a trim that leaves an entry of a log whose name is 300 bytes", "names-of-300-bytes", "length", func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			if len(log) == journal.MaxName {
				return nil
			}
			return r.Journal.Trim(ctx, log, indexes...)
		}
	}, true},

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

	{"a create cancelled that leaves half its bytes", "cancelled-calls", "rule 9", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if ctx.Err() != nil {
				_, _ = r.Journal.Create(context.Background(), key, data[:len(data)/2])
				return "", ctx.Err()
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"a replace cancelled that leaves half its bytes", "cancelled-calls", "rule 9", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if ctx.Err() != nil {
				_, _ = r.Journal.Replace(context.Background(), key, data[:len(data)/2], tag)
				return "", ctx.Err()
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},
	{"an append cancelled that leaves half its bytes", "cancelled-calls", "rule 9", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if ctx.Err() != nil {
				_ = r.Journal.Append(context.Background(), log, index, data[:len(data)/2])
				return ctx.Err()
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}, false},
	{"a create cancelled whose half lands after the first read of its key", "cancelled-calls", "rule 9", func(r *rogue, _ int) {
		var mu sync.Mutex
		pending := map[string][]byte{}
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if ctx.Err() != nil {
				mu.Lock()
				pending[key] = data[:len(data)/2]
				mu.Unlock()
				return "", ctx.Err()
			}
			return r.Journal.Create(ctx, key, data)
		}
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			mu.Lock()
			half, ok := pending[key]
			delete(pending, key)
			mu.Unlock()
			if ok {
				_, _ = r.Journal.Create(context.Background(), key, half)
			}
			return data, tag, err
		}
	}, false},
	{"a create cancelled that answers refused", "cancelled-calls", "rule 2", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if ctx.Err() != nil {
				return "", journal.ErrRefused
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"a create cancelled that answers nil and writes nothing", "cancelled-calls", "rule 1", func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if ctx.Err() != nil {
				return "t", nil
			}
			return r.Journal.Create(ctx, key, data)
		}
	}, false},
	{"a replace cancelled that answers nil and writes nothing", "cancelled-calls", "rule 1", func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if ctx.Err() != nil {
				return "t", nil
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
	}, false},
	{"an append cancelled that answers nil and writes nothing", "cancelled-calls", "rule 1", func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if ctx.Err() != nil {
				return nil
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}, false},
	{"a get cancelled that answers not found", "cancelled-calls", "rule 2", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			if ctx.Err() != nil {
				return nil, "", journal.ErrNotFound
			}
			return r.Journal.Get(ctx, key)
		}
	}, false},
	{"a get cancelled that answers nil with half the object", "cancelled-calls", "rule 9", func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, key)
			if ctx.Err() != nil {
				return data[:len(data)/2], tag, err
			}
			return data, tag, err
		}
	}, false},
	{"a read cancelled that answers not found", "cancelled-calls", "rule 2", func(r *rogue, _ int) {
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			if ctx.Err() != nil {
				return nil, journal.ErrNotFound
			}
			return r.Journal.Read(ctx, log, index)
		}
	}, false},
	{"a read cancelled that answers refused", "cancelled-calls", "rule 1", func(r *rogue, _ int) {
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			if ctx.Err() != nil {
				return nil, journal.ErrRefused
			}
			return r.Journal.Read(ctx, log, index)
		}
	}, false},
	{"a delete cancelled that answers nil and deletes nothing", "cancelled-calls", "rule 1", func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			if ctx.Err() != nil {
				return nil
			}
			return r.Journal.Delete(ctx, keys...)
		}
	}, false},
	{"a trim cancelled that answers nil and trims nothing", "cancelled-calls", "rule 1", func(r *rogue, _ int) {
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			if ctx.Err() != nil {
				return nil
			}
			return r.Journal.Trim(ctx, log, indexes...)
		}
	}, false},
	{"a list cancelled that answers nil and misses a key", "cancelled-calls", "rule 8", func(r *rogue, _ int) {
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			keys, err := r.Journal.List(ctx, dir)
			if ctx.Err() != nil {
				return keys[:max(len(keys)-1, 0)], err
			}
			return keys, err
		}
	}, false},
}

func small(c *config) { c.large = 64 << 10 }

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

func tryCheck(t *testing.T, k *kit, name string) []string {
	i := slices.IndexFunc(checks, func(c check) bool { return c.name == name })
	if i < 0 {
		t.Fatalf("no check %s", name)
	}
	return k.run(t.Context(), checks[i])
}

func runCheck(t *testing.T, name string, open func() journal.Journal) []string {
	return tryCheck(t, newKit("", open, nil), name)
}

func rowNamed(t *testing.T, name string) row {
	i := slices.IndexFunc(rows, func(r row) bool { return r.name == name })
	if i < 0 {
		t.Fatalf("no row %q", name)
	}
	return rows[i]
}

func within(t *testing.T, bound time.Duration, run func() []string) []string {
	done := make(chan []string, 1)
	go func() { done <- run() }()
	select {
	case failed := <-done:
		return failed
	case <-time.After(bound):
		t.Fatalf("the kit did not return within %s", bound)
		return nil
	}
}

func failures(results []Result) (all []string) {
	for _, r := range results {
		for _, f := range r.Failed {
			all = append(all, r.Name+": "+f)
		}
	}
	return all
}

func TestEachBrokenJournalFailsItsCheck(t *testing.T) {
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			m := mem.New()
			logs := recordLogs(m)
			failed := runCheck(t, row.check, openRogue(m, row.breaks))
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

func TestTheWholeKitReturnsOnEveryBrokenJournal(t *testing.T) {
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			within(t, time.Minute, func() []string {
				return failures(Test(t.Context(), "", openRogue(mem.New(), row.breaks), Listed(40), small))
			})
		})
	}
}

func TestReplaceRaceFailsAtOnceWhenNoReplaceAcceptsTheTagOfAGet(t *testing.T) {
	breaks := rowNamed(t, "a tag from a get that no replace accepts").breaks
	failed := within(t, 10*time.Second, func() []string { return runCheck(t, "replace-race", openRogue(mem.New(), breaks)) })
	if !slices.ContainsFunc(failed, func(f string) bool { return strings.Contains(f, "did not land, more than the other goroutines wrote") }) {
		t.Errorf("replace-race: %q, want a goroutine whose replaces under the tag of a get did not land more often than the others wrote", failed)
	}
}

func TestTwoReplacesUnderOneTagFailReplaceRaceByALostIncrement(t *testing.T) {
	m := mem.New()
	var deletes atomic.Int32
	m.Before = func(c mem.Call) error {
		if c.Op == "delete" && slices.ContainsFunc(c.Keys, func(k string) bool { return strings.HasSuffix(k, "/counter") }) {
			deletes.Add(1)
		}
		return nil
	}
	failed := runCheck(t, "replace-race", openRogue(m, rowNamed(t, "two replaces under one tag both succeed").breaks))
	if !slices.ContainsFunc(failed, func(f string) bool {
		return strings.Contains(f, "after an increment") || strings.Contains(f, "an increment was lost") || strings.Contains(f, "not linearizable")
	}) || slices.ContainsFunc(failed, func(f string) bool { return strings.Contains(f, "not found") }) {
		t.Errorf("replace-race: %q, want a lost increment and no key not found", failed)
	}
	if n := deletes.Load(); n != 1 {
		t.Errorf("the counter was deleted %d times, want once, by the cleanup", n)
	}
}

func TestTheKitPassesWholeOnAJournalThatKeepsEntriesAsObjectsUnderTheirLog(t *testing.T) {
	m := mem.New()
	name := func(log string, index uint64) string { return log + "log/" + digits(index) }
	open := openRogue(m, func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			_, err := r.Journal.Create(ctx, name(log, index), data)
			return err
		}
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			data, _, err := r.Journal.Get(ctx, name(log, index))
			return data, err
		}
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			keys := make([]string, len(indexes))
			for i, index := range indexes {
				keys[i] = name(log, index)
			}
			return r.Journal.Delete(ctx, keys...)
		}
	})
	for _, f := range failures(Test(t.Context(), "", open)) {
		t.Error(f)
	}
	if keys, _ := m.List(t.Context(), ""); len(keys) > 0 {
		t.Errorf("the kit left %d objects behind: %s", len(keys), some(keys))
	}
}

func notKnownAtRandom(m *mem.Journal, seed uint64) (logs *[]string, given *int) {
	var mu sync.Mutex
	rng := rand.New(rand.NewPCG(seed, seed))
	answered := map[string]int{}
	logs, given = new([]string), new(int)
	answer := func(c mem.Call) error {
		mu.Lock()
		defer mu.Unlock()
		if c.Op == "append" && !slices.Contains(*logs, c.Log) {
			*logs = append(*logs, c.Log)
		}
		k := fmt.Sprint(c)
		if answered[k] < sends-1 && rng.IntN(40) == 0 {
			answered[k]++
			*given++
			return errUnknown
		}
		return nil
	}
	m.Before, m.After = answer, answer
	return logs, given
}

func TestTheKitPassesWholeOnAJournalThatAnswersNotKnownAtRandom(t *testing.T) {
	for seed := range uint64(20) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			m := mem.New()
			logs, given := notKnownAtRandom(m, seed)
			for _, f := range failures(Test(t.Context(), "", func() journal.Journal { return m }, Listed(40), small)) {
				t.Error(f)
			}
			if *given == 0 {
				t.Error("the journal answered every call")
			}
			m.Before, m.After = nil, nil
			if keys, entries := leftBehind(t.Context(), m, *logs); len(keys) > 0 || entries > 0 {
				t.Errorf("the kit left %v and %d entries behind", keys, entries)
			}
		})
	}
}

func TestReplaceRacePassesWhenAReplaceBesideAnotherOfItsKeyAnswersNotKnown(t *testing.T) {
	m := mem.New()
	errConflict := errors.New("the store answered 409 ConditionalRequestConflict")
	var mu sync.Mutex
	inFlight, conflicts := map[string]bool{}, 0
	open := openRogue(m, func(r *rogue, _ int) {
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			mu.Lock()
			if inFlight[key] {
				conflicts++
				mu.Unlock()
				return "", errConflict
			}
			inFlight[key] = true
			mu.Unlock()
			time.Sleep(time.Millisecond)
			newTag, err := r.Journal.Replace(ctx, key, data, tag)
			mu.Lock()
			inFlight[key] = false
			mu.Unlock()
			return newTag, err
		}
	})
	for _, f := range runCheck(t, "replace-race", open) {
		t.Error(f)
	}
	if conflicts == 0 {
		t.Error("no replace met another of its key in flight")
	}
}

func TestAJournalThatNeverAnswersACallFailsOnlyWithError(t *testing.T) {
	for _, op := range []string{"get", "create", "replace", "list", "delete", "append", "read", "trim"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			m := mem.New()
			m.Before = func(c mem.Call) error {
				if c.Op == op {
					return errUnknown
				}
				return nil
			}
			var errs int
			for _, r := range Test(t.Context(), "", func() journal.Journal { return m }, Listed(40), small) {
				for _, f := range r.Failed {
					switch {
					case strings.HasPrefix(f, "error: "):
						errs++
					case !strings.HasPrefix(f, "cleanup: "):
						t.Errorf("%s: %s", r.Name, f)
					}
				}
			}
			if errs == 0 {
				t.Error("no check failed with error")
			}
		})
	}
}

func TestCleanupSendsADeleteAndATrimAgainWhenTheirAnswerIsNotKnown(t *testing.T) {
	m := mem.New()
	logs := recordLogs(m)
	first := firstTime()
	m.Before = func(c mem.Call) error {
		if (c.Op == "delete" || c.Op == "trim") && first(c.Op) {
			return errUnknown
		}
		return nil
	}
	for _, f := range runCheck(t, "second-writes", func() journal.Journal { return m }) {
		t.Error(f)
	}
	if keys, entries := leftBehind(t.Context(), m, *logs); len(keys) > 0 || entries > 0 {
		t.Errorf("the kit left %v and %d entries behind", keys, entries)
	}
}

func TestCleanupDeletesEachKeyAndTrimsEachEntryOnce(t *testing.T) {
	m := mem.New()
	var mu sync.Mutex
	removed := map[string]int{}
	m.Before = func(c mem.Call) error {
		mu.Lock()
		defer mu.Unlock()
		switch c.Op {
		case "delete":
			for _, k := range c.Keys {
				removed[k]++
			}
		case "trim":
			for _, i := range c.Indexes {
				removed[c.Log+digits(i)]++
			}
		}
		return nil
	}
	for _, name := range []string{"create-race", "append-race"} {
		for _, f := range runCheck(t, name, func() journal.Journal { return m }) {
			t.Errorf("%s: %s", name, f)
		}
	}
	if len(removed) != 2*raceRounds {
		t.Errorf("cleanup removed %d names, want %d", len(removed), 2*raceRounds)
	}
	for name, n := range removed {
		if n != 1 {
			t.Errorf("cleanup removed %s %d times", name, n)
		}
	}
}

func TestACleanupThatStillFailsNamesTheDirectoryAndWhatMayBeLeftThere(t *testing.T) {
	m := mem.New()
	m.Before = func(c mem.Call) error {
		if c.Op == "delete" || c.Op == "trim" {
			return errUnknown
		}
		return nil
	}
	k := newKit("p/", func() journal.Journal { return m }, nil)
	if failed := tryCheck(t, k, "second-writes"); len(failed) > 0 {
		t.Errorf("second-writes: %q, want none before the last check", failed)
	}
	want := fmt.Sprintf("cleanup: 1 keys and 1 entries may be left under %ssecond-writes/: %v", k.root, errUnknown)
	if left := k.sweep(); len(left) != 1 || !slices.Equal(left[0], []string{want}) {
		t.Errorf("after the last check: %q, want %q", left, want)
	}
}

func undeletable(m *mem.Journal, checks ...string) {
	under := func(n string) bool {
		return slices.ContainsFunc(checks, func(c string) bool { return strings.Contains(n, "/"+c+"/") })
	}
	m.Before = func(c mem.Call) error {
		if c.Op == "delete" && slices.ContainsFunc(c.Keys, under) || c.Op == "trim" && under(c.Log) {
			return errUnknown
		}
		return nil
	}
}

func acceptsASecondAppendOf(check string) func(*rogue, int) {
	return func(r *rogue, _ int) {
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if strings.Contains(log, "/"+check+"/") && !r.entryMissing(ctx, log, index) {
				return nil
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}
}

func TestWhatTheKitCannotDeleteIsReportedOnceUnderItsCheck(t *testing.T) {
	const name = "second-writes"
	left := "cleanup: 1 keys and 1 entries may be left under p/journaltest/"
	for _, c := range []struct {
		journal string
		breaks  func(r *rogue, _ int)
		want    []string
	}{
		{"that keeps the rules", func(*rogue, int) {}, []string{left}},
		{"that accepts a second append", acceptsASecondAppendOf(name), []string{"rules 1 and 9: ", left}},
	} {
		t.Run(c.journal, func(t *testing.T) {
			m := mem.New()
			undeletable(m, name)
			for _, r := range Test(t.Context(), "p/", openRogue(m, c.breaks), Listed(40), small) {
				switch {
				case r.Name != name && len(r.Failed) > 0:
					t.Errorf("%s: %q, want none", r.Name, r.Failed)
				case r.Name == name && (len(r.Failed) != len(c.want) || !strings.Contains(r.Failed[len(r.Failed)-1], "/"+name+"/: ") || slices.ContainsFunc(c.want, func(w string) bool {
					return !strings.HasPrefix(r.Failed[slices.Index(c.want, w)], w)
				})):
					t.Errorf("%s: %q, want failures that start %q, the last naming its directory", name, r.Failed, c.want)
				}
			}
		})
	}
}

const child = "KITVA_JOURNALTEST_CHILD"

func inAChild(t *testing.T, as string) (out string, failed bool) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
	cmd.Env = append(os.Environ(), child+"="+as)
	b, err := cmd.CombinedOutput()
	if _, failed = errors.AsType[*exec.ExitError](err); err != nil && !failed {
		t.Fatalf("the child: %v\n%s", err, b)
	}
	return string(b), failed
}

func TestRunFailsOnItsOwnTestWithWhatTheKitCouldNotDeleteOfEachCheck(t *testing.T) {
	journals := map[string]func(*rogue, int){
		"keeps the rules":         func(*rogue, int) {},
		"accepts a second append": acceptsASecondAppendOf("second-writes"),
	}
	if breaks := journals[os.Getenv(child)]; breaks != nil {
		m := mem.New()
		undeletable(m, "tags", "second-writes")
		Run(t, openRogue(m, breaks), Listed(40), small)
		return
	}
	for name, failing := range map[string][]string{"keeps the rules": nil, "accepts a second append": {"second-writes"}} {
		out, failed := inAChild(t, name)
		if !failed {
			t.Errorf("Run on a journal that %s and cannot delete what two checks wrote passed:\n%s", name, out)
			continue
		}
		if strings.Count(out, "--- FAIL: "+t.Name()+"/") != len(failing) || len(failing) > 0 && !strings.Contains(out, "--- FAIL: "+t.Name()+"/"+failing[0]+" ") {
			t.Errorf("a journal that %s: want no check failed but %q:\n%s", name, failing, out)
		}
		for _, want := range []string{"--- FAIL: " + t.Name() + " ", "/tags/: ", "cleanup: 1 keys and 1 entries may be left under journaltest/", "/second-writes/: "} {
			if !strings.Contains(out, want) {
				t.Errorf("a journal that %s: the output misses %q:\n%s", name, want, out)
			}
		}
	}
}

func endsAtOutcomes(m *mem.Journal, removed *atomic.Int32, end func()) func() journal.Journal {
	var ended atomic.Bool
	m.Before = func(c mem.Call) error {
		if ended.Load() && (c.Op == "delete" || c.Op == "trim") {
			removed.Add(1)
		}
		return nil
	}
	return openRogue(m, func(r *rogue, _ int) {
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			if strings.Contains(key, "/outcomes/") && !r.missing(ctx, key) {
				ended.Store(true)
				end()
			}
			return r.Journal.Get(ctx, key)
		}
	})
}

func TestTestRemovesNothingAfterAJournalEndsTheGoroutineOfACheck(t *testing.T) {
	for _, c := range []struct {
		how string
		end func()
	}{
		{"by a panic", func() { panic("the journal's own fault") }},
		{"by a Goexit", runtime.Goexit},
	} {
		t.Run(c.how, func(t *testing.T) {
			var removed atomic.Int32
			returned, ended := false, make(chan any, 1)
			go func() {
				defer func() { ended <- recover() }()
				Test(t.Context(), "", endsAtOutcomes(mem.New(), &removed, c.end), Listed(40), small)
				returned = true
			}()
			if r := <-ended; returned || r != map[bool]any{true: nil, false: "the journal's own fault"}[c.how == "by a Goexit"] {
				t.Errorf("Test returned %v and its caller recovered %v", returned, r)
			}
			if n := removed.Load(); n > 0 {
				t.Errorf("the kit made %d deletes and trims after the journal ended its goroutine", n)
			}
		})
	}
}

func TestRunRemovesNothingAfterAJournalEndsTheGoroutineOfACheck(t *testing.T) {
	ends := map[string]func(){
		"panic": func() { panic("the journal's own fault") },
		"fatal": func() { t.Fatal("the journal failed its test") },
	}
	if end := ends[os.Getenv(child)]; end != nil {
		var removed atomic.Int32
		t.Cleanup(func() { fmt.Printf("removed after the journal ended its goroutine: %d\n", removed.Load()) })
		Run(t, endsAtOutcomes(mem.New(), &removed, end), Listed(40), small)
		return
	}
	for how, want := range map[string]string{"panic": "panic: the journal's own fault", "fatal": "the journal failed its test"} {
		out, failed := inAChild(t, how)
		if !failed || !strings.Contains(out, want) || !strings.Contains(out, "removed after the journal ended its goroutine: 0\n") {
			t.Errorf("a journal that ends its goroutine by a %s: the child failed %v, want it failed with %q and nothing removed:\n%s", how, failed, want, out)
		}
	}
}

func TestAJournalsPanicInAGoroutineACheckStartedEndsTheProcessAndNothingIsRemovedAfterIt(t *testing.T) {
	if os.Getenv(child) != "" {
		var panicked atomic.Bool
		m := mem.New()
		m.Before = func(call mem.Call) error {
			if panicked.Load() && (call.Op == "delete" || call.Op == "trim") {
				fmt.Println("the kit removed something after the journal's panic")
			}
			return nil
		}
		open := openRogue(m, func(r *rogue, _ int) {
			r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
				if strings.Contains(key, "/listing/many/") {
					panicked.Store(true)
					panic("the journal's own fault")
				}
				return r.Journal.Create(ctx, key, data)
			}
		})
		defer func() {
			if r := recover(); r != nil {
				fmt.Println("the caller of Test recovered", r)
			}
		}()
		fmt.Println(Test(t.Context(), "", open, Listed(40), small))
		return
	}
	if out, failed := inAChild(t, "1"); !failed || !strings.Contains(out, "panic: the journal's own fault") || strings.Contains(out, "the caller of Test recovered") || strings.Contains(out, "the kit removed something") {
		t.Errorf("the child failed %v, want it ended by the journal's panic in the goroutine it came in:\n%s", failed, out)
	}
}

func TestReadersBesideReplacesWaitsForNoReaderAndRemovesNothingAfterAJournalEndsItsWriterUnderItsOwnLock(t *testing.T) {
	for _, c := range []struct {
		how string
		end func()
	}{
		{"by a panic", func() { panic("the journal's own fault") }},
		{"by a Goexit", runtime.Goexit},
	} {
		t.Run(c.how, func(t *testing.T) {
			var mu sync.Mutex
			var replaces, removed atomic.Int32
			var ended atomic.Int64
			m := mem.New()
			m.Before = func(call mem.Call) error {
				if ended.Load() != 0 && (call.Op == "delete" || call.Op == "trim") {
					removed.Add(1)
				}
				return nil
			}
			open := openRogue(m, func(r *rogue, _ int) {
				r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
					mu.Lock()
					defer mu.Unlock()
					return r.Journal.Get(ctx, key)
				}
				r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
					if strings.Contains(key, "/readers-beside-replaces/") && replaces.Add(1) == 10 {
						mu.Lock()
						ended.Store(time.Now().UnixNano())
						c.end()
					}
					return r.Journal.Replace(ctx, key, data, tag)
				}
			})
			got := make(chan any, 1)
			go func() {
				defer func() { got <- recover() }()
				runCheck(t, "readers-beside-replaces", open)
			}()
			select {
			case r := <-got:
				if waited := time.Since(time.Unix(0, ended.Load())); waited > time.Second {
					t.Errorf("the check's caller had it back %v after the journal ended its writer", waited)
				}
				if want := map[bool]any{true: nil, false: "the journal's own fault"}[c.how == "by a Goexit"]; r != want {
					t.Errorf("the check's caller recovered %v, want %v", r, want)
				}
			case <-time.After(10 * time.Second):
				t.Error("the check did not end in 10 s: it waits for readers its journal's lock holds")
			}
			if n := removed.Load(); n > 0 {
				t.Errorf("the kit made %d deletes and trims after the journal ended its writer", n)
			}
			mu.Unlock()
		})
	}
}

func TestAJournalsPanicInRunsLastSweepReachesTheCallerAndNothingIsRemovedAfterIt(t *testing.T) {
	if os.Getenv(child) != "" {
		var lastRan, panicked atomic.Bool
		var removed atomic.Int32
		var once sync.Once
		last := checks[len(checks)-1].name
		m := mem.New()
		m.Before = func(call mem.Call) error {
			if strings.Contains(call.Log, "/"+last+"/") || slices.ContainsFunc(call.Keys, func(k string) bool { return strings.Contains(k, "/"+last+"/") }) {
				lastRan.Store(true)
			}
			if panicked.Load() && (call.Op == "delete" || call.Op == "trim") {
				removed.Add(1)
			}
			return nil
		}
		open := openRogue(m, func(r *rogue, _ int) {
			r.onDelete = func(ctx context.Context, keys ...string) error {
				if lastRan.Load() && slices.ContainsFunc(keys, func(k string) bool { return strings.Contains(k, "/second-writes/") }) {
					once.Do(func() {
						panicked.Store(true)
						panic("the journal's own fault")
					})
				}
				return r.Journal.Delete(ctx, keys...)
			}
		})
		t.Cleanup(func() { fmt.Printf("removed after the journal's panic: %d\n", removed.Load()) })
		Run(t, open, Listed(40), small)
		return
	}
	out, failed := inAChild(t, "1")
	if !failed || !strings.Contains(out, "panic: the journal's own fault") || !strings.Contains(out, "removed after the journal's panic: 0\n") {
		t.Errorf("the child failed %v, want it ended by the journal's panic with nothing removed after it:\n%s", failed, out)
	}
}

func TestAJournalsPanicInACleanupReachesTheCallerAndNothingIsRemovedAfterIt(t *testing.T) {
	under := func(check string) func(string) bool {
		return func(name string) bool { return strings.Contains(name, "/"+check+"/") }
	}
	for _, c := range []struct {
		cleanup      string
		afterTheLast bool
	}{
		{"a check's own", false},
		{"the one after the last check", true},
	} {
		t.Run(c.cleanup, func(t *testing.T) {
			var lastRan, panicked atomic.Bool
			var removed atomic.Int32
			var once sync.Once
			m := mem.New()
			m.Before = func(call mem.Call) error {
				if last := under(checks[len(checks)-1].name); last(call.Log) || slices.ContainsFunc(call.Keys, last) {
					lastRan.Store(true)
				}
				if panicked.Load() && (call.Op == "delete" || call.Op == "trim") {
					removed.Add(1)
				}
				return nil
			}
			open := openRogue(m, func(r *rogue, _ int) {
				r.onDelete = func(ctx context.Context, keys ...string) error {
					if lastRan.Load() == c.afterTheLast && slices.ContainsFunc(keys, under("second-writes")) {
						once.Do(func() {
							panicked.Store(true)
							panic("the journal's own fault")
						})
					}
					return r.Journal.Delete(ctx, keys...)
				}
			})
			defer func() {
				if r := recover(); r != "the journal's own fault" {
					t.Errorf("the caller recovered %v, want the journal's panic", r)
				}
				if n := removed.Load(); n > 0 {
					t.Errorf("the kit made %d deletes and trims after the journal's panic", n)
				}
			}()
			Test(t.Context(), "", open, Listed(40), small)
		})
	}
}

func TestEveryCheckEndsWithErrorOnceItsContextHasEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	open := openRogue(mem.New(), func(r *rogue, _ int) {
		r.onCreate = func(c context.Context, key string, data []byte) (string, error) {
			if strings.Contains(key, "/outcomes/") {
				cancel()
			}
			return r.Journal.Create(c, key, data)
		}
	})
	for i, r := range Test(ctx, "", open, Listed(40), small) {
		if i > 0 && (len(r.Failed) == 0 || slices.ContainsFunc(r.Failed, func(f string) bool {
			return !strings.HasPrefix(f, "error: ") || !strings.HasSuffix(f, ": "+context.Canceled.Error())
		})) {
			t.Errorf("%s: %q, want errors that name the context's end", r.Name, r.Failed)
		}
	}
}

func TestRunRemovesWhatItWroteFromAJournalThatAnswersAnEndedContextWithItsError(t *testing.T) {
	m := mem.New()
	logs := recordLogs(m)
	open := openRogue(m, func(r *rogue, _ int) {
		r.onDelete = func(ctx context.Context, keys ...string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return r.Journal.Delete(ctx, keys...)
		}
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return r.Journal.Trim(ctx, log, indexes...)
		}
	})
	t.Run("kit", func(t *testing.T) { Run(t, open, Listed(40), small) })
	if keys, entries := leftBehind(t.Context(), m, *logs); len(keys) > 0 || entries > 0 {
		t.Errorf("the kit left %v and %d entries behind", keys, entries)
	}
}

type sent struct {
	mu    sync.Mutex
	times map[string][]time.Time
}

func (s *sent) note(parts ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.times == nil {
		s.times = map[string][]time.Time{}
	}
	k := fmt.Sprint(parts...)
	s.times[k] = append(s.times[k], time.Now())
}

func (s *sent) most() (n int, pauses [][]time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, times := range s.times {
		n = max(n, len(times))
		var p []time.Duration
		for i := 1; i < len(times); i++ {
			p = append(p, times[i].Sub(times[i-1]))
		}
		pauses = append(pauses, p)
	}
	return n, pauses
}

func TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles(t *testing.T) {
	for _, name := range []string{"outcomes", "create-race", "append-race", "replace-race"} {
		synctest.Test(t, func(t *testing.T) {
			var s sent
			failed := runCheck(t, name, openRogue(mem.New(), func(r *rogue, _ int) {
				switch name {
				case "outcomes":
					r.onGet = func(_ context.Context, key string) ([]byte, string, error) {
						s.note(key)
						return nil, "", errUnknown
					}
				case "create-race":
					r.onCreate = func(_ context.Context, key string, data []byte) (string, error) {
						s.note(key, string(data))
						return "", errUnknown
					}
				case "append-race":
					r.onAppend = func(_ context.Context, log string, index uint64, data []byte) error {
						s.note(log, index, string(data))
						return errUnknown
					}
				case "replace-race":
					r.onReplace = func(_ context.Context, key string, data []byte, tag string) (string, error) {
						s.note(key, string(data), tag)
						return "", errUnknown
					}
				}
			}))
			n, pauses := s.most()
			if n != sends {
				t.Errorf("%s sent one call %d times, want %d", name, n, sends)
			}
			for _, p := range pauses {
				for i, gap := range p {
					if want := 20 * time.Millisecond << i; gap != want {
						t.Errorf("%s sent a call again %v after its send %d, want %v", name, gap, i+1, want)
					}
				}
			}
			if len(failed) == 0 || slices.ContainsFunc(failed, func(f string) bool { return !strings.HasPrefix(f, "error: ") }) {
				t.Errorf("%s: %q, want errors", name, failed)
			}
		})
	}
}

func TestACallWhoseContextEndsInItsPauseEndsItsCheckAtOnceWithThatEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var gets atomic.Int32
		k := newKit("", openRogue(mem.New(), func(r *rogue, _ int) {
			r.onGet = func(context.Context, string) ([]byte, string, error) {
				gets.Add(1)
				cancel()
				return nil, "", errUnknown
			}
		}), nil)
		i := slices.IndexFunc(checks, func(c check) bool { return c.name == "outcomes" })
		start := time.Now()
		failed := k.run(ctx, checks[i])
		if waited := time.Since(start); waited != 0 || gets.Load() != 1 || len(failed) != 1 || !strings.HasSuffix(failed[0], ": "+context.Canceled.Error()) {
			t.Errorf("outcomes after %d gets and %v: %q, want one get, no wait and one error that names the context's end", gets.Load(), waited, failed)
		}
	})
}

func TestTheRacesOfSettledWritesPassWhereEachWriteLandsAndAnswersNotKnown(t *testing.T) {
	for _, name := range []string{"create-race", "append-race"} {
		t.Run(name, func(t *testing.T) {
			failed := runCheck(t, name, openRogue(mem.New(), func(r *rogue, _ int) {
				r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
					_, _ = r.Journal.Create(ctx, key, data)
					return "", errUnknown
				}
				r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
					_ = r.Journal.Append(ctx, log, index, data)
					return errUnknown
				}
			}))
			if len(failed) > 0 {
				t.Errorf("%s: %q, want none: a read after each answer settles who wrote", name, failed)
			}
		})
	}
}

func TestACancelledWriteThatLandsAfterItsChecksCleanupIsRemovedAfterTheLastCheck(t *testing.T) {
	t.Run("Test", func(t *testing.T) {
		removedAfterTheLastCheck(t, func(t *testing.T, open func() journal.Journal) {
			for _, f := range failures(Test(t.Context(), "", open, Listed(40))) {
				t.Error(f)
			}
		})
	})
	t.Run("Run", func(t *testing.T) {
		removedAfterTheLastCheck(t, func(t *testing.T, open func() journal.Journal) { Run(t, open, Listed(40)) })
	})
}

func removedAfterTheLastCheck(t *testing.T, kit func(t *testing.T, open func() journal.Journal)) {
	m := mem.New()
	logs := recordLogs(m)
	var mu sync.Mutex
	type entry struct {
		log   string
		index uint64
	}
	objects, entries, landed := map[string][]byte{}, map[entry][]byte{}, 0
	last := "/" + checks[len(checks)-1].name + "/"
	open := openRogue(m, func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			if ctx.Err() != nil {
				objects[key] = data
				return "", ctx.Err()
			}
			if strings.Contains(key, last) {
				for k, held := range objects {
					if _, err := r.Journal.Create(ctx, k, held); err == nil {
						landed++
					}
				}
				for e, held := range entries {
					if r.Journal.Append(ctx, e.log, e.index, held) == nil {
						landed++
					}
				}
				clear(objects)
				clear(entries)
			}
			return r.Journal.Create(ctx, key, data)
		}
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if ctx.Err() != nil {
				mu.Lock()
				entries[entry{log, index}] = data
				mu.Unlock()
				return ctx.Err()
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	})
	t.Run("kit", func(t *testing.T) {
		kit(t, open)
		if keys, entries := leftBehind(t.Context(), m, *logs); len(keys) > 0 || entries > 0 {
			t.Errorf("the kit left %v and %d entries behind when it returned", keys, entries)
		}
	})
	if landed == 0 {
		t.Error("no cancelled write landed at the last check, after its own check's cleanup")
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

func landingLate(latency, delay time.Duration, ops ...string) func(r *rogue, _ int) {
	first := firstTime()
	return func(r *rogue, _ int) {
		bg := context.Background()
		late := func(ctx context.Context, parts ...any) bool {
			time.Sleep(latency)
			return ctx.Err() == nil && first(parts...)
		}
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			time.Sleep(latency)
			return r.Journal.Get(ctx, key)
		}
		r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
			time.Sleep(latency)
			return r.Journal.Read(ctx, log, index)
		}
		r.onList = func(ctx context.Context, dir string) ([]string, error) {
			time.Sleep(latency)
			return r.Journal.List(ctx, dir)
		}
		for _, op := range ops {
			switch op {
			case "create":
				r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
					if late(ctx, op, key, string(data)) {
						time.AfterFunc(delay, func() { _, _ = r.Journal.Create(bg, key, data) })
						return "", errUnknown
					}
					return r.Journal.Create(ctx, key, data)
				}
			case "replace":
				r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
					if late(ctx, op, key, string(data), tag) {
						time.AfterFunc(delay, func() { _, _ = r.Journal.Replace(bg, key, data, tag) })
						return "", errUnknown
					}
					return r.Journal.Replace(ctx, key, data, tag)
				}
			case "append":
				r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
					if late(ctx, op, log, index, string(data)) {
						time.AfterFunc(delay, func() { _ = r.Journal.Append(bg, log, index, data) })
						return errUnknown
					}
					return r.Journal.Append(ctx, log, index, data)
				}
			case "delete":
				r.onDelete = func(ctx context.Context, keys ...string) error {
					if late(ctx, op, keys) {
						time.AfterFunc(delay, func() { _ = r.Journal.Delete(bg, keys...) })
						return errUnknown
					}
					return r.Journal.Delete(ctx, keys...)
				}
			case "trim":
				r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
					if late(ctx, op, log, indexes) {
						time.AfterFunc(delay, func() { _ = r.Journal.Trim(bg, log, indexes...) })
						return errUnknown
					}
					return r.Journal.Trim(ctx, log, indexes...)
				}
			}
		}
	}
}

func landingOnRemoval() func(r *rogue, _ int) {
	var mu sync.Mutex
	first := firstTime()
	pending := map[string][]func(){}
	hold := func(ctx context.Context, name string, land func(), parts ...any) bool {
		if ctx.Err() != nil || !first(parts...) {
			return false
		}
		mu.Lock()
		pending[name] = append(pending[name], land)
		mu.Unlock()
		return true
	}
	land := func(name string) {
		mu.Lock()
		landings := pending[name]
		delete(pending, name)
		mu.Unlock()
		for _, l := range landings {
			l()
		}
	}
	return func(r *rogue, _ int) {
		bg := context.Background()
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if hold(ctx, key, func() { _, _ = r.Journal.Create(bg, key, data) }, "create", key, string(data)) {
				return "", errUnknown
			}
			return r.Journal.Create(ctx, key, data)
		}
		r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
			if hold(ctx, key, func() { _, _ = r.Journal.Replace(bg, key, data, tag) }, "replace", key, string(data), tag) {
				return "", errUnknown
			}
			return r.Journal.Replace(ctx, key, data, tag)
		}
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if hold(ctx, log+digits(index), func() { _ = r.Journal.Append(bg, log, index, data) }, "append", log, index, string(data)) {
				return errUnknown
			}
			return r.Journal.Append(ctx, log, index, data)
		}
		r.onDelete = func(ctx context.Context, keys ...string) error {
			err := r.Journal.Delete(ctx, keys...)
			for _, k := range keys {
				land(k)
			}
			return err
		}
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			err := r.Journal.Trim(ctx, log, indexes...)
			for _, i := range indexes {
				land(log + digits(i))
			}
			return err
		}
	}
}

func TestACheckThatFailsAfterAWriteNotKnownEndsWithErrorAndWhatItFound(t *testing.T) {
	const name = "seen-through-the-other"
	failed := runCheck(t, name, openRogue(mem.New(), landingOnRemoval()))
	want := "error: after a write whose answer was not known: rule 9: a get of " + name + "/k0 finds "
	if len(failed) != 1 || !strings.HasPrefix(failed[0], want) {
		t.Errorf("%s: %q, want one failure that starts %q", name, failed, want)
	}
}

func TestACheckThatFailsAfterAReadNotKnownEndsWithItsRule(t *testing.T) {
	row := rowNamed(t, "a create answered nil that wrote nothing")
	first := firstTime()
	var notKnown atomic.Int32
	failed := runCheck(t, row.check, openRogue(mem.New(), func(r *rogue, client int) {
		row.breaks(r, client)
		r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
			if first(key) {
				notKnown.Add(1)
				return nil, "", errUnknown
			}
			return r.Journal.Get(ctx, key)
		}
	}))
	if len(failed) == 0 || slices.ContainsFunc(failed, func(f string) bool { return !strings.HasPrefix(f, row.rule+": ") }) {
		t.Errorf("%s: %q, want %s", row.check, failed, row.rule)
	}
	if notKnown.Load() == 0 {
		t.Error("no get was answered not known")
	}
}

func TestAWriteStillNotKnownAfterItsLastSendEndsItsCheckWithThatError(t *testing.T) {
	const name = "settled-refusals"
	failed := runCheck(t, name, openRogue(mem.New(), func(r *rogue, _ int) {
		r.onCreate = func(context.Context, string, []byte) (string, error) { return "", errUnknown }
	}))
	if len(failed) != 1 || !strings.HasPrefix(failed[0], "error: a create of "+name+"/") || !strings.Contains(failed[0], " is not known after 4 sends: ") {
		t.Errorf("%s: %q, want one error that names the create still not known", name, failed)
	}
}

func landingAfterItsOpposite(op string) func(r *rogue, _ int) {
	var mu sync.Mutex
	first := firstTime()
	pending := map[string]func(){}
	hold := func(ctx context.Context, name string, land func(), send ...any) bool {
		if ctx.Err() != nil || !first(append(send, name)...) {
			return false
		}
		mu.Lock()
		pending[name] = land
		mu.Unlock()
		return true
	}
	land := func(name string) {
		mu.Lock()
		l := pending[name]
		delete(pending, name)
		mu.Unlock()
		if l != nil {
			l()
		}
	}
	versions, tags := map[string]int{}, map[string]string{}
	version := func(key string) string { return fmt.Sprintf("v%d", versions[key]) }
	return func(r *rogue, _ int) {
		bg := context.Background()
		held := func(of string) bool { return op == of }
		if held("replace") {
			replace := func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				mu.Lock()
				defer mu.Unlock()
				if versions[key] == 0 || tag != version(key) {
					return "", journal.ErrRefused
				}
				newTag, err := r.Journal.Replace(ctx, key, data, tags[key])
				if err != nil {
					return "", err
				}
				versions[key], tags[key] = versions[key]+1, newTag
				return version(key), nil
			}
			r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
				mu.Lock()
				defer mu.Unlock()
				data, _, err := r.Journal.Get(ctx, key)
				return data, version(key), err
			}
			r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				if hold(ctx, key, func() { _, _ = replace(bg, key, data, tag) }, string(data), tag) {
					return "", errUnknown
				}
				return replace(ctx, key, data, tag)
			}
		}
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if held("create") && hold(ctx, key, func() { _, _ = r.Journal.Create(bg, key, data) }) {
				return "", errUnknown
			}
			tag, err := r.Journal.Create(ctx, key, data)
			if held("replace") && err == nil {
				mu.Lock()
				versions[key], tags[key] = 1, tag
				tag = version(key)
				mu.Unlock()
				land(key)
			}
			if held("delete") && err == nil {
				land(key)
			}
			return tag, err
		}
		r.onDelete = func(ctx context.Context, keys ...string) error {
			if held("delete") && len(keys) == 1 && hold(ctx, keys[0], func() { _ = r.Journal.Delete(bg, keys[0]) }) {
				return errUnknown
			}
			err := r.Journal.Delete(ctx, keys...)
			if held("create") && err == nil {
				for _, k := range keys {
					land(k)
				}
			}
			if held("replace") && err == nil {
				mu.Lock()
				for _, k := range keys {
					delete(versions, k)
				}
				mu.Unlock()
			}
			return err
		}
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if held("append") && hold(ctx, log+digits(index), func() { _ = r.Journal.Append(bg, log, index, data) }) {
				return errUnknown
			}
			err := r.Journal.Append(ctx, log, index, data)
			if held("trim") && err == nil {
				land(log + digits(index))
			}
			return err
		}
		r.onTrim = func(ctx context.Context, log string, indexes ...uint64) error {
			if held("trim") && len(indexes) == 1 && hold(ctx, log+digits(indexes[0]), func() { _ = r.Journal.Trim(bg, log, indexes[0]) }) {
				return errUnknown
			}
			err := r.Journal.Trim(ctx, log, indexes...)
			if held("append") && err == nil {
				for _, i := range indexes {
					land(log + digits(i))
				}
			}
			return err
		}
	}
}

func TestOutcomesEndsWithErrorWhereOneKindOfItsWritesNotKnownLandsLater(t *testing.T) {
	for _, op := range []string{"create", "replace", "append", "delete", "trim"} {
		t.Run(op, func(t *testing.T) {
			failed := runCheck(t, "outcomes", openRogue(mem.New(), landingAfterItsOpposite(op)))
			if len(failed) != 1 || !strings.HasPrefix(failed[0], "error: after a write whose answer was not known: rule ") {
				t.Errorf("outcomes: %q, want one error that names a rule: the first send of each %s lands after the kit has written its name again or removed it", failed, op)
			}
		})
	}
}

func TestNoCheckEndsWithARuleWhereItsWritesNotKnownLandLater(t *testing.T) {
	type run struct {
		name   string
		check  check
		breaks func(r *rogue, _ int)
	}
	var runs []run
	for _, c := range checks {
		runs = append(runs, run{c.name + ", each write not known landing right after its name is removed", c, landingOnRemoval()})
	}
	timed := func(name string, from, to, step time.Duration, ops ...string) {
		c := checks[slices.IndexFunc(checks, func(c check) bool { return c.name == name })]
		for d := from; d <= to; d += step {
			runs = append(runs, run{fmt.Sprintf("%s, the first send of each %s landing %v later", name, strings.Join(ops, " and "), d), c, landingLate(2*time.Millisecond, d, ops...)})
		}
	}
	timed("outcomes", 40*time.Millisecond, 100*time.Millisecond, 5*time.Millisecond, "delete", "trim")
	timed("seen-through-the-other", 26*time.Millisecond, 66*time.Millisecond, 2*time.Millisecond, "create", "append")
	var wg sync.WaitGroup
	var errs atomic.Int32
	for _, r := range runs {
		wg.Go(func() {
			for _, f := range newKit("", openRogue(mem.New(), r.breaks), []Option{Listed(40), small}).run(t.Context(), r.check) {
				if !strings.HasPrefix(f, "error: after a write whose answer was not known: ") {
					t.Errorf("%s: %s", r.name, f)
				}
				errs.Add(1)
			}
		})
	}
	wg.Wait()
	if errs.Load() == 0 {
		t.Error("no check ended with error: no late write was seen by any")
	}
}

func TestTheRacesOfSettledWritesKeepTheirRuleAfterAWriteNotKnown(t *testing.T) {
	for _, name := range []string{"create-race", "append-race", "replace-race"} {
		t.Run(name, func(t *testing.T) {
			first := firstTime()
			var notKnown atomic.Int32
			once := func(err error, parts ...any) error {
				if err == nil && first(parts...) {
					notKnown.Add(1)
					return errUnknown
				}
				return err
			}
			lose := lostAfterARead()
			failed := runCheck(t, name, openRogue(mem.New(), func(r *rogue, _ int) {
				r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
					if name == "create-race" && !r.missing(ctx, key) {
						return "kept", nil
					}
					tag, err := r.Journal.Create(ctx, key, data)
					return tag, once(err, key, string(data))
				}
				r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
					if !r.entryMissing(ctx, log, index) {
						return nil
					}
					return once(r.Journal.Append(ctx, log, index, data), log, index, string(data))
				}
				if name == "replace-race" {
					lose(r)
					replace := r.onReplace
					r.onCreate = nil
					r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
						newTag, err := replace(ctx, key, data, tag)
						return newTag, once(err, key, string(data), tag)
					}
				}
			}))
			if notKnown.Load() == 0 || len(failed) == 0 || slices.ContainsFunc(failed, func(f string) bool { return !strings.HasPrefix(f, "rules 9 and 12: ") }) {
				t.Errorf("%s: %q after %d writes not known, want rules 9 and 12", name, failed, notKnown.Load())
			}
		})
	}
}

// lostAfterARead breaks a journal as "two replaces under one tag both succeed" does, without its window of a
// millisecond: a race whose writes are all settled by a read sees the loss only through a read of the lost bytes.
// The first replace waits for a second under its tag, the second lands over the first once a read has returned
// it, and every other replace waits for the second.
func lostAfterARead() func(r *rogue) {
	var (
		mu                    sync.Mutex
		key, first, landed    string
		paired, read, done    = make(chan struct{}), make(chan struct{}), make(chan struct{})
		sentSecond, readFirst bool
	)
	wait := func(ctx context.Context, c chan struct{}) error {
		select {
		case <-c:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return func(r *rogue) {
		r.onGet = func(ctx context.Context, k string) ([]byte, string, error) {
			data, tag, err := r.Journal.Get(ctx, k)
			mu.Lock()
			if err == nil && k == key && tag == landed && !readFirst {
				readFirst = true
				close(read)
			}
			mu.Unlock()
			return data, tag, err
		}
		r.onReplace = func(ctx context.Context, k string, data []byte, tag string) (string, error) {
			mu.Lock()
			switch {
			case first == "":
				key, first = k, tag
				mu.Unlock()
				if err := wait(ctx, paired); err != nil {
					return "", err
				}
				newTag, err := r.Journal.Replace(ctx, k, data, tag)
				mu.Lock()
				landed = newTag
				mu.Unlock()
				return newTag, err
			case k == key && tag == first && !sentSecond:
				sentSecond = true
				close(paired)
				mu.Unlock()
				defer close(done)
				if err := wait(ctx, read); err != nil {
					return "", err
				}
				_, now, _ := r.Journal.Get(ctx, k)
				return r.Journal.Replace(ctx, k, data, now)
			}
			mu.Unlock()
			if err := wait(ctx, done); err != nil {
				return "", err
			}
			return r.Journal.Replace(ctx, k, data, tag)
		}
	}
}

func TestWritesNotKnownThatLandAfterTheirChecksCleanupAreRemovedAfterTheLastCheck(t *testing.T) {
	m := mem.New()
	logs := recordLogs(m)
	var mu sync.Mutex
	var held []func()
	first := firstTime()
	hold := func(ctx context.Context, land func(), parts ...any) bool {
		if ctx.Err() != nil || !first(parts...) {
			return false
		}
		mu.Lock()
		held = append(held, land)
		mu.Unlock()
		return true
	}
	bg := context.Background()
	k := newKit("", openRogue(m, func(r *rogue, _ int) {
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			if hold(ctx, func() { _, _ = r.Journal.Create(bg, key, data) }, "create", key) {
				return "", errUnknown
			}
			return r.Journal.Create(ctx, key, data)
		}
		r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
			if hold(ctx, func() { _ = r.Journal.Append(bg, log, index, data) }, "append", log, index) {
				return errUnknown
			}
			return r.Journal.Append(ctx, log, index, data)
		}
	}), nil)
	ran := []string{"settled-refusals", "create-race", "append-race"}
	for _, name := range ran {
		if failed := tryCheck(t, k, name); len(failed) > 0 {
			t.Fatalf("%s: %q, want none: no write landed late yet", name, failed)
		}
	}
	for _, land := range held {
		land()
	}
	keys, _ := leftBehind(t.Context(), m, *logs)
	for i, name := range ran {
		under := func(n string) bool { return strings.Contains(n, "/"+name+"/") }
		if !slices.ContainsFunc(keys, under) && (i != 2 || !slices.ContainsFunc(*logs, func(l string) bool { return under(l) && len(m.Indexes(l)) > 0 })) {
			t.Fatalf("the writes not known of %s left nothing, want some: they landed after the check's cleanup", name)
		}
	}
	if left := k.sweep(); len(left) != len(ran) || slices.ContainsFunc(left, func(l []string) bool { return len(l) > 0 }) {
		t.Errorf("the sweep: %q, want nothing left of %d checks", left, len(ran))
	}
	if keys, entries := leftBehind(t.Context(), m, *logs); len(keys) > 0 || entries > 0 {
		t.Errorf("the kit left %v and %d entries behind", keys, entries)
	}
}

func landedNotKnown(parts func(key string, data []byte, tag string) []any) func(r *rogue, replace bool) {
	first := firstTime()
	return func(r *rogue, replace bool) {
		if replace {
			r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				newTag, err := r.Journal.Replace(ctx, key, data, tag)
				if ctx.Err() == nil && first(parts(key, data, tag)...) {
					return "", errUnknown
				}
				return newTag, err
			}
			return
		}
		r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
			tag, err := r.Journal.Create(ctx, key, data)
			if ctx.Err() == nil && first(parts(key, data, "")...) {
				return "", errUnknown
			}
			return tag, err
		}
	}
}

func TestAJournalThatBreaksARuleBesideWritesNotKnownFailsItsCheck(t *testing.T) {
	const after = "error: after a write whose answer was not known: "
	each := func(key string, data []byte, tag string) []any { return []any{key, string(data), tag} }
	for _, c := range []struct {
		name   string
		check  string
		want   string
		breaks func() func(r *rogue, _ int)
	}{
		{"a replace of a deleted key under its last tag answers nil and writes nothing, beside creates not known", "replace-of-missing", after + "rule 4: ", func() func(r *rogue, _ int) {
			var mu sync.Mutex
			tags := map[string]string{}
			notKnown := landedNotKnown(each)
			return func(r *rogue, _ int) {
				notKnown(r, false)
				r.onDelete = func(ctx context.Context, keys ...string) error {
					for _, k := range keys {
						if _, tag, err := r.Journal.Get(ctx, k); err == nil {
							mu.Lock()
							tags[k] = tag
							mu.Unlock()
						}
					}
					return r.Journal.Delete(ctx, keys...)
				}
				r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
					mu.Lock()
					last, ok := tags[key]
					mu.Unlock()
					if ok && last == tag && r.missing(ctx, key) {
						return "soft", nil
					}
					return r.Journal.Replace(ctx, key, data, tag)
				}
			}
		}},
		{"a listing that holds every deleted key, beside creates not known", "listing", after + "rule 8: ", func() func(r *rogue, _ int) {
			var mu sync.Mutex
			deleted := map[string]bool{}
			notKnown := landedNotKnown(each)
			return func(r *rogue, _ int) {
				notKnown(r, false)
				create := r.onCreate
				r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
					mu.Lock()
					delete(deleted, key)
					mu.Unlock()
					return create(ctx, key, data)
				}
				r.onDelete = func(ctx context.Context, keys ...string) error {
					err := r.Journal.Delete(ctx, keys...)
					mu.Lock()
					for _, k := range keys {
						deleted[k] = true
					}
					mu.Unlock()
					return err
				}
				r.onList = func(ctx context.Context, dir string) ([]string, error) {
					keys, err := r.Journal.List(ctx, dir)
					mu.Lock()
					for k := range deleted {
						if strings.HasPrefix(k, dir) {
							keys = append(keys, k)
						}
					}
					mu.Unlock()
					return keys, err
				}
			}
		}},
		{"a delete that keeps one key, beside replaces not known", "seen-through-the-other", after + "rule 9: ", func() func(r *rogue, _ int) {
			notKnown := landedNotKnown(each)
			return func(r *rogue, _ int) {
				notKnown(r, true)
				r.onDelete = func(ctx context.Context, keys ...string) error {
					return r.Journal.Delete(ctx, slices.DeleteFunc(slices.Clone(keys), func(k string) bool { return strings.HasSuffix(k, "/k0") })...)
				}
			}
		}},
		{"a replace under a tag the object no longer has answers nil and writes nothing, beside creates not known", "tags", after + "rule 7: ", func() func(r *rogue, _ int) {
			notKnown := landedNotKnown(each)
			return func(r *rogue, _ int) {
				notKnown(r, false)
				r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
					if _, current, err := r.Journal.Get(ctx, key); err == nil && current != tag && tag != `"0"` {
						return "fresh", nil
					}
					return r.Journal.Replace(ctx, key, data, tag)
				}
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			failed := tryCheck(t, newKit("", openRogue(mem.New(), c.breaks()), []Option{Listed(40), small}), c.check)
			if !slices.ContainsFunc(failed, func(f string) bool { return strings.HasPrefix(f, c.want) }) {
				t.Errorf("%s: %q, want a failure that starts %q", c.check, failed, c.want)
			}
		})
	}
}

var segment = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._-]*$`)

func ofTheContract(name string, dir bool) bool {
	if dir {
		if name == "" {
			return true
		}
		var ok bool
		if name, ok = strings.CutSuffix(name, "/"); !ok {
			return false
		}
	}
	for s := range strings.SplitSeq(name, "/") {
		if !segment.MatchString(s) || len(s) > 100 {
			return false
		}
	}
	return true
}

var hundredUpper = regexp.MustCompile(`^[A-Z]{100}$`)

func TestALongNameIsExactUnderADirectoryOfAnyLength(t *testing.T) {
	for d := 2; d < 198; d++ {
		dir := strings.Repeat("d", d%2) + strings.Repeat("d/", d/2)
		for _, n := range []int{300, 299} {
			name := long(dir, n) + "X"
			segments := strings.Split(strings.TrimPrefix(name, dir), "/")
			if len(name) != n || !hundredUpper.MatchString(segments[len(segments)-1]) || !ofTheContract(name, false) {
				t.Fatalf("under a directory of %d bytes a name of %d: %d bytes, segments of %v", d, n, len(name), lengths(segments))
			}
		}
	}
}

func lengths(segments []string) []int {
	out := make([]int, len(segments))
	for i, s := range segments {
		out[i] = len(s)
	}
	return out
}

func TestTheKitSendsOnlyNamesOfTheContractAndTheLongestItAllows(t *testing.T) {
	for _, prefix := range []string{"", "p/", strings.Repeat("p", 64) + "/" + strings.Repeat("q", 62) + "/"} {
		t.Run(fmt.Sprintf("a prefix of %d bytes", len(prefix)), func(t *testing.T) {
			m := mem.New()
			var mu sync.Mutex
			var strange []string
			var key, log, part int
			var upperKey, upperLog bool
			m.Before = func(c mem.Call) error {
				mu.Lock()
				defer mu.Unlock()
				for _, k := range c.Keys {
					if !ofTheContract(k, c.Op == "list") || len(k) > 300 {
						strange = append(strange, fmt.Sprintf("%s %q", c.Op, k))
					}
					if c.Op != "list" {
						key = max(key, len(k))
					}
				}
				if !ofTheContract(c.Log, true) || len(c.Log) > 300 {
					strange = append(strange, fmt.Sprintf("%s of the log %q", c.Op, c.Log))
				}
				log = max(log, len(c.Log))
				for _, name := range append(slices.Clone(c.Keys), c.Log) {
					for s := range strings.SplitSeq(name, "/") {
						part = max(part, len(s))
						if hundredUpper.MatchString(s) {
							upperKey, upperLog = upperKey || name != c.Log, upperLog || name == c.Log
						}
					}
				}
				return nil
			}
			for _, f := range failures(Test(t.Context(), prefix, func() journal.Journal { return m }, Listed(40), small)) {
				t.Error(f)
			}
			if len(strange) > 0 {
				t.Errorf("the kit sent %d names outside the contract: %s", len(strange), some(strange))
			}
			if key != 300 || log != 300 || part != 100 {
				t.Errorf("the kit's longest key is %d bytes, its longest log's name %d and its longest segment %d, want 300, 300 and 100", key, log, part)
			}
			if !upperKey || !upperLog {
				t.Errorf("a segment of 100 upper-case letters in a key: %v, in a log's name: %v, want both", upperKey, upperLog)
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
