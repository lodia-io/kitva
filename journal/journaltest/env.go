package journaltest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.kitva.io/kitva/journal"
)

type abort struct{}

const (
	sends     = 4
	firstWait = 20 * time.Millisecond
)

// env is what one check runs in: the two clients, the directory it may write under, and the failures it found.
// A call that answers what no rule allows records a failure and ends the goroutine that made it.
type env struct {
	ctx    context.Context
	a, b   journal.Journal
	root   string
	dir    string
	rule   string
	listed int
	large  int
	seq    atomic.Uint64

	mu       sync.Mutex
	failures []string
	keys     map[string]bool
	entries  map[string]map[uint64]bool
	late     map[name][]write
	tags     map[name]map[string][]byte
	gone     map[name]bool
}

// name is an object's key, or a log's name and an index from 1.
type name struct {
	key   string
	index uint64
}

// write is a write of the kit's whose answer was not known, which may land at any later time: a create or an append,
// whose tag is empty, while its name is absent, and a replace under its tag. No check writes a name after a delete or
// a trim of it, so one of those that lands late finds nothing to remove.
type write struct {
	tag  string
	data []byte
}

func (e *env) client(i int) journal.Journal {
	if i%2 == 0 {
		return e.a
	}
	return e.b
}

func (e *env) rel(key string) string {
	return strings.TrimPrefix(key, e.root)
}

func (e *env) rels(keys []string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = e.rel(k)
	}
	return out
}

func (e *env) fail(format string, args ...any) {
	e.failAs(e.rule, format, args...)
}

func (e *env) failAs(rule, format string, args ...any) {
	failure := rule + ": " + fmt.Sprintf(format, args...)
	e.mu.Lock()
	if !slices.Contains(e.failures, failure) {
		e.failures = append(e.failures, failure)
	}
	e.mu.Unlock()
	panic(abort{})
}

func (e *env) abortIfFailed() {
	e.mu.Lock()
	failed := len(e.failures) > 0
	e.mu.Unlock()
	if failed {
		panic(abort{})
	}
}

func (e *env) spawn(wg *sync.WaitGroup, f func()) {
	wg.Go(func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(abort); !ok {
					panic(r)
				}
			}
		}()
		f()
	})
}

func (e *env) cleanup() {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(e.ctx), time.Minute)
	defer cancel()
	var keys, entries int
	var last error
	for batch := range slices.Chunk(slices.Sorted(maps.Keys(e.keys)), 100) {
		if err := again(ctx, func() error { return e.a.Delete(ctx, batch...) }); err != nil {
			keys, last = keys+len(batch), err
		}
	}
	for log, indexes := range e.entries {
		for batch := range slices.Chunk(slices.Sorted(maps.Keys(indexes)), 100) {
			if err := again(ctx, func() error { return e.a.Trim(ctx, log, batch...) }); err != nil {
				entries, last = entries+len(batch), err
			}
		}
	}
	if last != nil {
		e.failures = append(e.failures, fmt.Sprintf("cleanup: %d keys and %d entries may be left under %s: %v", keys, entries, e.dir, last))
	}
}

func (e *env) trackKey(key string) {
	e.mu.Lock()
	e.keys[key] = true
	e.mu.Unlock()
}

func (e *env) trackEntry(log string, index uint64) {
	e.mu.Lock()
	if e.entries[log] == nil {
		e.entries[log] = map[uint64]bool{}
	}
	e.entries[log][index] = true
	e.mu.Unlock()
}

func (e *env) answered(n name, w write, tag string, err error) {
	if unknown(err) {
		e.mu.Lock()
		e.late[n] = append(e.late[n], w)
		e.mu.Unlock()
	} else if err == nil {
		e.tagged(n, tag, w.data)
	}
}

func (e *env) tagged(n name, tag string, data []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if tag != "" && len(e.late[n]) > 0 {
		if e.tags[n] == nil {
			e.tags[n] = map[string][]byte{}
		}
		e.tags[n][tag] = data
	}
}

func (e *env) removed(n name) {
	e.mu.Lock()
	e.gone[n] = true
	e.mu.Unlock()
}

// mayHold returns what a name may hold since the kit removed it: the bytes of each write of the kit's whose answer
// was not known and that can land there, a create or an append on the name absent and a replace on the bytes its
// tag names.
func (e *env) mayHold(n name) (held [][]byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.gone[n] {
		return nil
	}
	for grew := true; grew; {
		grew = false
		for _, w := range e.late[n] {
			from, ok := e.tags[n][w.tag]
			if (w.tag == "" || ok && among(held, from)) && !among(held, w.data) {
				held, grew = append(held, w.data), true
			}
		}
	}
	return held
}

func among(all [][]byte, data []byte) bool {
	return slices.ContainsFunc(all, func(h []byte) bool { return bytes.Equal(h, data) })
}

// landed reports whether a write that answered nil where a refusal was due is one of those mayHold follows, a replace
// on the bytes its tag names, and adds it to them.
func (e *env) landed(n name, w write) bool {
	e.mu.Lock()
	from, ok := e.tags[n][w.tag]
	e.mu.Unlock()
	if !ok || !among(e.mayHold(n), from) {
		return false
	}
	e.mu.Lock()
	e.late[n] = append(e.late[n], w)
	e.mu.Unlock()
	return true
}

func (e *env) data(label string) []byte {
	return fmt.Appendf(nil, "%s-%d", label, e.seq.Add(1))
}

func payload(size int, seed uint64) []byte {
	p := make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8), byte(seed >> 16), 1}).Read(p)
	return p
}

func show(b []byte) string {
	if len(b) <= 32 {
		return fmt.Sprintf("%q", b)
	}
	return fmt.Sprintf("%d bytes", len(b))
}

func describe(got, want []byte) string {
	if len(got) <= 32 && len(want) <= 32 {
		return fmt.Sprintf("%q, want %q", got, want)
	}
	if len(got) != len(want) {
		return fmt.Sprintf("%d bytes, want %d", len(got), len(want))
	}
	i := 0
	for got[i] == want[i] {
		i++
	}
	return fmt.Sprintf("%d bytes that differ from the %d written, first at offset %d", len(got), len(want), i)
}

func some(keys []string) string {
	if len(keys) <= 3 {
		return strings.Join(keys, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(keys[:3], ", "), len(keys)-3)
}

func unknown(err error) bool {
	return err != nil && !errors.Is(err, journal.ErrRefused) && !errors.Is(err, journal.ErrNotFound)
}

func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// again makes call again while its answer is not known, as Kitva's probe does, and returns the last answer.
func again(ctx context.Context, call func() error) error {
	for i, wait := 1, firstWait; ; i, wait = i+1, 2*wait {
		if err := call(); !unknown(err) || i == sends || !pause(ctx, wait) {
			return err
		}
	}
}

func (e *env) pause(what string, wait time.Duration) {
	if !pause(e.ctx, wait) {
		e.failAs("error", "%s: %v", what, e.ctx.Err())
	}
}

// never fails an answer that the call never gives.
func (e *env) never(what string, err error, answers ...error) {
	if slices.ContainsFunc(answers, func(a error) bool { return errors.Is(err, a) }) {
		return
	}
	switch {
	case errors.Is(err, journal.ErrRefused):
		e.failAs("rule 1", "%s answered refused, which that call never answers: %v", what, err)
	case errors.Is(err, journal.ErrNotFound):
		e.failAs("rule 1", "%s answered not found, which that call never answers: %v", what, err)
	}
}

func (e *env) sendOnce(what string, call func() error, answers ...error) error {
	if err := e.ctx.Err(); err != nil {
		e.failAs("error", "%s: %v", what, err)
	}
	err := call()
	e.never(what, err, answers...)
	return err
}

// send makes call as again does, and fails the check with error when its answer is still not known.
func (e *env) send(what string, call func() error, answers ...error) error {
	err := again(e.ctx, func() error { return e.sendOnce(what, call, answers...) })
	if unknown(err) {
		if e.ctx.Err() != nil {
			e.failAs("error", "%s: %v", what, e.ctx.Err())
		}
		e.failAs("error", "%s is not known after %d sends: %v", what, sends, err)
	}
	return err
}

func (e *env) get(j journal.Journal, key string) (data []byte, tag string, err error) {
	err = e.send("a get of "+e.rel(key), func() (err error) {
		data, tag, err = j.Get(e.ctx, key)
		return err
	}, journal.ErrNotFound)
	if err == nil && tag == "" {
		e.failAs("rule 7", "a get of %s answered an empty tag", e.rel(key))
	}
	if err == nil {
		e.tagged(name{key: key}, tag, data)
	}
	return data, tag, err
}

func (e *env) read(j journal.Journal, log string, index uint64) (data []byte, err error) {
	err = e.send(fmt.Sprintf("a read of entry %d of %s", index, e.rel(log)), func() (err error) {
		data, err = j.Read(e.ctx, log, index)
		return err
	}, journal.ErrNotFound)
	return data, err
}

func (e *env) createOnce(j journal.Journal, key string, data []byte) (string, error) {
	tag, err := j.Create(e.ctx, key, data)
	if err == nil && tag == "" {
		e.failAs("rule 7", "a create of %s answered an empty tag", e.rel(key))
	}
	return tag, err
}

func (e *env) create(j journal.Journal, key string, data []byte) (tag string, err error) {
	e.trackKey(key)
	err = e.send("a create of "+e.rel(key), func() (err error) {
		tag, err = e.createOnce(j, key, data)
		e.answered(name{key: key}, write{data: data}, tag, err)
		return err
	}, journal.ErrRefused)
	return tag, err
}

func (e *env) replaceOnce(j journal.Journal, key string, data []byte, tag string) (string, error) {
	newTag, err := j.Replace(e.ctx, key, data, tag)
	if err == nil && newTag == "" {
		e.failAs("rule 7", "a replace of %s answered an empty tag", e.rel(key))
	}
	return newTag, err
}

func (e *env) replace(j journal.Journal, key string, data []byte, tag string) (newTag string, err error) {
	e.trackKey(key)
	err = e.send("a replace of "+e.rel(key), func() (err error) {
		newTag, err = e.replaceOnce(j, key, data, tag)
		e.answered(name{key: key}, write{tag, data}, newTag, err)
		return err
	}, journal.ErrRefused)
	return newTag, err
}

func (e *env) appendEntry(j journal.Journal, log string, index uint64, data []byte) error {
	e.trackEntry(log, index)
	return e.send(fmt.Sprintf("an append of entry %d of %s", index, e.rel(log)), func() error {
		err := j.Append(e.ctx, log, index, data)
		e.answered(name{log, index}, write{data: data}, "", err)
		return err
	}, journal.ErrRefused)
}

func (e *env) list(j journal.Journal, dir string) (keys []string) {
	_ = e.send("a list of "+e.rel(dir), func() (err error) {
		keys, err = j.List(e.ctx, dir)
		return err
	})
	return keys
}

func (e *env) remove(j journal.Journal, keys ...string) {
	_ = e.send(fmt.Sprintf("a delete of %d keys from %s", len(keys), e.rel(keys[0])), func() error {
		return j.Delete(e.ctx, keys...)
	})
	for _, k := range keys {
		e.removed(name{key: k})
	}
}

func (e *env) trim(j journal.Journal, log string, indexes ...uint64) {
	_ = e.send(fmt.Sprintf("a trim of %d entries of %s", len(indexes), e.rel(log)), func() error {
		return j.Trim(e.ctx, log, indexes...)
	})
	for _, i := range indexes {
		e.removed(name{log, i})
	}
}

func (e *env) holds(j journal.Journal, key string, want []byte) string {
	got, tag, err := e.get(j, key)
	if err != nil {
		e.fail("a get of %s finds nothing, want %s", e.rel(key), show(want))
	}
	if !bytes.Equal(got, want) {
		e.fail("a get of %s finds %s", e.rel(key), describe(got, want))
	}
	return tag
}

// left reads key and reports whether it holds bytes that mayHold does not explain.
func (e *env) left(j journal.Journal, key string) ([]byte, bool) {
	got, _, err := e.get(j, key)
	return got, err == nil && !among(e.mayHold(name{key: key}), got)
}

func (e *env) absent(j journal.Journal, key string) {
	if got, ok := e.left(j, key); ok {
		e.fail("a get of %s finds %s, want not found", e.rel(key), show(got))
	}
}

func (e *env) entryHolds(j journal.Journal, log string, index uint64, want []byte) {
	got, err := e.read(j, log, index)
	if err != nil {
		e.fail("a read of entry %d of %s finds nothing, want %s", index, e.rel(log), show(want))
	}
	if !bytes.Equal(got, want) {
		e.fail("a read of entry %d of %s finds %s", index, e.rel(log), describe(got, want))
	}
}

func (e *env) entryLeft(j journal.Journal, log string, index uint64) ([]byte, bool) {
	got, err := e.read(j, log, index)
	return got, err == nil && !among(e.mayHold(name{log, index}), got)
}

func (e *env) entryAbsent(j journal.Journal, log string, index uint64) {
	if got, ok := e.entryLeft(j, log, index); ok {
		e.fail("a read of entry %d of %s finds %s, want not found", index, e.rel(log), show(got))
	}
}

// mustCreate creates key, which is absent. A refusal may be the kit's own write whose answer was lost, so it reads
// the key: its own bytes settle the refusal, anything else breaks the rule.
func (e *env) mustCreate(j journal.Journal, key string, data []byte) string {
	return e.createAs("rule 3", j, key, data)
}

func (e *env) createAs(rule string, j journal.Journal, key string, data []byte) string {
	tag, err := e.create(j, key, data)
	if err == nil {
		return tag
	}
	got, tag, gerr := e.get(j, key)
	switch {
	case gerr != nil:
		e.failAs(rule, "a create of the absent %s was refused and reading finds nothing there", e.rel(key))
	case !bytes.Equal(got, data):
		e.failAs(rule, "a create of the absent %s was refused and reading finds %s", e.rel(key), describe(got, data))
	}
	return tag
}

// mustReplace replaces key under tag, which is its current tag, and returns the new one.
func (e *env) mustReplace(j journal.Journal, key string, data []byte, tag, from string) string {
	newTag, err := e.replace(j, key, data, tag)
	if err == nil {
		if newTag == tag {
			e.failAs("rule 7", "a replace of %s with other bytes answered the tag it was given", e.rel(key))
		}
		return newTag
	}
	got, newTag, gerr := e.get(j, key)
	switch {
	case gerr != nil:
		e.failAs("rule 3", "a replace of %s under the tag a %s answered was refused and reading finds nothing there", e.rel(key), from)
	case bytes.Equal(got, data):
	default:
		e.failAs("rule 7", "a replace of %s under the tag a %s answered was refused, and reading finds %s", e.rel(key), from, show(got))
	}
	return newTag
}

func (e *env) mustAppend(j journal.Journal, log string, index uint64, data []byte) {
	e.appendAs("rule 3", j, log, index, data)
}

func (e *env) appendAs(rule string, j journal.Journal, log string, index uint64, data []byte) {
	if e.appendEntry(j, log, index, data) == nil {
		return
	}
	got, err := e.read(j, log, index)
	switch {
	case err != nil:
		e.failAs(rule, "an append of the absent entry %d of %s was refused and reading finds nothing there", index, e.rel(log))
	case !bytes.Equal(got, data):
		e.failAs(rule, "an append of the absent entry %d of %s was refused and reading finds %s", index, e.rel(log), describe(got, data))
	}
}

func (e *env) refusedCreate(j journal.Journal, key string, data []byte) {
	if _, err := e.create(j, key, data); err == nil {
		e.fail("a create of the existing %s answered nil, want refused", e.rel(key))
	}
}

func (e *env) refusedReplace(j journal.Journal, key string, data []byte, tag, state string) {
	if _, err := e.replace(j, key, data, tag); err == nil && !e.landed(name{key: key}, write{tag, data}) {
		e.fail("a replace of %s (%s) answered nil, want refused", e.rel(key), state)
	}
}

func (e *env) refusedAppend(j journal.Journal, log string, index uint64, data []byte) {
	if err := e.appendEntry(j, log, index, data); err == nil {
		e.fail("an append of the existing entry %d of %s answered nil, want refused", index, e.rel(log))
	}
}
