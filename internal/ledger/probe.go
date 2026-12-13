package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.kitva.io/kitva/journal"
)

// ErrBrokenRule is the probe's verdict on a journal that breaks a rule of its contract, which no wait mends.
var ErrBrokenRule = errors.New("ledger: the journal breaks a rule of its contract")

// probe proves, on objects and a log of its own, that the journal refuses what it must refuse, hands out tags
// that change with the bytes, keeps names apart and reads back what it was given: a journal that did not could let
// two writers in or lose what Kitva acknowledged. Every write carries bytes of its own, so a read says whose write
// it returns. A call whose answer is not known is sent again, and a refusal where success was due is settled by
// reading, since it may be the probe's own write. Only an answer that no late write of the probe's own can explain
// returns ErrBrokenRule; any other failure ends the try, and the next one runs under a new id.
func (l *Ledger) probe(ctx context.Context) error {
	j := l.Journal
	p := &prober{ctx: ctx, j: j, limit: l.Deadline, sent: map[string][][]byte{}}
	log := l.Prefix + "probe/" + l.id + "/"
	dir := log + "objects/"
	a, missing, lower, upper, big := dir+"a", dir+"missing", dir+"case/k", dir+"case/K", dir+"big"
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.TTL)
		defer cancel()
		_ = j.Delete(ctx, a, missing, lower, upper, big)
		_ = j.Trim(ctx, log, 1)
	}()

	if _, err := p.create(a, []byte("1")); err != nil {
		return err
	}
	if err := p.refused("a second create of "+a, a, []byte("2"), func(ctx context.Context, data []byte) error {
		_, err := j.Create(ctx, a, data)
		return err
	}); err != nil {
		return err
	}
	old, err := p.holds(a, []byte("1"))
	if err != nil {
		return err
	}
	tag, err := p.replace(a, []byte("3"), old)
	if err != nil {
		return err
	}
	if tag, err = p.replace(a, []byte("4"), tag); err != nil {
		return err
	}
	if err := p.refused("a replace of "+a+" under a tag it no longer has", a, []byte("5"), func(ctx context.Context, data []byte) error {
		_, err := j.Replace(ctx, a, data, old)
		return err
	}); err != nil {
		return err
	}
	if err := p.refused("a replace of "+a+` under "0"`, a, []byte("6"), func(ctx context.Context, data []byte) error {
		_, err := j.Replace(ctx, a, data, `"0"`)
		return err
	}); err != nil {
		return err
	}
	if err := p.refused("a replace of the missing "+missing, missing, []byte("7"), func(ctx context.Context, data []byte) error {
		_, err := j.Replace(ctx, missing, data, tag)
		return err
	}); err != nil {
		return err
	}
	if _, err := p.holds(a, []byte("4")); err != nil {
		return err
	}
	if _, _, err := p.get(missing); err == nil {
		return brokenRule("%s is there though every write of it was refused", missing)
	} else if !errors.Is(err, journal.ErrNotFound) {
		return err
	}

	for _, k := range []string{lower, upper} {
		if _, err := p.create(k, []byte(k)); err != nil {
			return err
		}
	}
	var keys []string
	if err := p.send("a list of "+dir+"case/", func(ctx context.Context) (err error) {
		keys, err = j.List(ctx, dir+"case/")
		return err
	}); err != nil {
		return err
	}
	for _, k := range []string{lower, upper} {
		if !slices.Contains(keys, k) {
			return brokenRule("a list of %scase/ misses %s", dir, k)
		}
	}

	payload := bytes.Repeat([]byte("8"), 400<<10)
	if _, err := p.create(big, payload); err != nil {
		return err
	}
	if _, err := p.holds(big, payload); err != nil {
		return err
	}
	if err := p.delete(big); err != nil {
		return err
	}
	if err := p.delete(a); err != nil {
		return err
	}
	if _, _, err := p.get(a); err == nil {
		return fmt.Errorf("ledger: probe: %s is there after its delete", a)
	} else if !errors.Is(err, journal.ErrNotFound) {
		return err
	}
	if err := p.delete(a); err != nil {
		return err
	}

	entry := key(log, "log", 1)
	p.sent[entry] = [][]byte{[]byte("9")}
	err = p.send("an append of "+entry, func(ctx context.Context) error { return j.Append(ctx, log, 1, []byte("9")) }, journal.ErrRefused)
	if errors.Is(err, journal.ErrRefused) {
		err = p.settle(entry, []byte("9"), func() ([]byte, error) { return p.read(log, 1) })
	}
	if err != nil {
		return err
	}
	if err := p.refused("a second append of "+entry, entry, []byte("10"), func(ctx context.Context, data []byte) error {
		return j.Append(ctx, log, 1, data)
	}); err != nil {
		return err
	}
	data, err := p.read(log, 1)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return brokenRule("%s is gone though nothing trimmed it", entry)
	case err != nil:
		return err
	case !bytes.Equal(data, []byte("9")):
		return brokenRule("%s holds bytes other than the first the probe appended", entry)
	}
	if _, err := p.read(log, 2); err == nil {
		return brokenRule("%s holds an entry the probe never appended", key(log, "log", 2))
	} else if !errors.Is(err, journal.ErrNotFound) {
		return err
	}
	if err := p.send("a trim of "+entry, func(ctx context.Context) error { return j.Trim(ctx, log, 1) }); err != nil {
		return err
	}
	if _, err := p.read(log, 1); err == nil {
		return fmt.Errorf("ledger: probe: %s is there after its trim", entry)
	} else if !errors.Is(err, journal.ErrNotFound) {
		return err
	}
	return nil
}

// prober runs one try of the probe, and keeps the bytes it sent to each name.
type prober struct {
	ctx   context.Context
	j     journal.Journal
	limit time.Duration
	sent  map[string][][]byte
}

func brokenRule(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrBrokenRule, fmt.Sprintf(format, args...))
}

// send sends call again while its answer is not known, four times at most and with twice as long after one that was
// cut, and returns its answer. A refusal or not found that the call cannot answer breaks a rule.
func (p *prober) send(what string, call func(context.Context) error, answers ...error) error {
	limit := p.limit
	for i, wait := 1, 20*time.Millisecond; ; i, wait = i+1, 2*wait {
		cut, err := within(p.ctx, limit, call)
		if err == nil || slices.ContainsFunc(answers, func(answer error) bool { return errors.Is(err, answer) }) {
			return err
		}
		if errors.Is(err, journal.ErrRefused) || errors.Is(err, journal.ErrNotFound) {
			return brokenRule("%s answered %v", what, err)
		}
		if cut {
			limit *= 2
		}
		if i == 4 {
			return fmt.Errorf("ledger: probe: %s: %w", what, err)
		}
		select {
		case <-p.ctx.Done():
			return fmt.Errorf("ledger: probe: %s: %w", what, p.ctx.Err())
		case <-time.After(wait):
		}
	}
}

func (p *prober) delete(key string) error {
	return p.send("a delete of "+key, func(ctx context.Context) error { return p.j.Delete(ctx, key) })
}

func (p *prober) read(log string, index uint64) (data []byte, err error) {
	err = p.send("a read of "+key(log, "log", index), func(ctx context.Context) (err error) {
		data, err = p.j.Read(ctx, log, index)
		return err
	}, journal.ErrNotFound)
	return data, err
}

func (p *prober) get(key string) (data []byte, tag string, err error) {
	err = p.send("a get of "+key, func(ctx context.Context) (err error) {
		data, tag, err = p.j.Get(ctx, key)
		return err
	}, journal.ErrNotFound)
	if err == nil && tag == "" {
		return nil, "", brokenRule("a get of %s answered an empty tag", key)
	}
	return data, tag, err
}

// holds returns the tag of key, which must hold want: nothing since the write of want could have changed it.
func (p *prober) holds(key string, want []byte) (string, error) {
	data, tag, err := p.get(key)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return "", brokenRule("%s is gone though nothing deleted it", key)
	case err != nil:
		return "", err
	case !bytes.Equal(data, want):
		return "", brokenRule("%s holds bytes other than the last the probe wrote", key)
	}
	return tag, nil
}

// write sends a write of data to key that must take effect, and returns its tag.
func (p *prober) write(key string, data []byte, call func(context.Context) (string, error)) (string, error) {
	p.sent[key] = append(p.sent[key], data)
	var tag string
	err := p.send("a write of "+key, func(ctx context.Context) (err error) {
		tag, err = call(ctx)
		return err
	}, journal.ErrRefused)
	if errors.Is(err, journal.ErrRefused) {
		err = p.settle(key, data, func() (got []byte, err error) {
			got, tag, err = p.get(key)
			return got, err
		})
	}
	if err == nil && tag == "" {
		return "", brokenRule("a write of %s answered an empty tag", key)
	}
	return tag, err
}

func (p *prober) create(key string, data []byte) (string, error) {
	return p.write(key, data, func(ctx context.Context) (string, error) { return p.j.Create(ctx, key, data) })
}

func (p *prober) replace(key string, data []byte, tag string) (string, error) {
	newTag, err := p.write(key, data, func(ctx context.Context) (string, error) { return p.j.Replace(ctx, key, data, tag) })
	if err == nil && newTag == tag {
		return "", brokenRule("a replace of %s with other bytes kept its tag", key)
	}
	return newTag, err
}

// settle reads name after a refusal where success was due. Its own bytes mean the refusal was its own attempt
// whose answer was lost; bytes of another of the probe's writes there, or nothing, leave the answer not known; and
// bytes the probe never sent there break a rule.
func (p *prober) settle(name string, want []byte, read func() ([]byte, error)) error {
	got, err := read()
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return fmt.Errorf("ledger: probe: %s was refused and is not there", name)
	case err != nil:
		return err
	case bytes.Equal(got, want):
		return nil
	case slices.ContainsFunc(p.sent[name], func(sent []byte) bool { return bytes.Equal(sent, got) }):
		return fmt.Errorf("ledger: probe: %s was refused and holds another of the probe's writes", name)
	}
	return brokenRule("%s holds bytes the probe never sent there", name)
}

// refused sends a write of data to name that the journal must refuse.
func (p *prober) refused(what, name string, data []byte, write func(context.Context, []byte) error) error {
	p.sent[name] = append(p.sent[name], data)
	err := p.send(what, func(ctx context.Context) error { return write(ctx, data) }, journal.ErrRefused)
	switch {
	case err == nil:
		return brokenRule("%s was accepted", what)
	case errors.Is(err, journal.ErrRefused):
		return nil
	}
	return err
}
