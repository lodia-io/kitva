package sim

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"go.kitva.io/kitva/journal"
)

// Gate returns j as p reaches it: every call waits at the gate for the scheduler, but a call on keys or a log under
// through, which nothing the schedule decides may touch, such as the probe's <prefix>probe/. A call whose context has no
// deadline fails the run, one that does not wait too. The data of a write is copied when the call is made.
func (p *Process) Gate(j journal.Journal, through string) journal.Journal {
	return &gate{j: j, p: p, through: through}
}

type gate struct {
	j       journal.Journal
	p       *Process
	through string
}

func (g *gate) passes(ctx context.Context, op string, names ...string) bool {
	if _, ok := ctx.Deadline(); !ok {
		g.p.run.Errorf("%s sent %s:%s with no deadline", g.p.name, op, strings.Join(names, "+"))
	}
	if g.through == "" {
		return false
	}
	for _, n := range names {
		if !strings.HasPrefix(n, g.through) {
			return false
		}
	}
	return true
}

func entry(log string, index uint64) string { return fmt.Sprintf("%slog/%020d", log, index) }

// object says whether key names an object of a checkpoint: a header object or a part.
func object(key string) bool {
	_, name, ok := strings.CutLast(key, "checkpoint/")
	return ok && name != "" && !strings.Contains(name, "/")
}

func damaged(data []byte) []byte {
	if len(data) == 0 {
		return data
	}
	data = slices.Clone(data)
	data[len(data)/2] ^= 0x10
	return data
}

func (g *gate) Get(ctx context.Context, key string) ([]byte, string, error) {
	if g.passes(ctx, "get", key) {
		return g.j.Get(ctx, key)
	}
	a := g.p.wait(ctx, &call{op: "get", key: key, object: object(key), do: func(ctx context.Context) returned {
		data, tag, err := g.j.Get(ctx, key)
		return returned{data: data, tag: tag, err: err}
	}})
	return a.data, a.tag, a.err
}

func (g *gate) Create(ctx context.Context, key string, data []byte) (string, error) {
	if g.passes(ctx, "create", key) {
		return g.j.Create(ctx, key, data)
	}
	data = slices.Clone(data)
	create := func(data []byte) func(context.Context) returned {
		return func(ctx context.Context) returned {
			tag, err := g.j.Create(ctx, key, data)
			return returned{tag: tag, err: err}
		}
	}
	c := &call{op: "create", key: key, write: true, do: create(data)}
	if c.object = object(key); c.object {
		c.rot = create(damaged(data))
	}
	a := g.p.wait(ctx, c)
	return a.tag, a.err
}

func (g *gate) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	if g.passes(ctx, "replace", key) {
		return g.j.Replace(ctx, key, data, tag)
	}
	data = slices.Clone(data)
	a := g.p.send(ctx, "replace", key, true, func(ctx context.Context) returned {
		newTag, err := g.j.Replace(ctx, key, data, tag)
		return returned{tag: newTag, err: err}
	})
	return a.tag, a.err
}

func (g *gate) List(ctx context.Context, dir string) ([]string, error) {
	if g.passes(ctx, "list", dir) {
		return g.j.List(ctx, dir)
	}
	a := g.p.send(ctx, "list", dir, false, func(ctx context.Context) returned {
		keys, err := g.j.List(ctx, dir)
		return returned{keys: keys, err: err}
	})
	return a.keys, a.err
}

func (g *gate) Delete(ctx context.Context, keys ...string) error {
	if g.passes(ctx, "delete", keys...) {
		return g.j.Delete(ctx, keys...)
	}
	keys = slices.Clone(keys)
	return g.p.send(ctx, "delete", strings.Join(keys, "+"), true, func(ctx context.Context) returned {
		return returned{err: g.j.Delete(ctx, keys...)}
	}).err
}

func (g *gate) Append(ctx context.Context, log string, index uint64, data []byte) error {
	if g.passes(ctx, "append", log) {
		return g.j.Append(ctx, log, index, data)
	}
	data = slices.Clone(data)
	return g.p.send(ctx, "append", entry(log, index), true, func(ctx context.Context) returned {
		return returned{err: g.j.Append(ctx, log, index, data)}
	}).err
}

func (g *gate) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	if g.passes(ctx, "read", log) {
		return g.j.Read(ctx, log, index)
	}
	a := g.p.send(ctx, "read", entry(log, index), false, func(ctx context.Context) returned {
		data, err := g.j.Read(ctx, log, index)
		return returned{data: data, err: err}
	})
	return a.data, a.err
}

func (g *gate) Trim(ctx context.Context, log string, indexes ...uint64) error {
	if g.passes(ctx, "trim", log) {
		return g.j.Trim(ctx, log, indexes...)
	}
	indexes = slices.Clone(indexes)
	key := log + "log/"
	if len(indexes) > 0 {
		key = entry(log, indexes[0])
		if len(indexes) > 1 {
			key += fmt.Sprintf("+%d", len(indexes)-1)
		}
	}
	return g.p.send(ctx, "trim", key, true, func(ctx context.Context) returned {
		return returned{err: g.j.Trim(ctx, log, indexes...)}
	}).err
}
