package ledger

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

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

func openOn(t *testing.T, j journal.Journal) error {
	_, err := Open(t.Context(), Config{Journal: j, Prefix: "t/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: testLog()})
	return err
}

var errUnknown = errors.New("the store answered 503")

func appliedThoughRefused(r *rogue, applies func(key, tag string) bool) func(context.Context, string, []byte, string) (string, error) {
	return func(ctx context.Context, key string, data []byte, tag string) (string, error) {
		newTag, err := r.Journal.Replace(ctx, key, data, tag)
		if errors.Is(err, journal.ErrRefused) && applies(key, tag) {
			if _, now, gerr := r.Journal.Get(ctx, key); gerr == nil {
				_, _ = r.Journal.Replace(ctx, key, data, now)
			} else {
				_, _ = r.Journal.Create(ctx, key, data)
			}
		}
		return newTag, err
	}
}

func TestTheProbeFindsEachBrokenRule(t *testing.T) {
	for _, c := range []struct {
		name   string
		breaks func(r *rogue)
	}{
		{"a second create accepted", func(r *rogue) {
			r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
				if _, tag, err := r.Journal.Get(ctx, key); err == nil {
					return r.Journal.Replace(ctx, key, data, tag)
				}
				return r.Journal.Create(ctx, key, data)
			}
		}},
		{"an empty tag from a create", func(r *rogue) {
			r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
				_, err := r.Journal.Create(ctx, key, data)
				return "", err
			}
		}},
		{"an empty tag from a get", func(r *rogue) {
			r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
				data, _, err := r.Journal.Get(ctx, key)
				return data, "", err
			}
		}},
		{"an empty tag from a replace", func(r *rogue) {
			r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				_, err := r.Journal.Replace(ctx, key, data, tag)
				return "", err
			}
		}},
		{"a replace that keeps the tag", func(r *rogue) {
			r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				_, err := r.Journal.Replace(ctx, key, data, tag)
				return tag, err
			}
		}},
		{"a replace under a tag the object no longer has", func(r *rogue) {
			r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				if _, now, err := r.Journal.Get(ctx, key); err == nil && tag != `"0"` {
					tag = now
				}
				return r.Journal.Replace(ctx, key, data, tag)
			}
		}},
		{`a replace under "0"`, func(r *rogue) {
			r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				if _, now, err := r.Journal.Get(ctx, key); err == nil && tag == `"0"` {
					tag = now
				}
				return r.Journal.Replace(ctx, key, data, tag)
			}
		}},
		{"a replace of a missing key", func(r *rogue) {
			r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				if _, _, err := r.Journal.Get(ctx, key); errors.Is(err, journal.ErrNotFound) {
					return r.Journal.Create(ctx, key, data)
				}
				return r.Journal.Replace(ctx, key, data, tag)
			}
		}},
		{"a replace of a missing key answered not found", func(r *rogue) {
			r.onReplace = func(ctx context.Context, key string, data []byte, tag string) (string, error) {
				if _, _, err := r.Journal.Get(ctx, key); errors.Is(err, journal.ErrNotFound) {
					return "", journal.ErrNotFound
				}
				return r.Journal.Replace(ctx, key, data, tag)
			}
		}},
		{"a delete answered refused", func(r *rogue) {
			r.onDelete = func(context.Context, ...string) error { return journal.ErrRefused }
		}},
		{"a replace under a tag the object no longer has applied though refused", func(r *rogue) {
			r.onReplace = appliedThoughRefused(r, func(key, tag string) bool { return strings.HasSuffix(key, "objects/a") && tag != `"0"` })
		}},
		{`a replace under "0" applied though refused`, func(r *rogue) {
			r.onReplace = appliedThoughRefused(r, func(_, tag string) bool { return tag == `"0"` })
		}},
		{"a replace of a missing key applied though refused", func(r *rogue) {
			r.onReplace = appliedThoughRefused(r, func(key, _ string) bool { return strings.HasSuffix(key, "objects/missing") })
		}},
		{"names that differ only in case", func(r *rogue) {
			r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
				return r.Journal.Get(ctx, strings.ToLower(key))
			}
			r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
				return r.Journal.Create(ctx, strings.ToLower(key), data)
			}
		}},
		{"a listing that misses a name", func(r *rogue) {
			r.onList = func(ctx context.Context, dir string) ([]string, error) {
				keys, err := r.Journal.List(ctx, dir)
				return slices.DeleteFunc(keys, func(k string) bool { return strings.HasSuffix(k, "case/K") }), err
			}
		}},
		{"a large object read back cut", func(r *rogue) {
			r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
				data, tag, err := r.Journal.Get(ctx, key)
				if len(data) > 300<<10 {
					data = data[:300<<10]
				}
				return data, tag, err
			}
		}},
		{"an object read back with other bytes", func(r *rogue) {
			r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
				data, tag, err := r.Journal.Get(ctx, key)
				if strings.HasSuffix(key, "objects/a") && err == nil {
					data = append(slices.Clone(data), 'x')
				}
				return data, tag, err
			}
		}},
		{"an object gone though nothing deleted it", func(r *rogue) {
			r.onGet = func(ctx context.Context, key string) ([]byte, string, error) {
				if strings.HasSuffix(key, "objects/a") {
					return nil, "", journal.ErrNotFound
				}
				return r.Journal.Get(ctx, key)
			}
		}},
		{"a refused create of an object that holds bytes the probe never sent", func(r *rogue) {
			r.onCreate = func(ctx context.Context, key string, data []byte) (string, error) {
				if strings.HasSuffix(key, "objects/a") {
					_, _ = r.Journal.Create(ctx, key, []byte("z"))
				}
				return r.Journal.Create(ctx, key, data)
			}
		}},
		{"a second append accepted", func(r *rogue) {
			r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
				if err := r.Journal.Trim(ctx, log, index); err != nil {
					return err
				}
				return r.Journal.Append(ctx, log, index, data)
			}
		}},
		{"a refused append of an entry that holds bytes the probe never sent", func(r *rogue) {
			r.onAppend = func(ctx context.Context, log string, index uint64, data []byte) error {
				_ = r.Journal.Append(ctx, log, index, []byte("z"))
				return r.Journal.Append(ctx, log, index, data)
			}
		}},
		{"an entry read back with other bytes", func(r *rogue) {
			r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
				data, err := r.Journal.Read(ctx, log, index)
				if err == nil {
					data = append(slices.Clone(data), 'x')
				}
				return data, err
			}
		}},
		{"an entry gone though nothing trimmed it", func(r *rogue) {
			r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
				return nil, journal.ErrNotFound
			}
		}},
		{"an entry the probe never appended", func(r *rogue) {
			r.onRead = func(ctx context.Context, log string, index uint64) ([]byte, error) {
				if index == 2 {
					return []byte("9"), nil
				}
				return r.Journal.Read(ctx, log, index)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := &rogue{Journal: mem.New()}
				c.breaks(r)
				err := openOn(t, r)
				t.Logf("Open: %v", err)
				if !errors.Is(err, ErrBrokenRule) {
					t.Errorf("Open on a journal with %s: %v, want ErrBrokenRule", c.name, err)
				}
			})
		})
	}
}

func TestTheProbePassesWhereItsOwnWritesExplainAnAnswer(t *testing.T) {
	for _, c := range []struct {
		name   string
		answer error
		ops    []string
		on     string
	}{
		{"a create refused after it landed", journal.ErrRefused, []string{"create"}, ""},
		{"a replace refused after it landed", journal.ErrRefused, []string{"replace"}, ""},
		{"an append refused after it landed", journal.ErrRefused, []string{"append"}, ""},
		{"the first answer of each call lost", errUnknown, []string{"get", "create", "replace", "list", "delete", "append", "read", "trim"}, ""},
		{"a create whose answer was lost settled by reading and then listed", errUnknown, []string{"create"}, "case/K"},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := mem.New()
				answered := map[string]bool{}
				var logs []string
				m.After = func(call mem.Call) error {
					if call.Op == "append" {
						logs = append(logs, call.Log)
					}
					if !slices.Contains(c.ops, call.Op) || answered[call.Op] || !strings.HasSuffix(strings.Join(call.Keys, ","), c.on) {
						return nil
					}
					answered[call.Op] = true
					return c.answer
				}
				err := openOn(t, m)
				keys, _ := m.List(context.Background(), "t/probe/")
				var entries []uint64
				for _, log := range logs {
					entries = append(entries, m.Indexes(log)...)
				}
				t.Logf("Open: %v; left behind %v and entries %v", err, keys, entries)
				if err != nil {
					t.Errorf("Open on a journal that keeps every rule failed: %v", err)
				}
				if len(keys) > 0 || len(entries) > 0 {
					t.Errorf("the probe left %v and entries %v behind", keys, entries)
				}
			})
		})
	}
}

func TestTheProbeRemovesWhatItWroteOnAWayOutWithoutAVerdict(t *testing.T) {
	for _, c := range []struct {
		name  string
		fails func(mem.Call) bool
	}{
		{"every append not known", func(c mem.Call) bool { return c.Op == "append" }},
		{"every read of the large object not known", func(c mem.Call) bool {
			return c.Op == "get" && strings.HasSuffix(c.Keys[0], "/objects/big")
		}},
		{"every read past the entry not known", func(c mem.Call) bool { return c.Op == "read" && c.Indexes[0] == 2 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := mem.New()
				var log string
				m.Before = func(call mem.Call) error {
					if call.Op == "append" {
						log = call.Log
					}
					if c.fails(call) {
						return errUnknown
					}
					return nil
				}
				err := openOn(t, m)
				m.Before = nil
				keys, _ := m.List(context.Background(), "t/probe/")
				entries := m.Indexes(log)
				t.Logf("Open: %v; left behind %v and the entries %v", err, keys, entries)
				if err == nil || errors.Is(err, ErrBrokenRule) {
					t.Errorf("Open: %v, want an error with no verdict", err)
				}
				if len(keys) > 0 || len(entries) > 0 {
					t.Errorf("a probe that ended without a verdict left %v and the entries %v", keys, entries)
				}
			})
		})
	}
}

func TestTheProbeRemovesWhatItWroteOnceItsContextHasEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &rogue{Journal: mem.New()}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var log string
		r.onAppend = func(ctx context.Context, name string, index uint64, data []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			log = name
			defer cancel()
			return r.Journal.Append(ctx, name, index, data)
		}
		r.onDelete = func(ctx context.Context, keys ...string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return r.Journal.Delete(ctx, keys...)
		}
		r.onTrim = func(ctx context.Context, name string, indexes ...uint64) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return r.Journal.Trim(ctx, name, indexes...)
		}
		_, err := Open(ctx, Config{Journal: r, Prefix: "t/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: testLog()})
		keys, _ := r.Journal.List(context.Background(), "t/probe/")
		entries := r.Indexes(log)
		t.Logf("Open, stopped at the probe's append, which landed: %v; left behind %v and the entries %v", err, keys, entries)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Open stopped inside the probe: %v, want the context's error", err)
		}
		if log == "" || len(keys) > 0 || len(entries) > 0 {
			t.Errorf("a probe stopped after its append to %q left %v and the entries %v", log, keys, entries)
		}
	})
}

func TestTheProbeReturnsWithinTheLocksValidityOnceCancelledOnAJournalThatStopsAnswering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &wire{Journal: mem.New(), t: t}
		defer w.openAll()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		const ttl = 600 * time.Millisecond
		var cancelled time.Time
		w.on("append", "t/probe/*", hold, meanwhile(func() {
			w.on("*", "t/*", hold, every)
			cancelled = time.Now()
			cancel()
		}))
		opened := make(chan error, 1)
		go func() {
			_, err := Open(ctx, Config{Journal: w, Prefix: "t/", TTL: ttl, Renew: 100 * time.Millisecond, Log: testLog()})
			opened <- err
		}()
		select {
		case err := <-opened:
			took := time.Since(cancelled)
			t.Logf("Open, cancelled at the probe's append on a journal that stops answering: %v, %v after the cancel", err, took)
			if err == nil || took > ttl {
				t.Errorf("Open returned %v %v after its cancel, want an error within the lock's validity %v", err, took, ttl)
			}
		case <-time.After(time.Minute):
			t.Errorf("Open had not returned a minute after its cancel on a journal that stops answering")
		}
	})
}

func TestTheProbeGivesNoVerdictWhereItsOwnWritesMayExplainAnAnswer(t *testing.T) {
	for _, c := range []struct {
		name   string
		breaks func(r *rogue)
	}{
		{"answers never known", func(r *rogue) {
			r.onCreate = func(context.Context, string, []byte) (string, error) { return "", errUnknown }
		}},
		{"a refused create of an object that is not there", func(r *rogue) {
			r.onCreate = func(context.Context, string, []byte) (string, error) { return "", journal.ErrRefused }
		}},
		{"an object found after its delete", func(r *rogue) {
			r.onDelete = func(context.Context, ...string) error { return nil }
		}},
		{"an entry found after its trim", func(r *rogue) {
			r.onTrim = func(context.Context, string, ...uint64) error { return nil }
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := &rogue{Journal: mem.New()}
				c.breaks(r)
				err := openOn(t, r)
				t.Logf("Open: %v", err)
				if err == nil || errors.Is(err, ErrBrokenRule) {
					t.Errorf("Open on a journal with %s: %v, want an error with no verdict", c.name, err)
				}
			})
		})
	}
}
