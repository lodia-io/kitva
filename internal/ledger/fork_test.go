package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/sim"
	"go.kitva.io/kitva/journal"
)

func holds(h *harness, prefix string) map[string]string {
	all := map[string]string{}
	keys, _ := h.mem.List(context.Background(), prefix)
	for _, k := range keys {
		data, _, _ := h.mem.Get(context.Background(), k)
		all[k] = string(data)
	}
	for _, n := range h.mem.Indexes(prefix) {
		data, _ := h.mem.Read(context.Background(), prefix, n)
		all[key(prefix, "log", n)] = string(data)
	}
	return all
}

func besidesTheProbe(all map[string]string) []string {
	return slices.DeleteFunc(slices.Sorted(maps.Keys(all)), func(k string) bool { return strings.Contains(k, "/probe/") })
}

func (h *harness) source() {
	h.t.Helper()
	a := twoCheckpoints(h)
	h.must(a.Append(h.ctx, txn(5)))
	a.Release(h.ctx)
}

type counted struct {
	journal.Journal
	mu    *sync.Mutex
	calls *[]string
	at    func(n int, op, key string)
}

func (c *counted) call(op, key string) {
	c.mu.Lock()
	*c.calls = append(*c.calls, op+" "+key)
	n := len(*c.calls)
	c.mu.Unlock()
	if c.at != nil {
		c.at(n, op, key)
	}
}

func (c *counted) Get(ctx context.Context, key string) ([]byte, string, error) {
	c.call("get", key)
	return c.Journal.Get(ctx, key)
}

func (c *counted) Create(ctx context.Context, key string, data []byte) (string, error) {
	c.call("create", key)
	return c.Journal.Create(ctx, key, data)
}

func (c *counted) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	c.call("replace", key)
	return c.Journal.Replace(ctx, key, data, tag)
}

func (c *counted) List(ctx context.Context, dir string) ([]string, error) {
	c.call("list", dir)
	return c.Journal.List(ctx, dir)
}

func (c *counted) Delete(ctx context.Context, keys ...string) error {
	c.call("delete", keys[0])
	return c.Journal.Delete(ctx, keys...)
}

func (c *counted) Append(ctx context.Context, log string, index uint64, data []byte) error {
	c.call("append", key(log, "log", index))
	return c.Journal.Append(ctx, log, index, data)
}

func (c *counted) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	c.call("read", key(log, "log", index))
	return c.Journal.Read(ctx, log, index)
}

func (c *counted) Trim(ctx context.Context, log string, indexes ...uint64) error {
	c.call("trim", log)
	return c.Journal.Trim(ctx, log, indexes...)
}

func (h *harness) forkCalling(at func(n int, op, key string)) (*Forked, *recorded, []string, error) {
	var calls []string
	c := &counted{Journal: &wire{Journal: h.mem, t: h.t}, mu: &sync.Mutex{}, calls: &calls, at: at}
	f, state, err := h.forkOn(c, c, "t/", "x/")
	return f, state, calls, err
}

func theCallsOfAFork(t *testing.T) (calls []string, claim int) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		f, state, all, err := h.forkCalling(nil)
		h.must(err)
		if f.Index != 5 || f.Revision != 5 || f.Keys != 8 || state.restored != 3 || !slices.Equal(state.replayed, []int64{4, 5}) {
			t.Fatalf("the fork stands at %+v and holds %s", *f, state)
		}
		calls = all
	})
	claim = slices.Index(calls, "create x/lock") + 1
	if claim == 0 {
		t.Fatalf("the fork claimed nothing: %v", calls)
	}
	return calls, claim
}

func TestAForkWritesItsSourcesStateAsTheChildsFirstCheckpointAndAsksTheSourceForReadsAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		before := holds(h, "t/")
		there := sim.NewShared()
		sw, cw := &wire{Journal: h.mem, t: t}, &wire{Journal: there, t: t}
		f, _, err := h.forkOn(sw, cw, "t/", "x/")
		h.must(err)
		if after := holds(h, "t/"); !maps.Equal(after, before) {
			t.Errorf("the fork left its source with %v, where it had %v", slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
		}
		for _, c := range sw.sent("*", "*") {
			if !slices.Contains([]string{"get", "list", "read"}, c.op) {
				t.Errorf("the fork sent its source %s %s", c.op, c.key)
			}
		}
		c, err := sim.ReadCheckpoint(h.ctx, there, key("x/", "checkpoint", 5))
		h.must(err)
		if f.Index != 5 || c.Header.Revision != 5 || c.Header.Term != 1 || len(c.Header.TermStarts) > 0 || !sameKVs(c.KVs, randomKVs(8, 40, 3)) {
			t.Errorf("the fork %+v has the checkpoint %v with %d keys", *f, c.Header, len(c.KVs))
		}
		if lock := there.LockOf("x/"); !lock.Released || lock.Unfinished || lock.Term != 1 || lock.Floor != 5 || lock.Collected != 5 {
			t.Errorf("the fork's lock is %v", lock)
		}
		if broken := there.Broken(); len(broken) > 0 {
			t.Errorf("broken: %v", broken)
		}
		taken := cw.sent("replace", "x/lock")
		if creates := cw.sent("create", "x/*"); len(taken) != 1 || creates[len(creates)-1].at.After(taken[0].at) {
			t.Errorf("the lock was finished by %v before the last of %d creates", taken, len(creates))
		}
		for _, c := range cw.sent("*", "x/probe/*") {
			if c.limit < time.Second {
				t.Errorf("the fork's probe sent %s %s with %v", c.op, c.key, c.limit)
			}
		}
	})
}

func TestAForkThatFailsAtAnyOfItsCallsLeavesItsSourceAsItWasAndSaysWhatBecameOfTheChild(t *testing.T) {
	calls, claim := theCallsOfAFork(t)
	for _, m := range []struct {
		name string
		mode mode
	}{{"answered with errors", fail}, {"not answered", hold}, {"answered once it was done", lose}} {
		for n := range calls {
			t.Run(fmt.Sprintf("%s from call %d on, %s", m.name, n+1, calls[n]), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					h.source()
					before := holds(h, "t/")
					w := &wire{Journal: h.mem, t: t}
					defer w.openAll()
					w.on("*", "*", m.mode, every, func(p *plan) { p.skip = n })
					began := time.Now()
					f, _, err := h.forkOn(w, w, "t/", "x/")
					if err == nil {
						t.Fatalf("the fork answered %+v", *f)
					}
					if took := time.Since(began); took > 12*time.Minute {
						t.Errorf("the fork ended after %v", took)
					}
					if after := holds(h, "t/"); !maps.Equal(after, before) {
						t.Errorf("the fork that failed with %v left its source with %v, where it had %v", err, slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
					}
					w.openAll()
					synctest.Wait()
					left, lock := besidesTheProbe(holds(h, "x/")), h.mem.LockOf("x/")
					switch claimed := n+1 >= claim; {
					case !claimed && (!strings.Contains(err.Error(), runAgain) || len(left) > 0):
						t.Errorf("the fork that failed before its claim left %v and said %q", left, err)
					case claimed && !strings.Contains(err.Error(), abandoned):
						t.Errorf("the fork that failed at or after its claim left %v and said %q", left, err)
					case claimed && lock.Holder != "" && !lock.Unfinished != strings.Contains(err.Error(), "the child may be whole") && !lock.Unfinished:
						t.Errorf("the fork that left %v said %q", lock, err)
					}
				})
			})
		}
	}
}

func TestAnInterruptedForkSaysWhatBecameOfTheChild(t *testing.T) {
	calls, claim := theCallsOfAFork(t)
	for n := range calls {
		t.Run(fmt.Sprintf("at call %d, %s", n+1, calls[n]), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				h.source()
				w := &wire{Journal: h.mem, t: t}
				defer w.openAll()
				held := w.on("*", "*", hold, every, func(p *plan) { p.skip = n })
				ctx, stop := context.WithCancel(h.ctx)
				ended := make(chan error, 1)
				go func() {
					_, err := Fork(ctx, Config{Journal: w, Prefix: "t/", Log: h.log}, Config{Journal: w, Prefix: "x/", Log: h.log}, &recorded{})
					ended <- err
				}()
				<-held.reached
				began := time.Now()
				stop()
				err := <-ended
				if took := time.Since(began); took > 10*time.Second || !errors.Is(err, context.Canceled) {
					t.Errorf("the fork ended %v after it was interrupted, with %v", took, err)
				}
				want := runAgain
				if n+1 >= claim {
					want = abandoned
				}
				if n+1 == len(calls) {
					want = "the child may be whole"
				}
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the fork said %q, want %q", err, want)
				}
			})
		})
	}
}

func TestANodeStartedAtEachCallOfAForkNeverServesItsPrefixEmptyOnceItIsForked(t *testing.T) {
	calls, _ := theCallsOfAFork(t)
	for n := range calls {
		t.Run(fmt.Sprintf("at call %d, %s", n+1, calls[n]), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				h.source()
				x, _ := h.openAt("x/")
				state := &recorded{}
				began := make(chan error, 1)
				_, _, _, err := h.forkCalling(func(at int, _, _ string) {
					if at != n+1 {
						return
					}
					go func() {
						if err := x.Load(h.ctx, state); err != nil {
							began <- err
							return
						}
						if err := <-h.acquire(x, state); err != nil {
							began <- err
							return
						}
						began <- x.Begin(h.ctx, state)
					}()
					synctest.Wait()
				})
				h.must(<-began)
				if err == nil != state.has(5) {
					t.Errorf("the fork answered %v and the node serves %s", err, state)
				}
				if err != nil && !errors.Is(err, errInUse) {
					t.Errorf("the fork whose prefix a node took answered %v", err)
				}
				if checkpoints := h.list("x/checkpoint/"); err != nil && len(checkpoints) > 0 {
					t.Errorf("the fork whose prefix a node took wrote %v", checkpoints)
				}
				h.must(x.Append(h.ctx, txn(10)))
			})
		})
	}
}

func TestTwoForksWhoseNamesFlattenAlikeLiveOnWhileTheirSourceAndEachOtherCollect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := h.serveAt("t/")
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		h.must(a.Append(h.ctx, txn(3)))
		h.fork("t/", "a_b/")
		x, _ := h.serveAt("a_b/")
		collect := func(l *Ledger, from, to int64) {
			for rev := from; rev <= to; rev++ {
				h.must(l.Append(h.ctx, txn(rev)))
				h.checkpoint(l, rev)
			}
		}
		collect(x, 10, 11)
		h.fork("t/", "a/b/")
		collect(x, 12, 14)
		collect(a, 4, 6)
		y, state := h.serveAt("a/b/")
		if !state.has(3) {
			t.Errorf("a/b/ serves %s, without its source's revision 3", state)
		}
		collect(y, 20, 22)
		collect(x, 15, 16)
		for prefix, rev := range map[string]int64{"t/": 6, "a_b/": 16, "a/b/": 22} {
			l, _ := h.openAt(prefix)
			state := &recorded{}
			if err := l.Load(h.ctx, state); err != nil || state.restored != rev {
				t.Errorf("a start of %s loads %v, %s, want revision %d", prefix, err, state, rev)
			}
		}
	})
}

func TestAForkOfAForkThatNoNodeHasServedHoldsTheSameState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		first, _ := h.fork("t/", "x/")
		second, _ := h.fork("x/", "y/")
		if *second != *first {
			t.Errorf("the fork of a fork is %+v, want %+v", *second, *first)
		}
		y, state := h.serveAt("y/")
		if state.restored != 5 || len(state.kvs) != 8 || y.Term() != 2 || y.Loaded() != 6 {
			t.Errorf("the fork of a fork serves %s with %d keys at term %d, its term start at %d", state, len(state.kvs), y.Term(), y.Loaded())
		}
	})
}

func TestAForksFirstWriterBeginsAboveItsSourcesTermsAndCollectsNothingAtOrBelowItsFirstCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		for rev := int64(2); rev <= 3; rev++ {
			w, _ := h.serveAt("t/")
			h.must(w.Append(h.ctx, txn(rev)))
			w.Release(h.ctx)
		}
		f, _ := h.fork("t/", "x/")
		var trimmed, deleted []string
		h.mem.OnLanded(func(c mem.Call) {
			switch c.Op {
			case "trim":
				if c.Log == "x/" {
					trimmed = append(trimmed, fmt.Sprint(c.Indexes))
				}
			case "delete":
				if strings.HasPrefix(c.Keys[0], "x/checkpoint/") {
					deleted = append(deleted, c.Keys...)
				}
			}
		})
		x, _ := h.serveAt("x/")
		if f.Index != 4 || x.Term() != 3 || x.Loaded() != 5 {
			t.Errorf("the fork at %d of a source of two terms begins at %d, term %d", f.Index, x.Loaded(), x.Term())
		}
		h.must(x.Append(h.ctx, txn(10)))
		h.checkpoint(x, 10)
		if floor := h.mem.LockOf("x/").Floor; len(trimmed)+len(deleted) > 0 || floor != 4 {
			t.Errorf("with one checkpoint of its own the child trimmed %v and deleted %v at floor %d", trimmed, deleted, floor)
		}
		h.must(x.Append(h.ctx, txn(11)))
		h.checkpoint(x, 11)
		if !slices.Equal(trimmed, []string{"[6]"}) || !slices.Equal(deleted, []string{key("x/", "checkpoint", 4)}) {
			t.Errorf("with two checkpoints of its own the child trimmed %v and deleted %v, want 6 and the fork's", trimmed, deleted)
		}
	})
}

func TestAForksDamagedCheckpointEndsAStartAndBeginsNoEmptyCluster(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		f, _ := h.fork("t/", "x/")
		damage(h, key("x/", "checkpoint", f.Index), flip(func(n int) int { return n / 2 }))
		x, _ := h.openAt("x/")
		state := &recorded{}
		h.must(<-h.acquire(x, state))
		if err := x.Begin(h.ctx, state); !errors.Is(err, errDamaged) || len(h.mem.Indexes("x/")) > 0 {
			t.Errorf("Begin answered %v over %s, and the child's log holds %v", err, state, h.mem.Indexes("x/"))
		}
	})
}

func TestANodeWaitsAtAFailedForksLockForEverAndSaysSoOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		w := &wire{Journal: h.mem, t: t}
		w.on("replace", "x/lock", fail, every)
		if _, _, err := h.forkOn(w, w, "t/", "x/"); err == nil {
			t.Fatal("the fork whose lock cannot be replaced answered nil")
		}
		logged := &logLines{}
		h.log = slog.New(slog.NewTextHandler(logged, nil))
		x, xw := h.openAt("x/")
		state := &recorded{}
		taken := h.acquire(x, state)
		time.Sleep(10 * time.Second)
		lock, _, err := h.mem.Get(h.ctx, "x/lock")
		h.must(err)
		h.must(h.mem.Delete(h.ctx, h.list("x/checkpoint/")...))
		for range 2 {
			time.Sleep(time.Hour)
			select {
			case err := <-taken:
				t.Fatalf("the node took the lock of an unfinished fork: %v", err)
			default:
			}
		}
		y, _ := h.openAt("x/")
		again := h.acquire(y, &recorded{})
		time.Sleep(time.Minute)
		if len(again) > 0 {
			t.Error("a second node took the lock of an unfinished fork")
		}
		now, _, err := h.mem.Get(h.ctx, "x/lock")
		if err != nil || !bytes.Equal(now, lock) {
			t.Errorf("the lock of an unfinished fork went from %s to %s, %v", lock, now, err)
		}
		if writes := append(xw.sent("replace", "x/lock"), xw.sent("create", "x/lock")...); len(writes) > 0 {
			t.Errorf("the node that waits wrote the lock %v", writes)
		}
		said := slices.DeleteFunc(logged.aboveInfo(), func(line string) bool { return !strings.Contains(line, "a fork is being written under this prefix") })
		if len(said) != 2 || !strings.Contains(said[0], abandoned) || !strings.Contains(said[0], `prefix=x/`) {
			t.Errorf("the two nodes that wait said %q", said)
		}
		if f, _, err := h.forkOn(w, w, "t/", "x/"); !errors.Is(err, errInUse) || !strings.Contains(err.Error(), elsewhere) {
			t.Errorf("a fork into a failed fork's prefix answered %v, %v", f, err)
		}
		if f, _, err := h.forkOn(w, w, "x/", "y/"); err == nil || !strings.Contains(err.Error(), "has not finished") {
			t.Errorf("a fork of a failed fork answered %v, %v", f, err)
		}
	})
}

func TestANodeThatWaitsAtTheMarkServesTheForkOnceItHasFinished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		w := &wire{Journal: h.mem, t: t}
		written := w.on("create", key("x/", "checkpoint", 5), hold)
		forked := make(chan error, 1)
		go func() {
			_, _, err := h.forkOn(w, w, "t/", "x/")
			forked <- err
		}()
		<-written.reached
		x, _ := h.openAt("x/")
		state := &recorded{}
		h.must(x.Load(h.ctx, state))
		taken := h.acquire(x, state)
		time.Sleep(20 * time.Second)
		if len(taken) > 0 {
			t.Fatal("the node took the lock of an unfinished fork")
		}
		written.open()
		h.must(<-forked)
		finished := time.Now()
		h.must(<-taken)
		if took := time.Since(finished); took > 3*x.Renew {
			t.Errorf("the node took the finished fork's lock after %v", took)
		}
		h.must(x.Begin(h.ctx, state))
		if state.restored != 5 || x.Loaded() != 6 || x.Term() != 2 {
			t.Errorf("the node serves %s at %d, term %d", state, x.Loaded(), x.Term())
		}
	})
}

func TestAForkWhoseLastAnswerIsLostHasFinished(t *testing.T) {
	for _, c := range []struct {
		name string
		node bool
	}{{"with nobody waiting", false}, {"while a node takes the lock", true}} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				h.source()
				w := &wire{Journal: h.mem, t: t}
				w.on("replace", "x/lock", lose)
				x, _ := h.openAt("x/")
				state := &recorded{}
				began := make(chan error, 1)
				w.on("create", key("x/", "checkpoint", 5), hold, meanwhile(func() {
					if !c.node {
						return
					}
					go func() {
						h.must(x.Load(h.ctx, state))
						h.must(<-h.acquire(x, state))
						began <- x.Begin(h.ctx, state)
					}()
				})).open()
				if _, _, err := h.forkOn(w, w, "t/", "x/"); err != nil {
					t.Errorf("the fork whose last answer was lost answered %v", err)
				}
				if c.node {
					h.must(<-began)
				} else {
					x, state = h.serveAt("x/")
				}
				if lock := h.mem.LockOf("x/"); !state.has(5) || lock.Holder != x.id || lock.Unfinished {
					t.Errorf("the node serves %s under %v", state, lock)
				}
			})
		})
	}
}

func TestAForkWhoseLockIsDeletedByHandBeforeItsEndFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		w := &wire{Journal: h.mem, t: t}
		w.on("replace", "x/lock", hold, meanwhile(func() { h.must(h.mem.Delete(h.ctx, "x/lock")) })).open()
		if _, _, err := h.forkOn(w, w, "t/", "x/"); !errors.Is(err, errUnclaimed) || strings.Contains(err.Error(), "may be whole") {
			t.Errorf("the fork whose lock was deleted answered %v", err)
		}
	})
}

func TestAForksClaimWhoseAnswerIsLostIsSettledByARead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		w := &wire{Journal: h.mem, t: t}
		w.on("create", "x/lock", lose).open()
		if _, _, err := h.forkOn(w, w, "t/", "x/"); err != nil || len(w.sent("create", "x/lock")) != 1 {
			t.Fatalf("the fork whose claim's answer was lost answered %v after %d creates", err, len(w.sent("create", "x/lock")))
		}
		h.serveAt("x/")
	})
}

func TestAForksClaimAndItsEndAreSentFourTimesWithHalfAMinuteEach(t *testing.T) {
	for _, c := range []struct{ op, says string }{{"create", "the child may be claimed"}, {"replace", "the child may be whole"}} {
		for _, m := range []mode{fail, hold} {
			t.Run(fmt.Sprint(c.op, " ", m), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					h.source()
					w := &wire{Journal: h.mem, t: t}
					p := w.on(c.op, "x/lock", m, every)
					began := time.Now()
					_, _, err := h.forkOn(w, w, "t/", "x/")
					if err == nil || !strings.Contains(err.Error(), c.says) || !strings.Contains(err.Error(), abandoned) {
						t.Errorf("the fork answered %v", err)
					}
					if got := w.limits(c.op, "x/lock"); !slices.Equal(got, seconds(30, 30, 30, 30)) {
						t.Errorf("the %s was sent with %v", c.op, got)
					}
					if took := time.Since(began); took > 2*time.Minute+time.Second {
						t.Errorf("the fork ended after %v", took)
					}
					p.open()
					synctest.Wait()
					if c.op == "replace" && m == hold {
						if _, state := h.serveAt("x/"); !state.has(5) {
							t.Errorf("the child whose end landed late serves %s", state)
						}
					}
				})
			})
		}
	}
}

var forkReads = []struct {
	op, key string
	limits  []time.Duration
	errors  time.Duration
}{
	{"get", "t/lock", seconds(2, 4, 8, 16, 32, 60, 60, 60), time.Minute},
	{"get", "x/lock", seconds(2, 4, 8, 16, 32, 60, 60, 60), time.Minute},
	{"list", "x/checkpoint/", seconds(2, 4, 8, 16, 32, 60, 60, 60), time.Minute},
	{"read", key("x/", "log", 1), seconds(2, 4, 8, 16, 32, 60, 60, 60), time.Minute},
	{"list", "t/checkpoint/", seconds(2, 4, 8, 16, 32, 60, 60, 60), time.Minute},
	{"read", key("t/", "log", 5), seconds(2, 4, 8, 16, 32, 60, 60, 60), time.Minute},
	{"get", key("t/", "checkpoint", 3), seconds(30, 60, 120), 0},
}

func TestAForksReadThatIsAnsweredWithErrorsEndsAfterAMinute(t *testing.T) {
	for _, c := range forkReads {
		if c.errors == 0 {
			continue
		}
		t.Run(c.op+" "+c.key, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				h.source()
				logged := &logLines{}
				h.log = slog.New(slog.NewTextHandler(logged, nil))
				w := &wire{Journal: h.mem, t: t}
				w.on(c.op, c.key, fail, every)
				_, _, err := h.forkOn(w, w, "t/", "x/")
				if !errors.Is(err, errUnanswered) || !errors.Is(err, errCut) || !strings.Contains(err.Error(), c.key) {
					t.Errorf("the fork answered %v", err)
				}
				sends := w.sent(c.op, c.key)
				if took := sends[len(sends)-1].at.Sub(sends[0].at); took < time.Minute || took > time.Minute+time.Second {
					t.Errorf("the read was sent for %v, %d times", took, len(sends))
				}
				if warned := len(logged.aboveInfo()); warned < len(sends) {
					t.Errorf("%d reads failed and %d lines were logged", len(sends), warned)
				}
			})
		})
	}
}

func TestAForksReadThatIsNotAnsweredEndsAfterFiveMinutes(t *testing.T) {
	for _, c := range forkReads {
		for _, mixed := range []bool{false, true} {
			t.Run(fmt.Sprint(c.op, " ", c.key, ", errors between the cuts ", mixed), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					h.source()
					w := &wire{Journal: h.mem, t: t}
					defer w.openAll()
					for range 100 {
						if mixed {
							w.on(c.op, c.key, hold)
							w.on(c.op, c.key, fail)
						}
					}
					w.on(c.op, c.key, hold, every)
					_, _, err := h.forkOn(w, w, "t/", "x/")
					if !errors.Is(err, errUnanswered) {
						t.Errorf("the fork answered %v", err)
					}
					sends := w.sent(c.op, c.key)
					if took := sends[len(sends)-1].at.Add(sends[len(sends)-1].limit).Sub(sends[0].at); took < 298*time.Second || took > 301*time.Second {
						t.Errorf("the read was sent for %v, %d times", took, len(sends))
					}
					if got := w.limits(c.op, c.key); !mixed && !slices.Equal(got[:len(c.limits)], c.limits) {
						t.Errorf("the read was sent with %v, want %v first", got, c.limits)
					}
				})
			})
		}
	}
}

func TestAnOutageThatEndsWithinAForksPatienceEndsNoFork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		w := &wire{Journal: h.mem, t: t}
		for _, c := range forkReads {
			if c.errors > 0 {
				w.on(c.op, c.key, fail, every)
			}
		}
		go func() {
			time.Sleep(50 * time.Second)
			w.heal()
		}()
		_, _, err := h.forkOn(w, w, "t/", "x/")
		h.must(err)
	})
}

func TestAReadOfAForksWindowThatWaitsForTheOnesBeforeItIsNotOutOfTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		for rev := int64(2); rev <= 130; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
		}
		began := time.Now()
		f, _, err := h.forkOn(slowLog{&wire{Journal: h.mem, t: t}}, &wire{Journal: h.mem, t: t}, "t/", "x/")
		if err != nil || f.Revision != 130 || time.Since(began) < 10*time.Minute {
			t.Errorf("the fork over a slow link answered %v, %v after %v", f, err, time.Since(began))
		}
	})
}

type slowLog struct{ journal.Journal }

func (s slowLog) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	select {
	case <-time.After(5 * time.Second):
		return s.Journal.Read(ctx, log, index)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestAForkPassesOverACheckpointItCannotReadAndEndsAfterOnePass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		newest, older := key("t/", "checkpoint", 3), key("t/", "checkpoint", 2)
		w := &wire{Journal: h.mem, t: t}
		w.on("get", newest, fail, every)
		began := time.Now()
		_, state, err := h.forkOn(w, w, "t/", "x/")
		if took := time.Since(began); err != nil || state.restored != 2 || !slices.Equal(state.replayed, []int64{3, 4, 5}) || took < 10*time.Second || took > 12*time.Second {
			t.Errorf("after %v the fork answered %v and holds %s, want checkpoint 2 and what follows after ten seconds", took, err, state)
		}

		w.on("get", older, fail, every)
		began = time.Now()
		_, state, err = h.forkOn(w, w, "t/", "y/")
		if took := time.Since(began); !errors.Is(err, errUnread) || !strings.Contains(err.Error(), newest) || !strings.Contains(err.Error(), older) || state.restores > 0 || took > 23*time.Second {
			t.Errorf("after %v the fork whose source's checkpoints cannot be read answered %v and holds %s", took, err, state)
		}
	})
}

func TestAForkOfASourceWhoseNewestCheckpointIsDamagedTakesTheOneBeforeIt(t *testing.T) {
	for _, c := range []struct {
		name   string
		damage func(h *harness, header string, parts []string)
	}{
		{"its header object damaged", func(h *harness, header string, _ []string) {
			damage(h, header, flip(func(n int) int { return n / 2 }))
		}},
		{"a byte of a part changed", func(h *harness, _ string, parts []string) {
			damage(h, parts[len(parts)-1], flip(func(n int) int { return n / 2 }))
		}},
		{"a part gone", func(h *harness, _ string, parts []string) {
			h.must(h.mem.Delete(h.ctx, parts[len(parts)-1]))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				twoCheckpoints(h)
				header, parts := objectsOf(h, "t/", 3)
				if len(parts) < 2 {
					t.Fatalf("the newest checkpoint has the parts %v", parts)
				}
				c.damage(h, header, parts)
				if f, state := h.fork("t/", "x/"); f.Revision != 4 || state.restored != 2 || !slices.Equal(state.replayed, []int64{3, 4}) {
					t.Errorf("the fork is %+v and holds %s, want checkpoint 2, then 3 and 4 replayed", *f, state)
				}
			})
		})
	}
}

func TestAnUnknownFormatEndsTheFork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		twoCheckpoints(h)
		damage(h, key("t/", "checkpoint", 3), recount(t, func(c *kitvapb.CheckpointHeader) { c.Format = 2 }))
		f, _, err := h.forkOn(&wire{Journal: h.mem, t: t}, &wire{Journal: h.mem, t: t}, "t/", "x/")
		if left := besidesTheProbe(holds(h, "x/")); !errors.Is(err, errFormat) || len(left) > 0 {
			t.Errorf("the fork answered %v, %v and left %v, want the unknown format and nothing written", f, err, left)
		}
	})
}

func TestASourceThatCollectsDuringTheLoadIsForkedAllTheSame(t *testing.T) {
	for _, c := range []struct {
		name, op, key string
		newest        int64
		skip          int
	}{
		{"its only checkpoint is taken away under the load", "get", key("t/", "checkpoint", 2), 2, 0},
		{"both its checkpoints are taken away under the load", "get", key("t/", "checkpoint", 3), 3, 0},
		{"the log is trimmed under the load", "read", key("t/", "log", 4), 3, 0},
		{"the log is trimmed behind the load", "get", "t/lock", 3, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := writer(h)
				for rev := int64(2); rev <= 5; rev++ {
					h.must(a.Append(h.ctx, txn(rev)))
					if rev <= c.newest {
						h.checkpoint(a, rev)
					}
				}
				w := &wire{Journal: h.mem, t: t}
				w.on(c.op, c.key, hold, func(p *plan) { p.skip = c.skip }, meanwhile(func() {
					for rev := int64(6); rev <= 8; rev++ {
						h.must(a.Append(h.ctx, txn(rev)))
						h.checkpoint(a, rev)
					}
				})).open()
				f, state, err := h.forkOn(w, w, "t/", "x/")
				h.must(err)
				if floor := h.mem.LockOf("t/").Floor; floor != 7 || f.Index != 8 || f.Revision != 8 || state.restored != 8 {
					t.Errorf("the fork of a source whose floor rose to %d is %+v and holds %s", floor, *f, state)
				}
			})
		})
	}
}

func TestAForkWhoseSourceCollectsFasterThanItReadsEndsAfterFourStartsMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		rev := int64(3)
		w := &wire{Journal: h.mem, t: t}
		w.on("list", "t/checkpoint/", hold, every, meanwhile(func() {
			w.on("get", "t/lock", hold, meanwhile(func() {
				for range 2 {
					h.must(a.Append(h.ctx, txn(rev)))
					h.checkpoint(a, rev)
					rev++
				}
			})).open()
		})).open()
		_, _, err := h.forkOn(w, w, "t/", "x/")
		if passes := len(w.sent("list", "t/checkpoint/")); !errors.Is(err, errOvertaken) || passes != 5 || !strings.Contains(err.Error(), runAgain) {
			t.Errorf("after %d passes the fork answered %v, want it to give up after five", passes, err)
		}
	})
}

func TestAForkWhoseSourceIsDeletedDuringTheLoadFailsWhateverStandsThereNow(t *testing.T) {
	marked, err := protojson.Marshal(&kitvapb.Lock{Holder: "another", Term: 1, Unfinished: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, says string
		then       func(h *harness)
	}{
		{"deleted", "has no lock", func(*harness) {}},
		{"deleted and forked into", "has not finished", func(h *harness) {
			_, err := h.mem.Create(h.ctx, "t/lock", marked)
			h.must(err)
		}},
		{"deleted and served anew", "another log's now", func(h *harness) { h.serveAt("t/") }},
		{"deleted and served anew by two nodes in a row", "another log's now", func(h *harness) {
			for range 2 {
				l, _ := h.serveAt("t/")
				l.Release(h.ctx)
			}
		}},
		{"deleted and another cluster forked there", "another log's now", func(h *harness) { h.fork("g/", "t/") }},
	} {
		for terms := 1; terms <= 2; terms++ {
			t.Run(fmt.Sprintf("%s, its log in term %d", c.name, terms), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					h.source()
					if terms == 2 {
						l, _ := h.serveAt("t/")
						l.Release(h.ctx)
					}
					other, _ := h.serveAt("g/")
					h.must(other.Append(h.ctx, txn(2)))
					other.Release(h.ctx)
					w := &wire{Journal: h.mem, t: t}
					w.on("read", key("t/", "log", 5), hold, meanwhile(func() {
						h.must(h.mem.Trim(h.ctx, "t/", h.mem.Indexes("t/")...))
						h.mem.Excuse("t/log/")
						keys, _ := h.mem.List(h.ctx, "t/")
						h.must(h.mem.Delete(h.ctx, keys...))
						c.then(h)
					})).open()
					f, _, err := h.forkOn(w, w, "t/", "x/")
					if err == nil || !strings.Contains(err.Error(), c.says) || !strings.Contains(err.Error(), runAgain) {
						t.Errorf("the fork answered %v, %v", f, err)
					}
					if left := besidesTheProbe(holds(h, "x/")); len(left) > 0 {
						t.Errorf("the fork of a source that is gone left %v", left)
					}
				})
			})
		}
	}
}

func TestAForkWhoseSourceIsDeletedDuringItsSecondPassFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		h.must(a.Append(h.ctx, txn(2)))
		h.must(a.Append(h.ctx, txn(3)))
		w := &wire{Journal: h.mem, t: t}
		w.on("read", key("t/", "log", 3), hold, meanwhile(func() {
			for rev := int64(4); rev <= 6; rev++ {
				h.must(a.Append(h.ctx, txn(rev)))
				h.checkpoint(a, rev)
			}
			h.must(a.Append(h.ctx, txn(7)))
			h.must(a.Append(h.ctx, txn(8)))
			a.Release(h.ctx)
			w.on("read", key("t/", "log", 7), hold, meanwhile(func() {
				h.must(h.mem.Trim(h.ctx, "t/", h.mem.Indexes("t/")...))
				h.mem.Excuse("t/log/")
				keys, _ := h.mem.List(h.ctx, "t/")
				h.must(h.mem.Delete(h.ctx, keys...))
				for range 2 {
					l, _ := h.serveAt("t/")
					l.Release(h.ctx)
				}
			})).open()
		})).open()
		f, state, err := h.forkOn(w, w, "t/", "x/")
		if err == nil || !strings.Contains(err.Error(), "another log's now") {
			t.Errorf("the fork answered %+v, %v and holds %s, where its source had acknowledged revision 8", f, err, state)
		}
	})
}

func TestAForkRestoresOnceMoreAtARefusedEntryAndThenFails(t *testing.T) {
	for _, mended := range []bool{true, false} {
		t.Run(fmt.Sprint("mended ", mended), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				h.source()
				w := &wire{Journal: h.mem, t: t}
				p := w.on("read", key("t/", "log", 5), wrong, every)
				if mended {
					go func() {
						time.Sleep(15 * time.Second)
						w.heal()
					}()
				}
				_, state, err := h.forkOn(w, w, "t/", "x/")
				_ = p
				if mended && (err != nil || !state.has(5)) || !mended && !errors.Is(err, errEntry) {
					t.Errorf("the fork answered %v and holds %s", err, state)
				}
				if passes := len(w.sent("list", "t/checkpoint/")); passes != 2 {
					t.Errorf("the fork restored %d times, want twice", passes)
				}
			})
		})
	}
}

func TestAForkIntoAPrefixInUseIsRefusedAndWritesNothing(t *testing.T) {
	for _, c := range []struct {
		name, child, says string
		use               func(h *harness)
	}{
		{"a node served it", "x/", "holds a lock", func(h *harness) {
			x, _ := h.serveAt("x/")
			x.Release(h.ctx)
		}},
		{"its lock was deleted and its log is there", "x/", key("x/", "log", 1), func(h *harness) {
			x, _ := h.serveAt("x/")
			x.Release(h.ctx)
			h.must(h.mem.Delete(h.ctx, "x/lock"))
		}},
		{"its lock was deleted and its fork's checkpoint is there", "x/", key("x/", "checkpoint", 5), func(h *harness) {
			h.fork("t/", "x/")
			h.must(h.mem.Delete(h.ctx, "x/lock"))
		}},
		{"it is the source", "t/", "holds a lock", func(*harness) {}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				h.source()
				c.use(h)
				before := holds(h, "")
				w := &wire{Journal: h.mem, t: t}
				f, _, err := h.forkOn(w, w, "t/", c.child)
				if !errors.Is(err, errInUse) || !strings.Contains(err.Error(), c.says) || !strings.Contains(err.Error(), elsewhere) || strings.Contains(err.Error(), runAgain) {
					t.Errorf("the fork answered %v, %v", f, err)
				}
				for _, s := range w.sent("*", "*") {
					if !slices.Contains([]string{"get", "list", "read"}, s.op) {
						t.Errorf("the refused fork sent %s %s", s.op, s.key)
					}
				}
				if after := holds(h, ""); !maps.Equal(after, before) {
					t.Errorf("the refused fork changed what the journal holds")
				}
			})
		})
	}
}

func TestAForkOfWhatIsNoSourceIsRefusedAndWritesNothing(t *testing.T) {
	for _, c := range []struct {
		name, says string
		source     func(h *harness)
	}{
		{"no node served it", "has no lock", func(*harness) {}},
		{"a node took its lock and wrote nothing", "has no log", func(h *harness) {
			a, _ := h.open()
			h.must(a.Acquire(h.ctx, func() {}))
		}},
		{"its lock is no lock", "cannot be read as a lock", func(h *harness) {
			_, err := h.mem.Create(h.ctx, "t/lock", []byte("not a lock"))
			h.must(err)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				c.source(h)
				w := &wire{Journal: h.mem, t: t}
				began := time.Now()
				f, _, err := h.forkOn(w, w, "t/", "x/")
				if err == nil || !strings.Contains(err.Error(), c.says) || !strings.Contains(err.Error(), runAgain) || time.Since(began) > time.Second {
					t.Errorf("the fork answered %v, %v after %v", f, err, time.Since(began))
				}
				if left := besidesTheProbe(holds(h, "x/")); len(left) > 0 {
					t.Errorf("the refused fork left %v", left)
				}
			})
		})
	}
}

func TestAForkIntoTheEmptyPrefixServes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		h.fork("t/", "")
		if x, state := h.serveAt(""); state.restored != 5 || x.Loaded() != 6 {
			t.Errorf("the fork under the empty prefix serves %s at %d", state, x.Loaded())
		}
	})
}

type writing struct {
	journal.Journal

	mu       sync.Mutex
	inFlight int
	most     int
}

func (w *writing) Create(ctx context.Context, key string, data []byte) (string, error) {
	if !strings.Contains(key, "checkpoint/") {
		return w.Journal.Create(ctx, key, data)
	}
	w.mu.Lock()
	w.inFlight++
	w.most = max(w.most, w.inFlight)
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.inFlight--
		w.mu.Unlock()
	}()
	time.Sleep(2 * time.Second)
	return w.Journal.Create(ctx, key, data)
}

func TestAForkWritesManySmallPartsEightAtOnceAndANodeTwo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 64})
		h.must(a.Append(h.ctx, txn(2)))
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, randomKVs(200, 100, 9)))
		w := &writing{Journal: &wire{Journal: h.mem, t: t}}
		forked := make(chan error, 1)
		go func() {
			_, err := Fork(h.ctx, Config{Journal: w, Prefix: "t/", Log: h.log}, Config{Journal: w, Prefix: "x/", PartBytes: 64, Log: h.log}, &recorded{})
			forked <- err
		}()
		select {
		case err := <-forked:
			h.must(err)
		case <-time.After(time.Hour):
			t.Fatal("the fork of many small parts does not end")
		}
		if _, parts := objectsOf(h, "x/", 2); len(parts) < 100 || w.most != 8 {
			t.Errorf("the fork wrote %d parts, %d at once at most, want a hundred or more and eight", len(parts), w.most)
		}
		c, err := sim.ReadCheckpoint(h.ctx, h.mem, key("x/", "checkpoint", 2))
		if err != nil || !sameKVs(c.KVs, randomKVs(200, 100, 9)) {
			t.Errorf("the fork's checkpoint does not hold its source's keys: %v", err)
		}

		w.most = 0
		x, err := Open(h.ctx, Config{Journal: w, Prefix: "x/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, PartBytes: 64, Log: h.log})
		h.must(err)
		h.ledgers = append(h.ledgers, x)
		state := &recorded{}
		h.must(<-h.acquire(x, state))
		h.must(x.Begin(h.ctx, state))
		h.must(x.Checkpoint(h.ctx, x.Cut(), &kitvapb.CheckpointHeader{Revision: 3}, nil, randomKVs(200, 100, 9)))
		if w.most != 2 {
			t.Errorf("a node wrote %d parts at once at most, want two", w.most)
		}
	})
}

func TestAForkWhoseCheckpointCannotBeWrittenLeavesItsMarkAndNoPart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 64})
		h.must(a.Append(h.ctx, txn(2)))
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, randomKVs(20, 100, 9)))
		w := &wire{Journal: h.mem, t: t}
		for range sends {
			w.on("create", "x/checkpoint/*", fail, func(p *plan) { p.skip = 3 })
		}
		w.on("create", "x/checkpoint/*", fail, every, func(p *plan) { p.skip = 3 })
		_, err := Fork(h.ctx, Config{Journal: w, Prefix: "t/", Log: h.log}, Config{Journal: w, Prefix: "x/", PartBytes: 64, Log: h.log}, &recorded{})
		if err == nil || !strings.Contains(err.Error(), abandoned) || strings.Contains(err.Error(), "may be whole") {
			t.Errorf("the fork whose checkpoint cannot be written answered %v", err)
		}
		if lock, left := h.mem.LockOf("x/"), h.list("x/checkpoint/"); !lock.Unfinished || len(left) > 0 {
			t.Errorf("the fork left the lock %v and %v", lock, left)
		}
	})
}

type accepting struct{ journal.Journal }

func (a accepting) Create(ctx context.Context, key string, data []byte) (string, error) {
	if _, tag, err := a.Get(ctx, key); err == nil {
		return a.Replace(ctx, key, data, tag)
	}
	return a.Journal.Create(ctx, key, data)
}

func TestAForkIntoAJournalThatBreaksARuleFailsAndClaimsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.source()
		there := mem.New()
		_, state, err := h.forkOn(&wire{Journal: h.mem, t: t}, accepting{there}, "t/", "x/")
		if !errors.Is(err, ErrBrokenRule) || state.restores > 0 {
			t.Errorf("the fork answered %v and holds %s", err, state)
		}
		if left, _ := there.List(h.ctx, ""); len(left) > 0 {
			t.Errorf("the fork left %v", left)
		}
	})
}
