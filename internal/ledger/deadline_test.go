package ledger

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"

	"go.kitva.io/kitva/internal/kitvapb"
)

func seconds(s ...float64) []time.Duration {
	out := make([]time.Duration, len(s))
	for i, s := range s {
		out[i] = time.Duration(s * float64(time.Second))
	}
	return out
}

func writer(h *harness) (*Ledger, *wire) {
	a, aw := h.open()
	h.must(a.Acquire(h.ctx, func() {}))
	h.must(a.Begin(h.ctx, &recorded{}))
	return a, aw
}

var calls = []struct {
	name, op, key string
	limits        []time.Duration
	once          bool
	stage         func(h *harness) (*wire, func(context.Context) error)
}{
	{"an append", "append", key("t/", "log", 2), seconds(2, 4, 8, 8, 8), false, func(h *harness) (*wire, func(context.Context) error) {
		a, aw := writer(h)
		return aw, func(ctx context.Context) error { return a.Append(ctx, txn(2)) }
	}},
	{"an append of 3 MiB", "append", key("t/", "log", 2), seconds(5, 10, 20, 20, 20), false, func(h *harness) (*wire, func(context.Context) error) {
		a, aw := writer(h)
		return aw, func(ctx context.Context) error { return a.Append(ctx, putOf(3<<20)) }
	}},
	{"the read that settles an append", "read", key("t/", "log", 2), seconds(2, 4, 8, 8, 8), false, func(h *harness) (*wire, func(context.Context) error) {
		a, aw := writer(h)
		aw.on("append", key("t/", "log", 2), lose).open()
		return aw, func(ctx context.Context) error { return a.Append(ctx, txn(2)) }
	}},
	{"the read that settles an append of 3 MiB", "read", key("t/", "log", 2), seconds(5, 10, 20, 20, 20), false, func(h *harness) (*wire, func(context.Context) error) {
		a, aw := writer(h)
		aw.on("append", key("t/", "log", 2), lose).open()
		return aw, func(ctx context.Context) error { return a.Append(ctx, putOf(3<<20)) }
	}},
	{"a standby's read of the lock", "get", "t/lock", seconds(2, 4, 8, 8, 8), false, func(h *harness) (*wire, func(context.Context) error) {
		b, bw := h.open()
		return bw, func(ctx context.Context) error { return b.Acquire(ctx, func() {}) }
	}},
	{"the take", "create", "t/lock", seconds(2, 4, 8, 8, 8), false, func(h *harness) (*wire, func(context.Context) error) {
		b, bw := h.open()
		return bw, func(ctx context.Context) error { return b.Acquire(ctx, func() {}) }
	}},
	{"the root", "get", "t/root", seconds(2, 4, 8, 16, 32, 60, 60), false, func(h *harness) (*wire, func(context.Context) error) {
		w := &wire{Journal: h.mem, t: h.t}
		h.wires = append(h.wires, w)
		return w, func(ctx context.Context) error {
			_, err := Open(ctx, Config{Journal: w, Prefix: "t/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: h.log})
			return err
		}
	}},
	{"a list as a node loads", "list", "t/checkpoint/", seconds(2, 4, 8, 16, 32, 60, 60), false, func(h *harness) (*wire, func(context.Context) error) {
		b, bw := h.open()
		return bw, func(ctx context.Context) error { return b.Load(ctx, &recorded{}) }
	}},
	{"a checkpoint's read", "get", key("t/", "checkpoint", 2), seconds(30, 60, 120, 240, 480), false, func(h *harness) (*wire, func(context.Context) error) {
		h.sourceUpToA()
		b, bw := h.open()
		return bw, func(ctx context.Context) error { return b.Load(ctx, &recorded{}) }
	}},
	{"a read of the log", "read", key("t/", "log", 1), seconds(2, 4, 8, 16, 32, 60, 60), false, func(h *harness) (*wire, func(context.Context) error) {
		b, bw := h.open()
		return bw, func(ctx context.Context) error { return b.Load(ctx, &recorded{}) }
	}},
	{"a collection's list of the checkpoints", "list", "t/checkpoint/", seconds(2, 4, 8, 16, 32, 60, 60), true, collecting},
	{"a collection's list of the pins", "list", "t/pins/", seconds(2, 4, 8, 16, 32, 60, 60), true, collecting},
	{"a pin's read", "get", "t/pins/x", seconds(2, 4, 8, 16, 32, 60, 60), true, collecting},
	{"a delete", "delete", key("t/", "checkpoint", 3), seconds(30, 60, 120, 240, 480), true, collecting},
	{"a trim", "trim", "t/*", seconds(30, 60, 120, 240, 480), true, func(h *harness) (*wire, func(context.Context) error) {
		a, aw := writer(h)
		h.must(a.Append(h.ctx, txn(2)))
		for rev := int64(3); rev <= 4; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
			h.must(a.Checkpoint(h.ctx, a.Loaded(), &kitvapb.CheckpointHeader{Revision: rev}, nil, 0, 0))
		}
		return aw, a.Collect
	}},
	{"a branch's delete of its pin", "delete", "t/pins/x", seconds(30, 60, 120, 240, 480), true, func(h *harness) (*wire, func(context.Context) error) {
		h.sourceUpToA()
		_, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)
		x, xw := h.branchWithACheckpoint()
		return xw, x.Collect
	}},
}

func collecting(h *harness) (*wire, func(context.Context) error) {
	a, aw := h.sourceWithAPin()
	return aw, a.Collect
}

func putOf(size int) []*kitvapb.Record {
	return []*kitvapb.Record{{Kind: &kitvapb.Record_Txn{Txn: &kitvapb.Txn{Revision: 2, Events: []*mvccpb.Event{{Kv: &mvccpb.KeyValue{Key: []byte("/k"), Value: make([]byte, size)}}}}}}}
}

func startOf(t *testing.T, c int, m mode, opts []func(*plan), f func(*testing.T, *harness, *wire, *plan, chan error, *logLines)) {
	t.Run(calls[c].name, func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			defer h.close()
			logged := &logLines{}
			h.log = slog.New(slog.NewTextHandler(logged, nil))
			w, call := calls[c].stage(h)
			p := w.on(calls[c].op, calls[c].key, m, append(opts, every)...)
			w.mu.Lock()
			w.calls = nil
			w.mu.Unlock()
			done := make(chan error, 1)
			go func() {
				done <- call(h.ctx)
				close(done)
			}()
			f(t, h, w, p, done, logged)
			w.openAll()
			w.mu.Lock()
			w.plans = nil
			w.mu.Unlock()
			h.cancel()
			for range done {
			}
		})
	})
}

func TestACallThatIsCutIsSentAgainWithTwiceAsLong(t *testing.T) {
	for i, c := range calls {
		startOf(t, i, hold, []func(*plan){answering(errCut)}, func(t *testing.T, _ *harness, w *wire, _ *plan, done chan error, logged *logLines) {
			var all time.Duration
			for _, limit := range c.limits {
				all += limit + time.Second
			}
			time.Sleep(all)
			if got := w.limits(c.op, c.key); len(got) < len(c.limits) || !slices.Equal(got[:len(c.limits)], c.limits) {
				t.Errorf("sent with %v, want %v first", got, c.limits)
			}
			sends := w.sent(c.op, c.key)
			for i := range max(len(sends), 1) - 1 {
				if sends[i+1].at.Before(sends[i].at.Add(sends[i].limit)) {
					t.Errorf("sent %v after a send that had %v", sends[i+1].at.Sub(sends[i].at), sends[i].limit)
				}
			}
			if got := len(logged.aboveInfo()); got < len(sends)-1 {
				t.Errorf("%d calls were cut and only %d lines above INFO were logged", len(sends)-1, got)
			}
			select {
			case err := <-done:
				t.Errorf("it ended with %v", err)
			default:
			}
		})
	}
}

func TestACallThatFailsWithoutBeingCutKeepsItsLimit(t *testing.T) {
	for i, c := range calls {
		startOf(t, i, fail, []func(*plan){answering(context.DeadlineExceeded), meanwhile(func() { time.Sleep(time.Millisecond) })}, func(t *testing.T, _ *harness, w *wire, _ *plan, done chan error, logged *logLines) {
			time.Sleep(3 * time.Second)
			got := w.limits(c.op, c.key)
			if c.once {
				if len(got) != 1 || got[0] != c.limits[0] {
					t.Errorf("sent with %v, want %v once", got, c.limits[0])
				}
				if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("the collection ended with %v", err)
				}
				return
			}
			if len(got) < 5 || slices.ContainsFunc(got, func(limit time.Duration) bool { return limit != c.limits[0] }) {
				t.Errorf("sent with %v, want %v each time", got, c.limits[0])
			}
			if len(logged.aboveInfo()) < len(got)-1 {
				t.Errorf("%d calls failed and only %d lines above INFO were logged", len(got), len(logged.aboveInfo()))
			}
		})
	}
}

func TestACallInFlightAtAStopInOrderIsNoFailure(t *testing.T) {
	for i := range calls {
		startOf(t, i, hold, nil, func(t *testing.T, h *harness, w *wire, p *plan, done chan error, logged *logLines) {
			<-p.reached
			before := len(logged.aboveInfo())
			time.Sleep(time.Second)
			w.on("*", "*", hold, every)
			h.cancel()
			for _, l := range h.ledgers {
				l.Abandon()
			}
			for range done {
			}
			synctest.Wait()
			if got := logged.aboveInfo(); len(got) > before {
				t.Errorf("logged %q", got[before:])
			}
		})
	}
}

func TestTheLimitOfACallThatWasCutIsItsOwn(t *testing.T) {
	for _, c := range []struct {
		name, op, key string
		want          []time.Duration
		run           func(h *harness) *wire
	}{
		{"appends", "append", "t/log/*", seconds(2, 2, 4, 2), func(h *harness) *wire {
			a, aw := writer(h)
			aw.on("append", key("t/", "log", 2), hold)
			h.must(a.Append(h.ctx, txn(2)))
			h.must(a.Append(h.ctx, txn(3)))
			return aw
		}},
		{"reads that settle an append", "read", "t/log/*", seconds(2, 2, 4, 2), func(h *harness) *wire {
			a, aw := writer(h)
			aw.on("append", key("t/", "log", 2), lose).open()
			aw.on("append", key("t/", "log", 3), lose).open()
			aw.on("read", key("t/", "log", 2), hold)
			h.must(a.Append(h.ctx, txn(2)))
			h.must(a.Append(h.ctx, txn(3)))
			return aw
		}},
		{"reads of the log", "read", "t/log/*", seconds(2, 4, 2), func(h *harness) *wire {
			h.sourceUpToA()
			b, bw := h.open()
			bw.on("read", key("t/", "log", 3), hold)
			h.must(b.Load(h.ctx, &recorded{}))
			h.must(b.Load(h.ctx, &recorded{}))
			return bw
		}},
		{"a standby's reads of the lock", "get", "t/lock", seconds(2, 4, 2), func(h *harness) *wire {
			h.sourceUpToA()
			b, bw := h.open()
			bw.on("get", "t/lock", hold)
			bw.on("replace", "t/lock", fail)
			h.must(b.Acquire(h.ctx, func() {}))
			return bw
		}},
		{"a standby's reads of an absent lock", "get", "t/lock", seconds(2, 4, 2), func(h *harness) *wire {
			b, bw := h.open()
			bw.on("get", "t/lock", hold)
			bw.on("create", "t/lock", fail)
			h.must(b.Acquire(h.ctx, func() {}))
			return bw
		}},
		{"takes of two versions of the lock", "replace", "t/lock", seconds(2, 4, 2), func(h *harness) *wire {
			h.sourceUpToA()
			b, bw := h.open()
			bw.on("replace", "t/lock", hold)
			bw.on("replace", "t/lock", hold, meanwhile(func() {
				c, _ := writer(h)
				c.Release(h.ctx)
			}))
			h.must(b.Acquire(h.ctx, func() {}))
			return bw
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				if got := c.run(h).limits(c.op, c.key); !slices.Equal(got, c.want) {
					t.Errorf("sent with %v, want %v", got, c.want)
				}
			})
		})
	}
}

func TestATakeWhoseAnswerDidNotComeIsSettledByTheReadThatFindsIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		b, bw := h.open()
		first := bw.on("create", "t/lock", hold)
		second := bw.on("create", "t/lock", hold)
		started := time.Now()
		go func() {
			time.Sleep(2500 * time.Millisecond)
			first.open()
			time.Sleep(500 * time.Millisecond)
			second.open()
		}()
		h.must(b.Acquire(h.ctx, func() {}))
		if took := time.Since(started); took != 3*time.Second {
			t.Errorf("the lock was taken after %v, want 3s, when the second take is refused", took)
		}
		if b.Term() != 1 || len(bw.sent("replace", "t/lock")) > 0 {
			t.Errorf("the lock was taken at term %d by %d takes more, want the first", b.Term(), len(bw.sent("replace", "t/lock")))
		}
		if b.Valid() {
			t.Error("the lock is valid before it was renewed, though nothing says when its take was sent")
		}
		h.must(b.Begin(h.ctx, &recorded{}))
		if !b.Valid() {
			t.Error("the lock is not valid once Begin renewed it")
		}
	})
}

func TestReadsOfTheLogThatWereCutAreSentAgainOneAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		for rev := int64(2); rev <= 40; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
		}
		b, bw := h.open()
		for n := uint64(16); n < 32; n++ {
			bw.on("read", key("t/", "log", n), hold)
		}
		bw.on("read", "t/log/*", hold, every, meanwhile(func() { time.Sleep(time.Second) })).open()
		state := &recorded{}
		h.must(b.Load(h.ctx, state))
		if !state.has(40) {
			t.Errorf("the load ended with %s", state)
		}
		sends := bw.sent("read", "t/log/*")[15:47]
		for i, s := range sends[:16] {
			if s.at != sends[0].at || s.limit != 2*time.Second {
				t.Errorf("%s was first sent %v after the first of its window with %v", s.key, s.at.Sub(sends[0].at), sends[i].limit)
			}
		}
		for i, s := range sends[16:] {
			at := 2*time.Second + 20*time.Millisecond + time.Duration(i)*time.Second
			if s.key != key("t/", "log", uint64(16+i)) || s.at.Sub(sends[0].at) != at || s.limit != 4*time.Second {
				t.Errorf("send %d after the cut was %s, %v after the first with %v, want segment %d alone, after %v with 4s", i, s.key, s.at.Sub(sends[0].at), s.limit, 16+i, at)
			}
		}
	})
}

func TestAReadOfTheLogThatFailedWithoutBeingCutWaitsForNoOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		h.sourceUpToA()
		b, bw := h.open()
		bw.on("read", key("t/", "log", 4), hold)
		bw.on("read", key("t/", "log", 5), fail)
		a, _ := writer(h)
		h.must(a.Append(h.ctx, txn(3)))
		h.must(a.Append(h.ctx, txn(4)))
		h.must(b.Load(h.ctx, &recorded{}))
		sends := bw.sent("read", key("t/", "log", 5))
		if len(sends) != 2 || sends[1].at.Sub(sends[0].at) != 20*time.Millisecond {
			t.Errorf("the read was sent %v, want again after 20ms", sends)
		}
	})
}

func TestACollectionWhoseCallIsCutOnceItsWriterEndedSendsNoMore(t *testing.T) {
	for op, key := range map[string]string{"list": "t/pins/", "delete": "t/checkpoint/*"} {
		for _, e := range ends {
			t.Run(e.how+" during a "+op, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					a, aw := h.sourceWithAPin()
					a.mu.Lock()
					stopped := a.done
					a.mu.Unlock()
					held := aw.on(op, key, hold, every)
					collected := make(chan error, 1)
					go func() { collected <- a.collect(h.ctx, stopped, h.list("t/checkpoint/")) }()
					<-held.reached
					e.end(a)
					select {
					case err := <-collected:
						if !errors.Is(err, e.want) {
							t.Errorf("the collection whose writer was %s answered %v, want %v", e.how, err, e.want)
						}
					case <-time.After(time.Hour):
						h.cancel()
						t.Errorf("the collection whose writer was %s ended an hour later, with its context: %v", e.how, <-collected)
					}
					if got := aw.sent(op, key); len(got) != 1 {
						t.Errorf("the collection whose writer was %s sent %v", e.how, got)
					}
				})
			})
		}
	}
}

func TestACheckpointThatWasCutGivesTheNextTwiceAsLongUntilOneLands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		for i, c := range []struct {
			mode mode
			size int
			want float64
		}{{hold, 0, 30}, {fail, 0, 60}, {hold, 5 << 20, 70}, {hold, 0, 120}, {-1, 0, 240}, {-1, 5 << 20, 35}, {fail, 0, 30}, {-1, 0, 30}} {
			h.must(a.Append(h.ctx, txn(int64(i+2))))
			at := a.Loaded()
			if c.mode >= 0 {
				aw.on("create", key("t/", "checkpoint", at), c.mode)
			}
			sent := time.Now()
			err := a.Checkpoint(h.ctx, at, &kitvapb.CheckpointHeader{Revision: int64(i + 2)}, []*mvccpb.KeyValue{{Key: []byte("/k"), Value: make([]byte, c.size)}}, 0, 0)
			if (err == nil) != (c.mode < 0) {
				t.Errorf("checkpoint %d answered %v", i, err)
			}
			if got := aw.limits("create", key("t/", "checkpoint", at)); !slices.Equal(got, seconds(c.want)) {
				t.Errorf("checkpoint %d was sent with %v, want %v s once", i, got, c.want)
			}
			if took := time.Since(sent); c.mode == hold && took != seconds(c.want)[0] {
				t.Errorf("checkpoint %d ended after %v, want %v s", i, took, c.want)
			}
		}
	})
}

func TestAReleaseGetsFiveSecondsAndIsSentOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		aw.on("replace", "t/lock", hold, every)
		before := len(aw.sent("replace", "t/lock"))
		started := time.Now()
		a.Release(context.Background())
		if took := time.Since(started); took != 5*time.Second {
			t.Errorf("a release that is never answered took %v, want 5s", took)
		}
		if got := aw.limits("replace", "t/lock")[before:]; !slices.Equal(got, seconds(5)) {
			t.Errorf("the release was sent with %v, want 5s once", got)
		}
	})
}

func TestTheRenewalsGetHalfTheValidityEachTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		_, aw := writer(h)
		aw.on("replace", "t/lock", hold, every)
		time.Sleep(2 * time.Second)
		got := aw.limits("replace", "t/lock")
		if len(got) < 5 || slices.ContainsFunc(got, func(limit time.Duration) bool { return limit != 300*time.Millisecond }) {
			t.Errorf("the renewals were sent with %v, want 300ms each", got)
		}
	})
}

func TestTheProbeSendsACallFourTimesAndWithTwiceAsLongAfterACut(t *testing.T) {
	for _, c := range []struct {
		mode   mode
		answer error
		want   []time.Duration
	}{
		{hold, errCut, seconds(2, 4, 8, 16)},
		{fail, context.DeadlineExceeded, seconds(2, 2, 2, 2)},
	} {
		for _, op := range []string{"create", "get", "replace", "list", "append", "read", "delete", "trim"} {
			t.Run(op+" answering "+c.answer.Error(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					w := &wire{Journal: h.mem, t: t}
					defer w.openAll()
					w.on(op, "t/probe/*", c.mode, answering(c.answer), every)
					_, err := Open(h.ctx, Config{Journal: w, Prefix: "t/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: h.log})
					if !errors.Is(err, c.answer) {
						t.Errorf("Open answered %v, want %v", err, c.answer)
					}
					if got := w.limits(op, "t/probe/*"); len(got) < 4 || !slices.Equal(got[:4], c.want) || slices.Contains(got[4:], c.want[3]) {
						t.Errorf("sent with %v, want %v and what the probe removes at its end", got, c.want)
					}
				})
			})
		}
	}
}

func TestEachCallOfAForkGetsHalfAMinuteAndIsSentOnce(t *testing.T) {
	for _, c := range []struct{ op, key string }{
		{"list", "t/checkpoint/"}, {"read", key("t/", "log", 4)}, {"read", key("t/", "log", 8)}, {"get", "x/lock"}, {"create", "t/pins/x"}, {"get", "t/lock"}, {"create", "x/root"},
	} {
		t.Run(c.op+" "+c.key, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := writer(h)
				h.must(a.Append(h.ctx, txn(2)))
				h.checkpoint(a, 2, 2)
				for rev := int64(3); rev <= 6; rev++ {
					h.must(a.Append(h.ctx, txn(rev)))
				}
				w := &wire{Journal: h.mem, t: t}
				defer w.openAll()
				w.on(c.op, c.key, hold, every)
				started := time.Now()
				root, err := Fork(h.ctx, w, "t/", "x/")
				if took := time.Since(started); err == nil || took != 30*time.Second {
					t.Errorf("Fork answered %v, %v after %v, want an error after 30s", root, err, took)
				}
				if got := w.limits(c.op, c.key); !slices.Equal(got, seconds(30)) {
					t.Errorf("sent with %v, want 30s once", got)
				}
				if got := w.limits("*", "*"); slices.ContainsFunc(got, func(limit time.Duration) bool { return limit != 30*time.Second }) {
					t.Errorf("the fork's calls were sent with %v, want 30s each", got)
				}
			})
		})
	}
}
