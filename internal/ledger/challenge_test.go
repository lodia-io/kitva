package ledger

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

type lockWrite struct {
	at   time.Time
	lock *kitvapb.Lock
}

type lockWrites struct {
	mu  sync.Mutex
	all []lockWrite
}

func (h *harness) recordLock() *lockWrites {
	w := &lockWrites{}
	h.mem.OnLanded(func(c mem.Call) {
		if (c.Op == "create" || c.Op == "replace") && c.Keys[0] == "t/lock" {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.all = append(w.all, lockWrite{time.Now(), h.mem.LockOf("t/")})
		}
	})
	return w
}

func (w *lockWrites) find(match func(*kitvapb.Lock) bool) []lockWrite {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(w.all), func(x lockWrite) bool { return !match(x.lock) })
}

func (w *lockWrites) challenges() []lockWrite {
	return w.find(func(l *kitvapb.Lock) bool { return l.Challenger != "" })
}

func (h *harness) standby(cfg Config) (*Ledger, *wire, chan error) {
	h.t.Helper()
	s, sw := h.openWith(cfg)
	return s, sw, h.acquire(s, &recorded{})
}

func TestAStandbyTakesAHeldLockOnceItsChallengeStoodForTheWholeValidity(t *testing.T) {
	for _, c := range []struct {
		name         string
		renew, reads time.Duration
		every, took  time.Duration
	}{
		{"at the defaults", 2 * time.Second, 0, 500 * time.Millisecond, 6 * time.Second},
		{"with a period of 100ms", 100 * time.Millisecond, 0, 50 * time.Millisecond, 6 * time.Second},
		{"with a period of 100ms and reads that take 100ms", 100 * time.Millisecond, 100 * time.Millisecond, 150 * time.Millisecond, 9 * time.Second},
		{"with reads that take 70ms", 2 * time.Second, 70 * time.Millisecond, 570 * time.Millisecond, 6070 * time.Millisecond},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := writerAtTheDefaults(h)
				a.Abandon()
				s, sw := h.openWith(Config{Prefix: "t/", TTL: 6 * time.Second, Renew: c.renew})
				sw.Journal = &slow{Journal: h.mem, reads: c.reads}
				sw.forget()
				taken := h.acquire(s, &recorded{})
				time.Sleep(c.reads)
				synctest.Wait()
				if lock := h.mem.LockOf("t/"); lock.Challenger != s.Sign().Holder || lock.Holder != a.Sign().Holder {
					t.Fatalf("once the standby read the lock it is %v, want it challenged", lock)
				}
				time.Sleep(c.reads)
				shown := time.Now()
				h.must(<-taken)
				if got := time.Since(shown); got != c.took {
					t.Errorf("the lock was taken %v after a read showed the challenge, want %v", got, c.took)
				}
				reads := after(sw.sent("get", "t/lock"), shown.Add(-c.reads))[1:]
				for i, at := range reads[:len(reads)-1] {
					if at != time.Duration(i)*c.every {
						t.Fatalf("the watch read the lock at %v, want every %v", reads, c.every)
					}
				}
				if got := h.mem.LockOf("t/"); got.Holder != s.Sign().Holder || got.Term != 2 || got.Challenger != "" || got.Released {
					t.Errorf("the lock taken is %v", got)
				}
			})
		})
	}
}

func TestAGapBetweenTwoReadsOfTheWatchCountsForOnePeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writerAtTheDefaults(h)
		a.Abandon()
		_, sw, taken := h.standby(defaults)
		began := time.Now()
		time.Sleep(time.Second)
		synctest.Wait()
		sw.on("get", "t/lock", hold)
		sw.on("get", "t/lock", hold)
		h.must(<-taken)
		if got := time.Since(began); got != 11500*time.Millisecond {
			t.Errorf("the lock was taken %v after its challenge, want 11.5s: 7.5s between two answers count for 2s", got)
		}
	})
}

func TestAVersionThatChangesStartsTheWatchAnew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		a.Abandon()
		h.challenge()
		_, sw, taken := h.standby(Config{Prefix: "t/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond})
		time.Sleep(525 * time.Millisecond)
		h.rewriteLock(func(lock *kitvapb.Lock) { lock.Challenger, lock.Seq = "", lock.Seq+1 })
		h.challenge()
		changed := time.Now()
		h.must(<-taken)
		if got := time.Since(changed); got != 625*time.Millisecond {
			t.Errorf("the lock was taken %v after its holder answered and was challenged again, want 625ms: 600ms from the read 25ms later", got)
		}
		if got := len(sw.sent("replace", "t/lock")); got != 1 {
			t.Errorf("the standby wrote the lock %d times, want its take alone, under the other node's challenge", got)
		}
	})
}

func TestAWatchCountsFromTheAnswerOfTheReadThatShowedTheChallenge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		s, sw := h.open()
		slow := sw.on("get", "t/lock", hold)
		taken := h.acquire(s, &recorded{})
		<-slow.reached
		time.Sleep(3 * a.Renew)
		synctest.Wait()
		aw.on("*", "t/lock", fail, every)
		h.challenge()
		slow.open()
		h.must(<-taken)
		if a.Valid() {
			t.Error("the standby holds the lock while the writer counts its own as valid")
		}
	})
}

func TestAStandbyChallengesAtItsStartThenAfterOneTwoAndFourValiditiesAndThenEveryFive(t *testing.T) {
	seconds := func(all ...int) (times []time.Duration) {
		for _, s := range all {
			times = append(times, time.Duration(s)*time.Second)
		}
		return times
	}
	for _, c := range []struct {
		name            string
		challenge       time.Duration
		first           []time.Duration
		every, from, to time.Duration
		idle            []time.Duration
	}{
		{"five validities by default", 0, seconds(0, 6, 18, 42, 72), 30 * time.Second, 45 * time.Second, 72 * time.Second, seconds(46, 48, 50, 52, 54, 56, 58, 60, 62, 64, 66, 68, 70)},
		{"as often as Challenge says", 8 * time.Second, seconds(0, 6, 14), 8 * time.Second, 17 * time.Second, 22 * time.Second, seconds(18, 20)},
		{"as often as a Challenge below the validity says", 4 * time.Second, seconds(0, 4), 4 * time.Second, 0, 0, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, aw := writerAtTheDefaults(h)
				time.Sleep(300 * time.Millisecond)
				writes := h.recordLock()
				aw.forget()
				cfg := defaults
				cfg.Challenge = c.challenge
				s, sw, _ := h.standby(cfg)
				began := time.Now()
				time.Sleep(time.Hour - 5*time.Second)
				want := c.first
				for at := want[len(want)-1] + c.every; at < time.Since(began); at += c.every {
					want = append(want, at)
				}
				challenges := writes.challenges()
				var got []time.Duration
				for _, w := range challenges {
					got = append(got, w.at.Sub(began))
					if w.lock.Challenger != s.Sign().Holder {
						t.Errorf("a challenge by %s", w.lock.Challenger)
					}
				}
				if !slices.Equal(got, want) {
					t.Errorf("an hour saw %d challenges at %v, want %d at %v", len(got), got[:min(len(got), 8)], len(want), want[:8])
				}
				all := len(writes.find(func(*kitvapb.Lock) bool { return true }))
				if all != 2*len(challenges) || len(aw.sent("replace", "t/lock")) != len(challenges) {
					t.Errorf("%d challenges took %d writes of the lock, %d of them sent by its holder", len(challenges), all, len(aw.sent("replace", "t/lock")))
				}
				if isLost(a) || !a.Valid() {
					t.Errorf("the holder is fenced: %v, its lock valid: %v", isLost(a), a.Valid())
				}
				idle := func(calls []sent) []time.Duration {
					return slices.DeleteFunc(after(calls, began), func(at time.Duration) bool { return at < c.from || at >= c.to })
				}
				if locks, next := idle(sw.sent("get", "t/lock")), idle(sw.sent("read", key("t/", "log", 2))); !slices.Equal(locks, c.idle) || !slices.Equal(next, c.idle) {
					t.Errorf("between two challenges the standby read the lock at %v and the log's next index at %v, want both at %v", locks, next, c.idle)
				}
			})
		})
	}
}

func TestAHolderNewToAStandbyOrHeardByItStartsTheWaitForTheNextChallengeOver(t *testing.T) {
	for _, c := range []struct {
		name   string
		answer bool
		change func(*harness, *network)
	}{
		{"another holder", false, func(h *harness, _ *network) {
			h.rewriteLock(func(l *kitvapb.Lock) { l.Holder, l.Term, l.Awaited = "b", l.Term+1, false })
		}},
		{"one that answered a question", true, func(_ *harness, n *network) {
			n.answer(nil)
			time.Sleep(32 * time.Second)
			n.answer(noAnswer)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				n, writes := h.network(), h.recordLock()
				a, _ := h.writerAt("a:9090", n)
				time.Sleep(300 * time.Millisecond)
				n.answer(noAnswer)
				s, _ := h.at("s:9090", n)
				_ = h.acquire(s, &recorded{})
				time.Sleep(3*time.Minute + 100*time.Millisecond)
				if !c.answer {
					a.Abandon()
				}
				c.change(h, n)
				from := time.Now()
				for range 4 {
					time.Sleep(6 * time.Second)
					if h.mem.LockOf("t/").Challenger != "" && !c.answer {
						h.rewriteLock(func(l *kitvapb.Lock) { l.Challenger, l.Awaited, l.Seq = "", true, l.Seq+1 })
					}
				}
				at := slices.DeleteFunc(writes.challenges(), func(w lockWrite) bool { return w.at.Before(from) })
				if len(at) < 2 {
					t.Fatalf("it challenged %d times in 24s", len(at))
				}
				if first, next := at[0].at.Sub(from), at[1].at.Sub(at[0].at); first > 2*time.Second || next < s.TTL || next > s.TTL+s.Renew {
					t.Errorf("it challenged %v later and again after %v, want at once and after %v", first, next, s.TTL)
				}
				h.mem.Excuse("t/lock")
			})
		})
	}
}

func TestAStandbyChallengesAHolderOrATermNewToItAtOnce(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*kitvapb.Lock)
	}{
		{"another holder", func(l *kitvapb.Lock) { l.Holder, l.Seq = "b", l.Seq+1 }},
		{"the same holder's next term", func(l *kitvapb.Lock) { l.Term, l.Seq = l.Term+1, l.Seq+1 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := writer(h)
				s, _, _ := h.standby(Config{Prefix: "t/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond})
				time.Sleep(450 * time.Millisecond)
				if lock := h.mem.LockOf("t/"); lock.Challenger != "" {
					t.Fatalf("the first challenge is not answered: %v", lock)
				}
				a.Abandon()
				h.rewriteLock(c.change)
				time.Sleep(s.Renew)
				synctest.Wait()
				if lock := h.mem.LockOf("t/"); lock.Challenger != s.Sign().Holder {
					t.Errorf("a period after the change the lock is %v, want it challenged", lock)
				}
				h.mem.Excuse("t/lock")
			})
		})
	}
}

func TestAChallengeCountsOnceItsHolderHasWrittenTheLockSinceAndTheLockIsAwaited(t *testing.T) {
	const renew, period = 100 * time.Millisecond, 600 * time.Millisecond
	meets := func(h *harness, sw *wire) {
		sw.on("replace", "t/lock", fail, answering(journal.ErrRefused), meanwhile(func() {
			h.rewriteLock(func(lock *kitvapb.Lock) { lock.Seq++ })
		}))
	}
	for _, c := range []struct {
		name string
		plan func(h *harness, sw *wire)
		want []time.Duration
	}{
		{"it lands", func(*harness, *wire) {}, []time.Duration{0, period}},
		{"it lands and its answer is lost", func(_ *harness, sw *wire) { sw.on("replace", "t/lock", lose).open() }, []time.Duration{0, period}},
		{"it fails", func(_ *harness, sw *wire) {
			sw.on("replace", "t/lock", fail)
			sw.on("replace", "t/lock", fail)
		}, []time.Duration{0, renew, 2 * renew, 2*renew + period}},
		{"it is cut", func(_ *harness, sw *wire) { sw.on("replace", "t/lock", hold) }, []time.Duration{0, 2 * time.Second, 2*time.Second + period}},
		{"the holder writes the lock before it lands", meets, []time.Duration{0, 0, period}},
		{"the holder writes an awaited lock before it lands", func(h *harness, sw *wire) {
			h.challenge()
			time.Sleep(renew)
			synctest.Wait()
			meets(h, sw)
		}, []time.Duration{0, period}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				_, _ = writer(h)
				time.Sleep(25 * time.Millisecond)
				s, sw := h.open()
				c.plan(h, sw)
				sw.forget()
				began := time.Now()
				_ = h.acquire(s, &recorded{})
				time.Sleep(c.want[len(c.want)-1] + 2*s.Renew)
				if got := after(sw.sent("replace", "t/lock"), began); !slices.Equal(got, c.want) {
					t.Errorf("it was sent at %v, want %v", got, c.want)
				}
			})
		})
	}
}

func TestATakeThatFailedWaitsAPollAndOneThatWasRefusedReadsAtOnce(t *testing.T) {
	for _, c := range []struct {
		name string
		opts []func(*plan)
		took time.Duration
	}{
		{"failed", nil, 100 * time.Millisecond},
		{"refused", []func(*plan){answering(journal.ErrRefused)}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				s, sw := h.open()
				sw.on("create", "t/lock", fail, c.opts...)
				sw.on("create", "t/lock", fail, c.opts...)
				began := time.Now()
				h.must(s.Acquire(h.ctx, func() {}))
				if got := time.Since(began); got != c.took {
					t.Errorf("the third take went out %v after the first, want %v", got, c.took)
				}
			})
		})
	}
}

func TestAChallengeOnATakeWhoseAnswerDidNotComeIsAnsweredBeforeTheTakeCounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		b, bw := h.open()
		bw.on("create", "t/lock", lose, meanwhile(func() {
			bw.on("replace", "t/lock", fail)
		})).open()
		taken := h.acquire(b, &recorded{})
		synctest.Wait()
		h.challenge()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		select {
		case err := <-taken:
			t.Fatalf("the take counts while the lock is %v: %v", h.mem.LockOf("t/"), err)
		default:
		}
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		h.must(<-taken)
		if lock := h.mem.LockOf("t/"); lock.Challenger != "" || lock.Holder != b.Sign().Holder || lock.Seq != 1 || !b.Valid() {
			t.Errorf("the lock is %v, and valid: %v", lock, b.Valid())
		}
		h.must(b.Begin(h.ctx, &recorded{}))
	})
}

func TestAnAnswerToAChallengeOnATakeThatFailedIsSentAgainATwelfthOfTheValidityLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		b, bw := h.openWith(defaults)
		bw.on("create", "t/lock", lose)
		bw.on("replace", "t/lock", fail)
		taken := h.acquire(b, &recorded{})
		time.Sleep(time.Second)
		h.challenge()
		h.must(<-taken)
		sends := bw.sent("replace", "t/lock")
		if len(sends) != 2 || sends[1].at.Sub(sends[0].at) != b.TTL/12 {
			t.Errorf("it was sent at %v, want twice and %v apart", after(sends, sends[0].at), b.TTL/12)
		}
	})
}

func TestATakeChallengedByAThirdNodeIsNeverValidOnceTheThirdTookIt(t *testing.T) {
	for _, c := range []struct {
		name string
		plan func(b *Ledger, bw *wire)
	}{
		{"it is found as the watch ends and no answer lands", func(b *Ledger, bw *wire) {
			bw.on("replace", "t/lock", lose, second, meanwhile(func() {
				bw.on("read", "t/log/*", late, meanwhile(func() { time.Sleep(b.TTL - b.TTL/12) })).open()
			})).open()
			bw.on("replace", "t/lock", fail, every)
		}},
		{"only the first answer lands", func(_ *Ledger, bw *wire) {
			bw.on("replace", "t/lock", lose, second).open()
			bw.on("replace", "t/lock", fail, second, every)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := writer(h)
				a.Abandon()
				b, bw := h.open()
				c.plan(b, bw)
				began := h.acquire(b, &recorded{})
				go func() {
					if err := <-began; err == nil {
						_ = b.Begin(h.ctx, &recorded{})
					}
				}()
				time.Sleep(b.TTL - time.Millisecond)
				third, _ := h.open()
				taken := h.acquire(third, &recorded{})
				for {
					select {
					case err := <-taken:
						h.must(err)
						if third.Term() != 3 {
							t.Errorf("the third node took the lock at term %d, want 3, after the second's take", third.Term())
						}
						if b.Valid() {
							t.Error("the second node counts its lock valid while the third holds it")
						}
						return
					case <-time.After(time.Millisecond):
					}
				}
			})
		})
	}
}

func TestAnAnswerNeverBringsBackTheTagOfBeforeItsChallenge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		h.challenge()
		time.Sleep(2 * a.Renew)
		_, before, err := h.mem.Get(h.ctx, "t/lock")
		h.must(err)
		h.challenge()
		time.Sleep(2 * a.Renew)
		_, answered, err := h.mem.Get(h.ctx, "t/lock")
		h.must(err)
		if answered == before || h.mem.LockOf("t/").Challenger != "" {
			t.Errorf("after the answer the lock is %v, with the tag it had before the challenge: %v", h.mem.LockOf("t/"), answered == before)
		}
	})
}

type stall struct {
	journal.Journal
	from  time.Time
	lasts time.Duration
	lands bool
}

func caught[T any](ctx context.Context, s *stall, call func() (T, error)) (none T, err error) {
	end := s.from.Add(s.lasts)
	if now := time.Now(); now.Before(s.from) || !now.Before(end) {
		return call()
	}
	landed := make(chan func() (T, error), 1)
	if s.lands {
		go func() {
			time.Sleep(time.Until(end))
			v, err := call()
			landed <- func() (T, error) { return v, err }
		}()
	}
	select {
	case answer := <-landed:
		return answer()
	case <-ctx.Done():
		return none, ctx.Err()
	}
}

func (s *stall) Get(ctx context.Context, key string) ([]byte, string, error) {
	type got struct {
		data []byte
		tag  string
	}
	g, err := caught(ctx, s, func() (got, error) {
		data, tag, err := s.Journal.Get(context.WithoutCancel(ctx), key)
		return got{data, tag}, err
	})
	return g.data, g.tag, err
}

func (s *stall) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	return caught(ctx, s, func() (string, error) { return s.Journal.Replace(context.WithoutCancel(ctx), key, data, tag) })
}

func (s *stall) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	return caught(ctx, s, func() ([]byte, error) { return s.Journal.Read(context.WithoutCancel(ctx), log, index) })
}

func TestAStallNeverHandsTheLockOver(t *testing.T) {
	for _, lasts := range []time.Duration{5 * time.Second, 8 * time.Second} {
		for _, lands := range []bool{true, false} {
			for _, beside := range []string{"nobody", "a standby", "a standby that asks"} {
				t.Run(fmt.Sprintf("of %v, its calls land late: %v, beside %s", lasts, lands, beside), func(t *testing.T) {
					for phase := time.Duration(0); phase < 10*time.Second; phase += 100 * time.Millisecond {
						synctest.Test(t, func(t *testing.T) {
							h := newHarness(t)
							defer h.close()
							from := time.Now().Add(15*time.Second + phase)
							n := h.network()
							a, aw := h.at("a:9090", n)
							aw.Journal = &stall{Journal: h.mem, from: from, lasts: lasts, lands: lands}
							h.must(a.Acquire(h.ctx, func() {}))
							h.must(a.Begin(h.ctx, &recorded{}))
							if beside != "nobody" {
								time.Sleep(300 * time.Millisecond)
								cfg := defaults
								if beside == "a standby that asks" {
									cfg.Ask = n.ask
								}
								s, sw := h.openWith(cfg)
								sw.Journal = aw.Journal
								_ = h.acquire(s, &recorded{})
							}
							time.Sleep(time.Minute)
							if lock := h.mem.LockOf("t/"); isLost(a) || !a.Valid() || lock.Holder != a.Sign().Holder || lock.Term != 1 {
								t.Errorf("after a stall %v into the run the lock is %v; its holder fenced: %v, valid: %v", from.Sub(time.Now().Add(-time.Minute)), lock, isLost(a), a.Valid())
							}
						})
					}
				})
			}
		}
	}
}

func TestADeadHoldersLockIsTakenAValidityAfterTheFirstChallengeThatFollows(t *testing.T) {
	for _, renew := range []time.Duration{2 * time.Second, 100 * time.Millisecond} {
		for _, standbys := range []int{1, 2} {
			t.Run(fmt.Sprintf("%d standbys, a period of %v", standbys, renew), func(t *testing.T) {
				for killed := 500 * time.Millisecond; killed < 75*time.Second; killed += 1300 * time.Millisecond {
					synctest.Test(t, func(t *testing.T) {
						h := newHarness(t)
						defer h.close()
						writes := h.recordLock()
						cfg := Config{Prefix: "t/", TTL: 6 * time.Second, Renew: renew}
						a, _ := h.openWith(cfg)
						h.must(a.Acquire(h.ctx, func() {}))
						h.must(a.Begin(h.ctx, &recorded{}))
						time.Sleep(50 * time.Millisecond)
						taken := make(chan error, standbys)
						for range standbys {
							s, _ := h.openWith(cfg)
							go func() { taken <- <-h.acquire(s, &recorded{}) }()
							time.Sleep(130 * time.Millisecond)
						}
						time.Sleep(killed)
						a.Abandon()
						at := time.Now()
						h.must(<-taken)
						stood := slices.DeleteFunc(writes.challenges(), func(w lockWrite) bool { return w.at.Add(6 * time.Second).Before(at) })
						if len(stood) == 0 {
							t.Fatalf("the lock of a holder killed after %v was taken under no challenge", killed)
						}
						first := stood[len(stood)-1].at
						within := 6*time.Second + time.Duration(standbys-1)*renew
						if took := time.Since(first); took > within || time.Since(at) > 38*time.Second {
							t.Errorf("the lock of a holder killed after %v was taken %v after the challenge that followed and %v after the kill", killed, took, time.Since(at))
						}
					})
				}
			})
		}
	}
}

func TestANodeNoHolderAnsweredWatchesAnAwaitedLockAPeriodAndAPollLonger(t *testing.T) {
	for _, c := range []struct {
		name              string
		awaited, answered bool
		want              time.Duration
	}{
		{"a lock nobody awaits", false, false, 6 * time.Second},
		{"an awaited lock", true, false, 8500 * time.Millisecond},
		{"an awaited lock whose holder answered it", true, true, 6 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := writerAtTheDefaults(h)
				if c.awaited {
					h.challenge()
					time.Sleep(a.Renew)
					synctest.Wait()
				}
				if !c.answered {
					a.Abandon()
				}
				writes := h.recordLock()
				_, _, taken := h.standby(defaults)
				if c.answered {
					time.Sleep(a.Renew)
					synctest.Wait()
					a.Abandon()
				}
				h.must(<-taken)
				challenges := writes.challenges()
				if got := time.Since(challenges[len(challenges)-1].at); got != c.want {
					t.Errorf("it took the lock %v after its challenge, want %v", got, c.want)
				}
			})
		})
	}
}

func TestAnAnswerOfAnotherHolderOrTermToAnotherNodeIsNone(t *testing.T) {
	for _, c := range []struct {
		name string
		next func(*kitvapb.Lock)
	}{
		{"another holder", func(l *kitvapb.Lock) { l.Holder = "b" }},
		{"the same holder's next term", func(l *kitvapb.Lock) { l.Term++ }},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := writerAtTheDefaults(h)
				a.Abandon()
				writes := h.recordLock()
				_, _, taken := h.standby(defaults)
				time.Sleep(time.Second)
				h.rewriteLock(func(l *kitvapb.Lock) {
					c.next(l)
					l.Seq, l.Challenger, l.Awaited = l.Seq+1, "", true
				})
				h.must(<-taken)
				challenges := writes.challenges()
				if got := time.Since(challenges[len(challenges)-1].at); len(challenges) != 2 || got != 8500*time.Millisecond {
					t.Errorf("it took the lock %v after challenge number %d, want 8.5s after its second, which nobody answered", got, len(challenges))
				}
				h.mem.Excuse("t/lock")
			})
		})
	}
}

func TestALockIsAwaitedFromAnAnsweredChallengeUntilTheNextTake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		awaited := func(when string, want bool) {
			t.Helper()
			if lock := h.mem.LockOf("t/"); lock.Awaited != want {
				t.Errorf("%s the lock is %v, want it awaited: %v", when, lock, want)
			}
		}
		awaited("before a challenge", false)
		h.challenge()
		awaited("under its first challenge", false)
		time.Sleep(a.Renew)
		synctest.Wait()
		awaited("after the answer", true)
		h.must(a.raise(h.ctx, a.done, 3))
		awaited("after a floor", true)
		a.Release(h.ctx)
		awaited("after its release", true)
		s, _ := h.open()
		h.must(s.Acquire(h.ctx, func() {}))
		awaited("after the next take", false)
	})
}

func TestAWriterThatCrashesOverAndOverLeavesTheLockToTheStandbyBesideIt(t *testing.T) {
	const trip = 30 * time.Millisecond
	lives := []time.Duration{3 * time.Second, 5 * time.Second, 10 * time.Second, 40 * time.Second}
	for _, c := range []struct {
		name           string
		again          func(crashes int) time.Duration
		lives          []time.Duration
		from, to, step time.Duration
		asks           bool
	}{
		{"started again after 100ms", func(int) time.Duration { return 100 * time.Millisecond }, lives, 0, 2 * time.Second, 400 * time.Millisecond, false},
		{"started again after 100ms beside a standby that asks it", func(int) time.Duration { return 100 * time.Millisecond }, lives, 0, 2 * time.Second, 400 * time.Millisecond, true},
		{"started again after twice as long each time", func(crashes int) time.Duration { return 50 * time.Millisecond << crashes }, lives, 0, 2 * time.Second, 400 * time.Millisecond, false},
		{"started again after 1s beside a standby that starts between two crashes", func(int) time.Duration { return time.Second }, lives[:1], 3905 * time.Millisecond, 4400 * time.Millisecond, 10 * time.Millisecond, false},
		{"started again after 1s beside a standby that starts between two crashes and asks it", func(int) time.Duration { return time.Second }, lives[:1], 3905 * time.Millisecond, 4400 * time.Millisecond, 10 * time.Millisecond, true},
	} {
		for _, life := range c.lives {
			t.Run(fmt.Sprintf("%s, each time %v after it serves", c.name, life), func(t *testing.T) {
				for phase := c.from; phase < c.to; phase += c.step {
					synctest.Test(t, func(t *testing.T) {
						h := newHarness(t)
						defer h.close()
						n := h.network()
						start := func(address string) (l *Ledger, serves chan struct{}, crash func()) {
							cfg := defaults
							if c.asks {
								cfg.Address, cfg.Ask = address, n.ask
							}
							l, w := h.openWith(cfg)
							w.Journal = &slow{Journal: h.mem, reads: trip, writes: trip}
							ctx, cancel := context.WithCancel(h.ctx)
							serves, ended := make(chan struct{}), make(chan struct{})
							go func() {
								defer close(ended)
								state := &recorded{}
								if l.Acquire(ctx, func() { _ = l.Load(ctx, state) }) == nil && l.Begin(ctx, state) == nil {
									n.reaches(address, l)
									close(serves)
								}
							}()
							return l, serves, func() {
								n.reaches(address, nil)
								cancel()
								<-ended
								l.Abandon()
							}
						}
						_, serves, crash := start("w:9090")
						<-serves
						var standby *Ledger
						took := make(chan struct{})
						go func() {
							time.Sleep(phase)
							l, serves, _ := start("s:9090")
							select {
							case <-serves:
								standby = l
								close(took)
							case <-h.ctx.Done():
							}
						}()
						for crashes := 1; ; crashes++ {
							time.Sleep(life)
							crash()
							time.Sleep(c.again(crashes))
							_, serves, crash = start("w:9090")
							select {
							case <-took:
							case <-serves:
								if crashes == 2 {
									t.Fatalf("with the standby started %v after the writer served, the writer serves again after its second crash", phase)
								}
								continue
							}
							break
						}
						for crashes := range 10 {
							time.Sleep(life)
							crash()
							time.Sleep(c.again(crashes + 1))
							_, _, crash = start("w:9090")
							if !standby.Valid() {
								t.Fatalf("the standby that took the lock serves no more: the lock is %v", h.mem.LockOf("t/"))
							}
						}
					})
				}
			})
		}
	}
}

func TestAStoreThatTakesThreeSecondsForAWriteLosesNobodysLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.openWith(defaults)
		aw.Journal = &slow{Journal: h.mem, writes: 3 * time.Second}
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		writes := h.recordLock()
		cfg := defaults
		for _, challenge := range []time.Duration{7 * time.Second, 11 * time.Second} {
			cfg.Challenge = challenge
			s, sw := h.openWith(cfg)
			sw.Journal = aw.Journal
			_ = h.acquire(s, &recorded{})
		}
		time.Sleep(time.Hour)
		if got := len(writes.challenges()); got < 100 {
			t.Errorf("an hour saw %d challenges", got)
		}
		if lock := h.mem.LockOf("t/"); isLost(a) || lock.Holder != a.Sign().Holder || lock.Term != 1 {
			t.Errorf("the lock is %v", lock)
		}
	})
}

func TestAWriterWhoseWritesOfTheLockLandUnansweredKeepsItValid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writerAtTheDefaults(h)
		aw.on("replace", "t/lock", lose, every)
		cfg := defaults
		cfg.Challenge = 7 * time.Second
		_, _, _ = h.standby(cfg)
		for range 10 * 60 * 10 {
			time.Sleep(100 * time.Millisecond)
			if !a.Valid() {
				t.Fatalf("the lock is not valid while it is %v", h.mem.LockOf("t/"))
			}
		}
		if seq := h.mem.LockOf("t/").Seq; isLost(a) || seq < 50 {
			t.Errorf("the writer answered %d challenges in ten minutes; it is fenced: %v", seq, isLost(a))
		}
	})
}

func TestALockIsValidFromTheSendOfTheCallThatMadeItThisNodes(t *testing.T) {
	const slowness = 300 * time.Millisecond
	for _, c := range []struct {
		name string
		op   string
		slow func(*slow)
		plan func(*wire)
	}{
		{"its take", "create", func(s *slow) { s.writes = slowness }, func(*wire) {}},
		{"the read that finds its take", "get", func(s *slow) { s.reads = slowness }, func(w *wire) { w.on("create", "t/lock", lose).open() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, aw := h.open()
				through := &slow{Journal: h.mem}
				c.slow(through)
				aw.Journal = through
				c.plan(aw)
				h.must(a.Acquire(h.ctx, func() {}))
				calls := aw.sent(c.op, "t/lock")
				if got := validUntil(a).Sub(calls[len(calls)-1].at); got != a.window() {
					t.Errorf("the lock is valid until %v after the call was sent, want %v", got, a.window())
				}
			})
		})
	}
}

func TestAReleasedLockIsTakenAnewByTheNodeThatReleasedIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		a.Release(h.ctx)
		h.must(a.Acquire(h.ctx, func() {}))
		if lock := h.mem.LockOf("t/"); lock.Released || lock.Term != 2 {
			t.Errorf("the lock is %v, want it held at term 2", lock)
		}
	})
}

func TestAStandbyBehindTheFloorOfAReleasedLockReadsItAgainATwelfthOfTheValidityLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		s, sw := h.open()
		state := &recorded{}
		h.must(s.Load(h.ctx, state))
		for rev := int64(2); rev <= 6; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
			if rev == 4 || rev == 5 {
				h.checkpoint(a, rev)
			}
		}
		a.Release(h.ctx)
		sw.forget()
		h.must(<-h.acquire(s, state))
		reads := sw.sent("get", "t/lock")
		if len(reads) != 2 || reads[1].at.Sub(reads[0].at) != s.TTL/12 {
			t.Errorf("it read the lock %v, want a second time %v after the first", after(reads, reads[0].at), s.TTL/12)
		}
	})
}
