package ledger

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

var errSilent = errors.New("no writer answers there")

func noAnswer(context.Context, Sign) (Sign, error) { return Sign{}, errSilent }

func hangs(ctx context.Context, _ Sign) (Sign, error) {
	<-ctx.Done()
	return Sign{}, ctx.Err()
}

type question struct {
	at    time.Time
	limit time.Duration
}

type network struct {
	mu      sync.Mutex
	nodes   map[string]*Ledger
	instead func(context.Context, Sign) (Sign, error)
	asked   []question
}

func (n *network) ask(ctx context.Context, address string) (Sign, error) {
	ends, _ := ctx.Deadline()
	n.mu.Lock()
	n.asked = append(n.asked, question{time.Now(), time.Until(ends)})
	l, instead := n.nodes[address], n.instead
	n.mu.Unlock()
	switch {
	case instead != nil:
		return instead(ctx, l.Sign())
	case l == nil || !l.Valid() || l.Stuck():
		return Sign{}, errSilent
	}
	return l.Sign(), nil
}

func (n *network) answer(instead func(context.Context, Sign) (Sign, error)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.instead = instead
}

func (n *network) reaches(address string, l *Ledger) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[address] = l
}

func (n *network) questions(from time.Time) []question {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(n.asked), func(q question) bool { return q.at.Before(from) })
}

func (h *harness) network() *network { return &network{nodes: map[string]*Ledger{}} }

func (h *harness) at(address string, n *network) (*Ledger, *wire) {
	h.t.Helper()
	cfg := defaults
	cfg.Address, cfg.Ask = address, n.ask
	l, w := h.openWith(cfg)
	n.reaches(address, l)
	return l, w
}

func (h *harness) writerAt(address string, n *network) (*Ledger, *wire) {
	h.t.Helper()
	a, aw := h.at(address, n)
	h.must(a.Acquire(h.ctx, func() {}))
	h.must(a.Begin(h.ctx, &recorded{}))
	return a, aw
}

type answeredStandby struct {
	*Ledger
	wire  *wire
	state *recorded
	taken chan error
}

func (h *harness) answeredStandby(n *network) *answeredStandby {
	h.t.Helper()
	time.Sleep(30 * time.Millisecond)
	s := &answeredStandby{state: &recorded{}}
	s.Ledger, s.wire = h.at("s:9090", n)
	s.taken = h.acquire(s.Ledger, s.state)
	began := time.Now()
	time.Sleep(s.Renew + 2*s.TTL/12)
	synctest.Wait()
	if got := len(n.questions(began)); got == 0 || h.mem.LockOf("t/").Challenger != "" {
		h.t.Fatalf("the holder was asked %d times, and the lock is %v", got, h.mem.LockOf("t/"))
	}
	s.wire.forget()
	return s
}

func (s *answeredStandby) takes() error {
	select {
	case err := <-s.taken:
		return err
	case <-time.After(5 * time.Minute):
		return errors.New("the standby has not taken the lock in five minutes")
	}
}

func names(calls []sent) []string {
	var all []string
	for _, c := range calls {
		all = append(all, c.op+":"+c.key)
	}
	return all
}

func TestAStandbyThatIsAnsweredSendsTheJournalNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n, writes := h.network(), h.recordLock()
		a, aw := h.writerAt("a:9090", n)
		time.Sleep(300 * time.Millisecond)
		s := h.answeredStandby(n)
		if got := writes.challenges(); len(got) != 1 || !h.mem.LockOf("t/").Awaited {
			t.Errorf("a holder it has not seen before saw %d challenges, and the lock is %v", len(got), h.mem.LockOf("t/"))
		}
		aw.forget()
		seq, began := h.mem.LockOf("t/").Seq, time.Now()
		time.Sleep(time.Hour)
		if got := names(s.wire.sent("*", "*")); len(got) != 0 {
			t.Errorf("a standby that was answered sent the journal %d calls in an hour, the first %s", len(got), got[0])
		}
		if all, reads := len(aw.sent("*", "*")), len(aw.sent("get", "t/lock")); all != 1800 || reads != 1800 {
			t.Errorf("the writer beside it sent %d calls in an hour, %d of them reads of the lock", all, reads)
		}
		if got := h.mem.LockOf("t/"); got.Seq != seq || !a.Valid() {
			t.Errorf("the lock went from seq %d to %v, and is valid: %v", seq, got, a.Valid())
		}
		questions := n.questions(began)
		if got := len(questions); got < 7199 || got > 7201 {
			t.Errorf("the holder was asked %d times in an hour, want every 500ms", got)
		}
		for _, q := range questions {
			if q.limit != 500*time.Millisecond {
				t.Fatalf("a question had %v for its answer, want 500ms", q.limit)
			}
		}
	})
}

func TestAStandbyThatIsAnsweredReadsTheLockAfterAPassOverALogThatHasGrownUntilAReadSucceeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n := h.network()
		a, _ := h.writerAt("a:9090", n)
		s := h.answeredStandby(n)
		s.wire.on("get", "t/lock", fail)
		s.wire.on("get", "t/lock", fail)
		h.must(a.Append(h.ctx, txn(2)))
		time.Sleep(time.Minute)
		second, third, lock := "read:"+key("t/", "log", 2), "read:"+key("t/", "log", 3), "get:t/lock"
		got := names(s.wire.sent("*", "*"))
		if len(got) > 3 {
			slices.Sort(got[1:3])
		}
		if want := []string{second, third, "read:" + key("t/", "log", 4), lock, third, lock, third, lock}; !slices.Equal(got, want) {
			t.Errorf("once the log had grown by a segment it sent %v, want %v", got, want)
		}
		if !s.state.has(2) {
			t.Errorf("it holds %s", s.state)
		}
	})
}

func TestAStandbyThatIsAnsweredRestoresOnceAFloorPassedIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n := h.network()
		a, _ := h.writerAt("a:9090", n)
		s := h.answeredStandby(n)
		pass := s.wire.on("read", key("t/", "log", 2), hold)
		h.must(a.Append(h.ctx, txn(2)))
		time.Sleep(s.Renew + s.TTL/12)
		synctest.Wait()
		select {
		case <-pass.reached:
		default:
			t.Fatal("it does not read what the log has grown by")
		}
		for rev := int64(3); rev <= 6; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
			if rev == 4 || rev == 5 {
				h.checkpoint(a, rev)
			}
		}
		pass.open()
		time.Sleep(time.Second)
		synctest.Wait()
		if s.Loaded() != a.Loaded() || !s.state.has(6) {
			t.Errorf("a second after its pass below the floor it holds the log up to %d of %d: %s", s.Loaded(), a.Loaded(), s.state)
		}
		s.wire.forget()
		time.Sleep(time.Minute)
		if got := names(s.wire.sent("*", "*")); len(got) != 0 {
			t.Errorf("once it has restored it sent %v", got)
		}
		a.Abandon()
		h.must(s.takes())
		h.must(s.Begin(h.ctx, s.state))
		if !s.state.has(6) {
			t.Errorf("it serves %s", s.state)
		}
	})
}

func TestAStandbyThatMissesAWriterWhichReleasedALockAboveItsStateRestoresInBegin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n := h.network()
		a, _ := h.writerAt("a:9090", n)
		s := h.answeredStandby(n)
		time.Sleep(100 * time.Millisecond)
		for rev := int64(2); rev <= 6; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
			if rev == 4 || rev == 5 {
				h.checkpoint(a, rev)
			}
		}
		a.Release(h.ctx)
		h.must(s.takes())
		if got := names(s.wire.sent("read", "*")); len(got) != 0 {
			t.Errorf("it read the log before it took the lock: %v", got)
		}
		h.must(s.Begin(h.ctx, s.state))
		if !s.state.has(6) || s.state.restored != 5 {
			t.Errorf("it serves %s", s.state)
		}
	})
}

func TestASilentHolderIsChallengedAtOnceAndAskedAgainOnceItHasAnswered(t *testing.T) {
	for _, c := range []struct {
		name  string
		miss  func(context.Context, Sign) (Sign, error)
		after time.Duration
	}{
		{"no answer comes", noAnswer, 0},
		{"the question hangs", hangs, 500 * time.Millisecond},
		{"another node answers", func(_ context.Context, s Sign) (Sign, error) { s.Holder = "b"; return s, nil }, 0},
		{"another term answers", func(_ context.Context, s Sign) (Sign, error) { s.Term++; return s, nil }, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				n, writes := h.network(), h.recordLock()
				a, _ := h.writerAt("a:9090", n)
				s := h.answeredStandby(n)
				time.Sleep(time.Minute + 100*time.Millisecond)
				from := time.Now()
				n.answer(c.miss)
				for len(n.questions(from)) == 0 {
					time.Sleep(time.Millisecond)
				}
				missed := n.questions(from)[0].at
				time.Sleep(c.after + time.Millisecond)
				n.answer(nil)
				time.Sleep(time.Minute)
				all := writes.find(func(*kitvapb.Lock) bool { return true })
				i := slices.IndexFunc(all, func(w lockWrite) bool { return w.at.After(from) })
				if i < 0 || len(all) != i+2 || all[i].lock.Challenger != s.Sign().Holder || all[i].at.Sub(missed) != c.after {
					t.Fatalf("the writes of the lock after a miss at %v are %v, want its challenge %v later and the answer", missed, all[max(i, 0):], c.after)
				}
				shown := time.Duration(0)
				for _, r := range s.wire.sent("get", "t/lock") {
					if r.at.After(all[i+1].at) {
						shown = r.at.Sub(missed)
						break
					}
				}
				questions := n.questions(from)
				if len(questions) < 2 {
					t.Fatal("it asked no more")
				}
				if next := questions[1].at.Sub(missed); next != shown+500*time.Millisecond {
					t.Errorf("after a miss it asked again %v later, want 500ms after the read %v later that showed the answer to its challenge", next, shown)
				}
				if !a.Valid() || h.mem.LockOf("t/").Holder != a.Sign().Holder {
					t.Errorf("the lock is %v", h.mem.LockOf("t/"))
				}
			})
		})
	}
}

func TestALivingWriterWhoseSignFailsForAMinuteKeepsItsLockAtTwoWritesAChallenge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n, writes := h.network(), h.recordLock()
		a, _ := h.writerAt("a:9090", n)
		s := h.answeredStandby(n)
		time.Sleep(time.Minute + 100*time.Millisecond)
		from := time.Now()
		n.answer(noAnswer)
		for range 600 {
			time.Sleep(100 * time.Millisecond)
			if !a.Valid() {
				t.Fatalf("the lock is not valid while it is %v", h.mem.LockOf("t/"))
			}
		}
		n.answer(nil)
		during := len(n.questions(from))
		time.Sleep(time.Hour)
		all := writes.find(func(*kitvapb.Lock) bool { return true })
		all = slices.DeleteFunc(all, func(w lockWrite) bool { return w.at.Before(from) })
		challenges := slices.DeleteFunc(slices.Clone(all), func(w lockWrite) bool { return w.lock.Challenger == "" })
		waits := []time.Duration{s.TTL, 2 * s.TTL, 4 * s.TTL, s.Challenge}
		if len(challenges) != 1+len(waits) || len(all) != 2*len(challenges) {
			t.Fatalf("a minute with no answer took %d challenges and %d writes of the lock, want one at once and one after each of %v, each answered", len(challenges), len(all), waits)
		}
		for i, want := range waits {
			if got := challenges[i+1].at.Sub(challenges[i].at); got < want || got > want+s.Renew {
				t.Errorf("challenge %d came %v after the one before it, want %v and a period more at most", i+2, got, want)
			}
		}
		if during != 5 {
			t.Errorf("it asked %d times in that minute, want the question missed and one after each challenge answered in it", during)
		}
		if lock := h.mem.LockOf("t/"); lock.Holder != a.Sign().Holder || lock.Term != 1 {
			t.Errorf("the lock is %v", lock)
		}
	})
}

func TestAStandbyReadsTheLockEveryTwelfthOfTheValidityForOneValidityAfterAMiss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n := h.network()
		_, _ = h.writerAt("a:9090", n)
		s := h.answeredStandby(n)
		time.Sleep(time.Minute + 100*time.Millisecond)
		from := time.Now()
		n.answer(noAnswer)
		time.Sleep(20 * time.Second)
		missed := n.questions(from)[0].at
		reads := slices.Compact(after(s.wire.sent("get", "t/lock"), missed))
		var want []time.Duration
		for at := time.Duration(0); at <= 7*time.Second; at += 500 * time.Millisecond {
			want = append(want, at)
		}
		for at := 9 * time.Second; at < 18*time.Second; at += 2 * time.Second {
			want = append(want, at)
		}
		if len(reads) < len(want) || !slices.Equal(reads[:len(want)], want) {
			t.Errorf("after a miss it read the lock at %v, want %v", reads, want)
		}
	})
}

func TestAStandbyWithNoPathToTheHolderAsksItOnceAChallengeAndTheNextHolderAnew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n, writes := h.network(), h.recordLock()
		a, _ := h.writerAt("a:9090", n)
		time.Sleep(300 * time.Millisecond)
		n.answer(noAnswer)
		began := time.Now()
		s, sw := h.at("s:9090", n)
		_ = h.acquire(s, &recorded{})
		time.Sleep(time.Hour - time.Second)
		if got := len(writes.challenges()); got != 122 || len(n.questions(began)) != got {
			t.Errorf("an hour saw %d challenges and %d questions, want 122 of each", got, len(n.questions(began)))
		}
		if got := len(sw.sent("get", "t/lock")); got < 1800 || got > 2400 {
			t.Errorf("it read the lock %d times in an hour", got)
		}
		a.Release(h.ctx)
		b, _ := h.writerAt("b:9090", n)
		n.answer(nil)
		time.Sleep(10 * time.Second)
		sw.forget()
		time.Sleep(time.Minute)
		if got := names(sw.sent("*", "*")); len(got) != 0 || h.mem.LockOf("t/").Holder != b.Sign().Holder {
			t.Errorf("beside the next holder, which answers, it sent %v, and the lock is %v", got, h.mem.LockOf("t/"))
		}
	})
}

func TestAStandbyAsksNobodyWhereTheLockHasNoAddress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n, writes := h.network(), h.recordLock()
		_, _ = h.writerAt("", n)
		time.Sleep(300 * time.Millisecond)
		s, _ := h.at("s:9090", n)
		_ = h.acquire(s, &recorded{})
		time.Sleep(time.Hour - time.Second)
		if got := len(writes.challenges()); got != 122 || len(n.asked) != 0 {
			t.Errorf("an hour saw %d challenges and %d questions, want 122 and none", got, len(n.asked))
		}
	})
}

func TestAStandbyThatIsAnsweredChallengesNobodyWhileTheLogGrows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n := h.network()
		a, _ := h.writerAt("a:9090", n)
		s := h.answeredStandby(n)
		for rev := int64(2); rev <= 121; rev++ {
			time.Sleep(time.Second)
			h.must(a.Append(h.ctx, txn(rev)))
		}
		time.Sleep(time.Second)
		if writes, reads := len(s.wire.sent("replace", "*")), len(s.wire.sent("get", "t/lock")); writes != 0 || reads != 60 {
			t.Errorf("while the log grew every second for two minutes it wrote the lock %d times and read it %d times, want a read every 2s", writes, reads)
		}
	})
}

func TestAStandbyThatIsAnsweredFollowsABusyWriterWithNoMoreCallsThanOneThatCannotAsk(t *testing.T) {
	calls, locks, writes := map[bool]int{}, map[bool]int{}, map[bool]int{}
	for _, asks := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			defer h.close()
			n := h.network()
			a, _ := h.writerAt("a:9090", n)
			time.Sleep(300 * time.Millisecond)
			cfg := defaults
			if asks {
				cfg.Ask = n.ask
			}
			s, sw := h.openWith(cfg)
			_ = h.acquire(s, &recorded{})
			time.Sleep(3 * time.Minute)
			sw.forget()
			for rev := int64(2); rev <= 6001; rev++ {
				time.Sleep(100 * time.Millisecond)
				h.must(a.Append(h.ctx, txn(rev)))
			}
			calls[asks], locks[asks], writes[asks] = len(sw.sent("*", "*")), len(sw.sent("get", "t/lock")), len(sw.sent("replace", "*"))
			if behind := a.Loaded() - s.Loaded(); behind > 30 {
				t.Errorf("it is %d segments behind a writer that writes ten a second", behind)
			}
		})
	}
	if calls[true] > calls[false] || locks[true] > locks[false] || writes[true] != 0 {
		t.Errorf("in ten minutes one that is answered sent %d calls, %d of them reads of the lock and %d writes, and one that cannot ask %d and %d", calls[true], locks[true], writes[true], calls[false], locks[false])
	}
}

func TestAStandbyThatSawTheHolderAnswerAnotherAsksItAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n, writes := h.network(), h.recordLock()
		_, _ = h.writerAt("a:9090", n)
		_ = h.answeredStandby(n)
		time.Sleep(200 * time.Millisecond)
		_ = h.answeredStandby(n)
		time.Sleep(time.Minute + 100*time.Millisecond)
		from := time.Now()
		n.answer(noAnswer)
		time.Sleep(500 * time.Millisecond)
		n.answer(nil)
		missed := len(n.questions(from))
		time.Sleep(time.Hour)
		all := writes.find(func(*kitvapb.Lock) bool { return true })
		all = slices.DeleteFunc(all, func(w lockWrite) bool { return w.at.Before(from) })
		if missed != 2 || len(all) != 2 {
			t.Errorf("%d questions that two standbys missed at once took %d writes of the lock, want one challenge and its answer", missed, len(all))
		}
	})
}

func TestAStandbyThatHeardOneHolderChallengesTheNextWhereThatHasNoAddress(t *testing.T) {
	for _, c := range []struct {
		name string
		plan func(h *harness, s *answeredStandby)
	}{
		{"its first challenge of it is answered", func(*harness, *answeredStandby) {}},
		{"the answer to that challenge is lost", func(_ *harness, s *answeredStandby) { s.wire.on("replace", "t/lock", lose).open() }},
		{"that challenge had landed and is refused", func(h *harness, s *answeredStandby) {
			s.wire.on("replace", "t/lock", lose, meanwhile(func() {
				h.rewriteLock(func(lock *kitvapb.Lock) { lock.Challenger = s.Sign().Holder })
			}))
		}},
		{"another's lands before it", func(h *harness, s *answeredStandby) {
			s.wire.on("replace", "t/lock", lose, meanwhile(h.challenge))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				n, writes := h.network(), h.recordLock()
				a, _ := h.writerAt("a:9090", n)
				s := h.answeredStandby(n)
				time.Sleep(time.Minute + 250*time.Millisecond)
				c.plan(h, s)
				a.Release(h.ctx)
				d, _ := h.openWith(defaults)
				h.must(d.Acquire(h.ctx, func() {}))
				h.must(d.Begin(h.ctx, &recorded{}))
				time.Sleep(time.Minute)
				from := time.Now()
				time.Sleep(time.Hour)
				challenges := writes.challenges()
				if got := len(slices.DeleteFunc(challenges, func(w lockWrite) bool { return w.at.Before(from) })); got < 115 {
					t.Errorf("it challenged the holder it cannot ask %d times in an hour, want once every 30s", got)
				}
				d.Abandon()
				h.must(s.takes())
			})
		})
	}
}

func TestAHolderThatAnsweredAChallengeWhoseAnswerIsLostOrLateIsAskedAgain(t *testing.T) {
	for _, c := range []struct {
		name  string
		mode  mode
		comes func(*harness) bool
	}{
		{"lost", lose, func(*harness) bool { return true }},
		{"later than the holder's", late, func(h *harness) bool { return h.mem.LockOf("t/").Challenger == "" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			for missed := time.Duration(0); missed < 2*time.Second; missed += 100 * time.Millisecond {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					n, writes := h.network(), h.recordLock()
					_, _ = h.writerAt("a:9090", n)
					time.Sleep(missed)
					s := h.answeredStandby(n)
					time.Sleep(time.Minute + 100*time.Millisecond)
					challenge := s.wire.on("replace", "t/lock", c.mode)
					from := time.Now()
					n.answer(noAnswer)
					select {
					case <-challenge.reached:
					case <-time.After(time.Minute):
						t.Fatal("a holder that fell silent is not challenged")
					}
					n.answer(nil)
					synctest.Wait()
					for waited := time.Duration(0); !c.comes(h) && waited < s.Deadline; waited += 10 * time.Millisecond {
						time.Sleep(10 * time.Millisecond)
					}
					challenge.open()
					time.Sleep(time.Hour)
					if got := len(slices.DeleteFunc(writes.challenges(), func(w lockWrite) bool { return w.at.Before(from) })); got != 1 {
						t.Errorf("one question missed took %d challenges", got)
					}
				})
			}
		})
	}
}

func TestAStandbyIsQuietOnlyOnceItsChallengeMadeTheLockAwaited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		n := h.network()
		_, _ = h.writerAt("a:9090", n)
		s, sw := h.at("s:9090", n)
		sw.on("replace", "t/lock", fail, answering(journal.ErrRefused), meanwhile(func() {
			h.rewriteLock(func(lock *kitvapb.Lock) { lock.Seq++ })
		}))
		_ = h.acquire(s, &recorded{})
		time.Sleep(10 * time.Second)
		sw.forget()
		time.Sleep(time.Minute)
		if got := names(sw.sent("*", "*")); len(got) != 0 || !h.mem.LockOf("t/").Awaited {
			t.Errorf("its first challenge met a write of the holder: a minute later it sent %v, and the lock is %v", got, h.mem.LockOf("t/"))
		}
	})
}

func TestAStandbyThatWasAnsweredTakesADeadHoldersLockWithinAValidityAndTwoQuestions(t *testing.T) {
	for _, c := range []struct {
		name   string
		dead   func(context.Context, Sign) (Sign, error)
		writes bool
	}{
		{"its process is gone", noAnswer, false},
		{"its host hangs", hangs, false},
		{"its process is gone in the middle of its writes", noAnswer, true},
		{"its host hangs in the middle of its writes", hangs, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			shortest, longest := time.Hour, time.Duration(0)
			for began := time.Duration(0); began < 2*time.Second; began += 230 * time.Millisecond {
				for killed := time.Duration(0); killed < 2500*time.Millisecond; killed += 130 * time.Millisecond {
					synctest.Test(t, func(t *testing.T) {
						h := newHarness(t)
						defer h.close()
						n, writes := h.network(), h.recordLock()
						a, _ := h.writerAt("a:9090", n)
						time.Sleep(began)
						s := h.answeredStandby(n)
						var acknowledged atomic.Int64
						if c.writes {
							ctx, stop := context.WithCancel(h.ctx)
							go func() {
								for rev := int64(2); ctx.Err() == nil; rev++ {
									if a.Append(ctx, txn(rev)) == nil {
										acknowledged.Store(rev)
									}
									time.Sleep(40 * time.Millisecond)
								}
							}()
							defer stop()
							time.AfterFunc(killed, stop)
						}
						time.Sleep(killed)
						dead := time.Now()
						n.answer(c.dead)
						a.Abandon()
						h.must(s.takes())
						took := time.Since(dead)
						shortest, longest = min(shortest, took), max(longest, took)
						challenges := writes.challenges()
						if stood := time.Since(challenges[len(challenges)-1].at); stood < s.TTL {
							t.Errorf("the lock was taken %v after its challenge", stood)
						}
						for rev := int64(2); rev <= acknowledged.Load(); rev++ {
							if !s.state.has(rev) {
								t.Errorf("it took the lock without revision %d of %d", rev, acknowledged.Load())
							}
						}
					})
				}
			}
			t.Logf("the lock was taken %v to %v after the kill", shortest, longest)
			if longest > 7100*time.Millisecond {
				t.Errorf("the lock was taken up to %v after the kill, want 7.1s at most", longest)
			}
		})
	}
}
func TestADeathSoonAfterAMissIsSeenAtTheNextOfTheChallengesThatComeSoonAfterIt(t *testing.T) {
	for _, c := range []struct{ off, most time.Duration }{
		{500 * time.Millisecond, 15 * time.Second},
		{time.Second, 15 * time.Second},
		{2 * time.Second, 20 * time.Second},
	} {
		t.Run(fmt.Sprintf("the network failed for %v", c.off), func(t *testing.T) {
			longest := time.Duration(0)
			for later := time.Duration(0); later < 30*time.Second; later += 370 * time.Millisecond {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					n := h.network()
					a, _ := h.writerAt("a:9090", n)
					s := h.answeredStandby(n)
					time.Sleep(time.Minute + 100*time.Millisecond)
					n.answer(noAnswer)
					time.Sleep(c.off)
					n.answer(nil)
					time.Sleep(later)
					dead := time.Now()
					n.answer(noAnswer)
					a.Abandon()
					h.must(s.takes())
					longest = max(longest, time.Since(dead))
				})
			}
			t.Logf("the lock was taken %v after the kill at most", longest)
			if longest > c.most {
				t.Errorf("the lock was taken %v after the kill, want %v at most", longest, c.most)
			}
		})
	}
	t.Run("the writer has just begun", func(t *testing.T) {
		longest := time.Duration(0)
		for life := time.Duration(0); life < 8*time.Second; life += 130 * time.Millisecond {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				n := h.network()
				a, _ := h.writerAt("a:9090", n)
				s := h.answeredStandby(n)
				time.Sleep(time.Minute + 100*time.Millisecond)
				a.Release(h.ctx)
				d, _ := h.writerAt("d:9090", n)
				time.Sleep(life)
				dead := time.Now()
				n.answer(noAnswer)
				d.Abandon()
				h.must(s.takes())
				longest = max(longest, time.Since(dead))
			})
		}
		t.Logf("the lock was taken %v after the kill at most", longest)
		if longest > 15*time.Second {
			t.Errorf("the lock was taken %v after the kill, want 15s at most", longest)
		}
	})
}

func TestAStandbyThatWasAnsweredTakesAReleasedLockWithinASecond(t *testing.T) {
	for _, c := range []struct {
		name   string
		quiet  time.Duration
		missed bool
	}{
		{"released as the stop begins", 0, false},
		{"released 2s after the stop began", 2 * time.Second, false},
		{"released 2s after the stop began by a writer that missed a question a minute before", 2 * time.Second, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			longest := time.Duration(0)
			for stopped := time.Duration(0); stopped < 2500*time.Millisecond; stopped += 70 * time.Millisecond {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					n := h.network()
					a, _ := h.writerAt("a:9090", n)
					s := h.answeredStandby(n)
					if c.missed {
						n.answer(noAnswer)
						time.Sleep(s.TTL / 12)
						n.answer(nil)
					}
					time.Sleep(time.Minute + stopped)
					n.answer(noAnswer)
					time.Sleep(c.quiet)
					released := time.Now()
					a.Release(h.ctx)
					h.must(s.takes())
					longest = max(longest, time.Since(released))
				})
			}
			t.Logf("the lock was taken %v after its release at most", longest)
			if longest > time.Second {
				t.Errorf("the lock was taken %v after its release, want 1s at most", longest)
			}
		})
	}
}

func TestAStopEndsAStandbyThatIsAnsweredAtOnceAndWithNoCall(t *testing.T) {
	for _, c := range []struct {
		name   string
		answer func(context.Context, Sign) (Sign, error)
	}{
		{"between two questions", nil},
		{"while a question waits for its answer", hangs},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				var lines strings.Builder
				h.log = slog.New(slog.NewTextHandler(&lines, &slog.HandlerOptions{Level: slog.LevelWarn}))
				n := h.network()
				_, _ = h.writerAt("a:9090", n)
				s := h.answeredStandby(n)
				time.Sleep(time.Minute + 100*time.Millisecond)
				n.answer(c.answer)
				time.Sleep(700 * time.Millisecond)
				synctest.Wait()
				stopped := time.Now()
				h.cancel()
				if err := <-s.taken; !errors.Is(err, context.Canceled) || time.Since(stopped) != 0 {
					t.Errorf("it returned %v, %v after the stop", err, time.Since(stopped))
				}
				if got := names(s.wire.sent("*", "*")); len(got) != 0 || lines.Len() != 0 {
					t.Errorf("it sent %v and logged %s", got, lines.String())
				}
			})
		})
	}
}

func TestEveryWriteOfTheLockSaysWhereItsHolderIsReached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		writes := h.recordLock()
		at := func(address string) *Ledger {
			cfg := defaults
			cfg.Address = address
			l, _ := h.openWith(cfg)
			return l
		}
		a, b, c := at("a:9090"), at("b:9090"), at("")
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		second := make(chan error, 1)
		go func() { second <- b.Acquire(h.ctx, func() {}) }()
		time.Sleep(a.Renew)
		h.must(a.raise(h.ctx, a.done, 1))
		a.Release(h.ctx)
		h.must(<-second)
		h.must(c.Acquire(h.ctx, func() {}))
		for _, w := range []struct {
			what    string
			address string
			is      func(*kitvapb.Lock) bool
		}{
			{"its first take and its answers", "a:9090", func(l *kitvapb.Lock) bool { return l.Holder == a.Sign().Holder && l.Challenger == "" && !l.Released }},
			{"a challenge by another", "a:9090", func(l *kitvapb.Lock) bool { return l.Holder == a.Sign().Holder && l.Challenger == b.Sign().Holder }},
			{"its floor", "a:9090", func(l *kitvapb.Lock) bool { return l.Holder == a.Sign().Holder && l.Floor == 1 }},
			{"its release", "a:9090", func(l *kitvapb.Lock) bool { return l.Holder == a.Sign().Holder && l.Released }},
			{"the take of the next", "b:9090", func(l *kitvapb.Lock) bool { return l.Holder == b.Sign().Holder }},
			{"the take of one that was told no address", "", func(l *kitvapb.Lock) bool { return l.Holder == c.Sign().Holder }},
		} {
			found := writes.find(w.is)
			if len(found) == 0 {
				t.Errorf("no write of the lock was %s", w.what)
			}
			for _, f := range found {
				if f.lock.Address != w.address {
					t.Errorf("%s wrote the lock %v, want its address %q", w.what, f.lock, w.address)
				}
			}
		}
	})
}
