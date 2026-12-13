package ledger

import (
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

func (h *harness) rewriteLock(change func(*kitvapb.Lock)) {
	h.t.Helper()
	data, tag, err := h.mem.Get(h.ctx, "t/lock")
	h.must(err)
	lock := &kitvapb.Lock{}
	h.must(protojson.Unmarshal(data, lock))
	change(lock)
	data, err = protojson.Marshal(lock)
	h.must(err)
	_, err = h.mem.Replace(h.ctx, "t/lock", data, tag)
	h.must(err)
}

func (h *harness) challenge() {
	h.t.Helper()
	h.rewriteLock(func(lock *kitvapb.Lock) { lock.Challenger = "c" })
}

func validUntil(l *Ledger) time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.validUntil
}

func isLost(l *Ledger) bool {
	select {
	case <-l.Lost():
		return true
	default:
		return false
	}
}

func after(calls []sent, from time.Time) []time.Duration {
	var at []time.Duration
	for _, s := range calls {
		at = append(at, s.at.Sub(from))
	}
	return at
}

func TestTheHolderReadsItsLockEveryPeriodAndAQuarterLaterWhereAReadFailed(t *testing.T) {
	for _, c := range []struct {
		name string
		mode mode
		want []int64
	}{
		{"answered at once", late, []int64{100, 200, 300, 400}},
		{"never answered", hold, []int64{100, 200, 300, 400}},
		{"failed at once", fail, []int64{100, 125, 150, 175, 200, 225, 250, 275, 300, 325, 350, 375, 400}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				_, aw := writer(h)
				aw.forget()
				began := time.Now()
				p := aw.on("get", "t/lock", c.mode, every)
				if c.mode == late {
					p.open()
				}
				time.Sleep(410 * time.Millisecond)
				var at []int64
				for _, d := range slices.Compact(after(aw.sent("get", "t/lock"), began)) {
					at = append(at, d.Milliseconds())
				}
				if !slices.Equal(at, c.want) {
					t.Errorf("read at %v ms, want %v", at, c.want)
				}
			})
		})
	}
}

func TestTheHolderWarnsOfAReadOfItsLockThatFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		logged := &logLines{}
		h.log = slog.New(slog.NewTextHandler(logged, nil))
		a, aw := writer(h)
		aw.on("get", "t/lock", fail)
		time.Sleep(3 * a.Renew)
		if got, want := logged.aboveInfo(), []string{`level=WARN msg="the lock cannot be read" err="the journal cannot be reached"`}; !slices.Equal(got, want) {
			t.Errorf("logged %q above INFO, want %q", got, want)
		}
	})
}

func TestAReadOfItsLockGetsTwiceAsLongAfterACutAndTheFirstLimitAfterAQuickAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		began := time.Now()
		aw.on("get", "t/lock", hold, every)
		time.Sleep(15 * time.Second)
		at := func(when time.Duration) time.Duration {
			for _, s := range aw.sent("get", "t/lock") {
				if s.at.Sub(began) == when {
					return s.limit
				}
			}
			t.Fatalf("no read %v after the start: %v", when, after(aw.sent("get", "t/lock"), began))
			return 0
		}
		for _, c := range []struct{ at, want time.Duration }{
			{100 * time.Millisecond, 2 * time.Second},
			{2000 * time.Millisecond, 2 * time.Second},
			{2125 * time.Millisecond, 4 * time.Second},
			{6150 * time.Millisecond, 8 * time.Second},
			{14175 * time.Millisecond, 8 * time.Second},
		} {
			if got := at(c.at); got != c.want {
				t.Errorf("the read sent after %v had %v, want %v", c.at, got, c.want)
			}
		}
		aw.heal()
		time.Sleep(5 * a.Renew / 2)
		sends := aw.sent("get", "t/lock")
		if got := sends[len(sends)-1].limit; got != 2*time.Second {
			t.Errorf("once reads are answered again they have %v, want 2s", got)
		}
	})
}

func TestAReadOfItsLockThatFailedLeavesTheNextItsLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		_, aw := writer(h)
		aw.on("get", "t/lock", hold)
		aw.on("get", "t/lock", fail, every)
		time.Sleep(3 * time.Second)
		sends := aw.sent("get", "t/lock")
		if got := sends[len(sends)-1].limit; got != 4*time.Second {
			t.Errorf("after a read that was cut and some that failed the next has %v, want 4s", got)
		}
	})
}

func TestAbandonReturnsOnceTheCallsOfTheLockHaveEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		deaf := aw.on("get", "t/lock", fail, meanwhile(func() { time.Sleep(time.Second) }))
		<-deaf.reached
		started := time.Now()
		a.Abandon()
		if took := time.Since(started); took != time.Second {
			t.Errorf("it returned after %v, want 1s, when the read that heeds no context ended", took)
		}
	})
}

func TestAStoreThatTakesLongerForEachReadThanItsFirstLimitLetsNoLockLapse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := h.openWith(defaults)
		aw.Journal = &slow{Journal: h.mem, reads: 2900 * time.Millisecond}
		h.must(a.Acquire(h.ctx, func() {}))
		h.must(a.Begin(h.ctx, &recorded{}))
		time.Sleep(time.Minute)
		for range 1200 {
			time.Sleep(50 * time.Millisecond)
			if !a.Valid() {
				t.Fatal("the lock lapsed")
			}
		}
	})
}

func TestAReadMakesTheLockValidFromItsOwnSendInWhateverOrderTheAnswersCome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		first, second := aw.on("get", "t/lock", hold), aw.on("get", "t/lock", hold)
		aw.on("get", "t/lock", fail, every)
		<-first.reached
		<-second.reached
		sent := time.Now()
		time.Sleep(250 * time.Millisecond)
		second.open()
		synctest.Wait()
		if got := validUntil(a).Sub(sent); got != 500*time.Millisecond {
			t.Errorf("the lock is valid until %v after the read that showed it was sent, want five sixths of 600ms", got)
		}
		first.open()
		synctest.Wait()
		if got := validUntil(a).Sub(sent); got != 500*time.Millisecond {
			t.Errorf("the answer of an earlier read moved the end of the validity to %v after the later one was sent", got)
		}
	})
}

func TestAReadThatShowsAChallengeMakesNothingValid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		aw.on("replace", "t/lock", fail, every)
		time.Sleep(a.Renew + a.Renew/2)
		last := aw.sent("get", "t/lock")
		h.challenge()
		time.Sleep(2 * a.TTL)
		if got := validUntil(a).Sub(last[len(last)-1].at); got != 500*time.Millisecond {
			t.Errorf("the lock is valid until %v after the last read that showed it unchallenged was sent, want 500ms", got)
		}
		if isLost(a) {
			t.Error("a writer whose challenge stands unanswered fenced itself")
		}
	})
}

func TestAFloorAskedForOverAChallengeNotReadYetMakesNothingValid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writerAtTheDefaults(h)
		time.Sleep(10 * time.Millisecond)
		_, _, taken := h.standby(defaults)
		synctest.Wait()
		if lock := h.mem.LockOf("t/"); lock.Challenger == "" {
			t.Fatalf("the standby did not challenge the lock: %v", lock)
		}
		time.Sleep(1900 * time.Millisecond)
		refused := aw.on("replace", "t/lock", late)
		refused.open()
		aw.on("replace", "t/lock", fail, every)
		go func() { _ = a.raise(h.ctx, a.done, 3) }()
		<-refused.reached
		h.must(<-taken)
		if a.Valid() {
			t.Errorf("the holder counts its lock valid for %v after another node took it", time.Until(validUntil(a)))
		}
	})
}

func TestAReadThatShowsTheLockAnothersMakesNothingValid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		before := validUntil(a)
		h.rewriteLock(func(l *kitvapb.Lock) { l.Holder, l.Term = "another", l.Term+1 })
		time.Sleep(a.Renew)
		synctest.Wait()
		if got := validUntil(a); !isLost(a) || !got.Equal(before) {
			t.Errorf("the holder is fenced: %v, and the read moved the end of the validity by %v", isLost(a), got.Sub(before))
		}
		h.mem.Excuse("t/lock")
	})
}

func TestAReadThatShowsTheLockAnothersFencesItsHolder(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(h *harness)
	}{
		{"another holder", func(h *harness) { h.rewriteLock(func(l *kitvapb.Lock) { l.Holder = "another" }) }},
		{"another term", func(h *harness) { h.rewriteLock(func(l *kitvapb.Lock) { l.Term++ }) }},
		{"a release", func(h *harness) { h.rewriteLock(func(l *kitvapb.Lock) { l.Released = true }) }},
		{"no lock", func(h *harness) { h.must(h.mem.Delete(h.ctx, "t/lock")) }},
		{"what is no lock", func(h *harness) {
			_, tag, err := h.mem.Get(h.ctx, "t/lock")
			h.must(err)
			_, err = h.mem.Replace(h.ctx, "t/lock", []byte("{"), tag)
			h.must(err)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, aw := writer(h)
				c.change(h)
				writes := len(aw.sent("replace", "t/lock"))
				time.Sleep(a.Renew)
				synctest.Wait()
				if !isLost(a) {
					t.Error("the holder is not fenced a period later")
				}
				time.Sleep(time.Minute)
				if got := len(aw.sent("replace", "t/lock")); got != writes {
					t.Errorf("the fenced holder wrote the lock %d times", got-writes)
				}
				h.mem.Excuse("t/lock")
			})
		})
	}
}

func TestAWriteOfTheLockIsSentAgainAsItWasEveryQuarterOfTheValidityUntilItIsAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		held := aw.on("replace", "t/lock", hold, every)
		h.challenge()
		_, challenged, err := h.mem.Get(h.ctx, "t/lock")
		h.must(err)
		aw.forget()
		<-held.reached
		raised := make(chan error, 1)
		go func() { raised <- a.raise(h.ctx, a.done, 7) }()
		a.mu.Lock()
		a.collected = 7
		a.mu.Unlock()
		time.Sleep(700 * time.Millisecond)
		sends := aw.sent("replace", "t/lock")
		for i := range 5 {
			s := sends[i]
			if got, want := s.at.Sub(sends[0].at), time.Duration(i)*150*time.Millisecond; got != want || s.tag != challenged || s.data != sends[0].data || s.limit != 500*time.Millisecond {
				t.Errorf("copy %d went out after %v, want %v, under %s, want %s, with %v as %s, the first being %s", i, got, want, s.tag, challenged, s.limit, s.data, sends[0].data)
			}
		}
		select {
		case err := <-raised:
			t.Errorf("a floor asked for since the write was sent is raised before it was answered: %v", err)
		default:
		}
		held.open()
		h.must(<-raised)
		if lock := h.mem.LockOf("t/"); lock.Floor != 7 || lock.Challenger != "" || isLost(a) {
			t.Errorf("the lock is %v, and the holder fenced: %v", lock, isLost(a))
		}
	})
}

func TestAWriteThatLandsMakesTheLockValidFromItsFirstSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		first := aw.on("replace", "t/lock", hold)
		second := aw.on("replace", "t/lock", hold)
		h.challenge()
		<-first.reached
		sent := time.Now()
		aw.on("get", "t/lock", fail, every)
		<-second.reached
		time.Sleep(50 * time.Millisecond)
		second.open()
		synctest.Wait()
		if lock := h.mem.LockOf("t/"); lock.Challenger != "" {
			t.Fatalf("the second copy of the answer did not land: %v", lock)
		}
		if got := validUntil(a).Sub(sent); got != 500*time.Millisecond {
			t.Errorf("the lock is valid until %v after the first copy was sent, want 500ms", got)
		}
	})
}

func TestAWriteThatAChallengeKeptFromLandingMakesNothingValid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		time.Sleep(a.Renew + a.Renew/2)
		reads := aw.sent("get", "t/lock")
		shown := reads[len(reads)-1].at
		aw.on("replace", "t/lock", fail, every)
		cutOff := aw.on("get", "t/lock", hold)
		h.challenge()
		<-cutOff.reached
		time.Sleep(a.Renew / 2)
		raised := make(chan error, 1)
		go func() { raised <- a.raise(h.ctx, a.done, 3) }()
		time.Sleep(3 * a.Renew)
		if got := validUntil(a).Sub(shown); got != a.window() {
			t.Errorf("the lock is valid until %v after the last read that showed it unchallenged, want %v", got, a.window())
		}
		h.cancel()
		if err := <-raised; err == nil {
			t.Error("the floor is raised though no write landed")
		}
	})
}

func TestAWriteOfTheLockThatFailedIsSentAgainAQuarterOfAPeriodLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		aw.forget()
		failed := aw.on("replace", "t/lock", fail)
		aw.on("replace", "t/lock", fail)
		h.challenge()
		<-failed.reached
		sent := time.Now()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if got, want := after(aw.sent("replace", "t/lock"), sent), []time.Duration{0, 25 * time.Millisecond, 50 * time.Millisecond}; !slices.Equal(got, want) || h.mem.LockOf("t/").Challenger != "" {
			t.Errorf("it was sent at %v, want %v, and the lock is %v", got, want, h.mem.LockOf("t/"))
		}
		if got := validUntil(a).Sub(sent); got != a.window() {
			t.Errorf("the lock is valid until %v after the first copy was sent, want %v", got, a.window())
		}
	})
}

func TestARefusedWriteOfTheLockIsSettledByAReadOfIt(t *testing.T) {
	for _, c := range []struct {
		name  string
		plan  func(aw *wire) *plan
		lands time.Duration
	}{
		{"it landed and its answer was lost", func(aw *wire) *plan {
			p := aw.on("replace", "t/lock", lose)
			p.open()
			return p
		}, 25 * time.Millisecond},
		{"it was refused over the version it was to replace", func(aw *wire) *plan {
			return aw.on("replace", "t/lock", fail, answering(journal.ErrRefused))
		}, 150 * time.Millisecond},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, aw := writer(h)
				h.must(a.raise(h.ctx, a.done, 2))
				p := c.plan(aw)
				asked := time.Now()
				h.must(a.raise(h.ctx, a.done, 3))
				<-p.reached
				if took := time.Since(asked); took != c.lands {
					t.Errorf("the floor was known to be raised after %v, want %v", took, c.lands)
				}
				a.mu.Lock()
				floor := a.lock.Floor
				a.mu.Unlock()
				if lock := h.mem.LockOf("t/"); lock.Floor != 3 || floor != 3 || isLost(a) {
					t.Errorf("the lock is %v, the holder counts on floor %d and is fenced: %v", lock, floor, isLost(a))
				}
			})
		})
	}
}

func TestAChallengeIsAnsweredAtOnceWhileAnotherVersionIsOnItsWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		logged := &logLines{}
		h.log = slog.New(slog.NewTextHandler(logged, nil))
		a, aw := writer(h)
		time.Sleep(a.Renew / 2)
		held := aw.on("replace", "t/lock", hold)
		raised := make(chan error, 1)
		go func() { raised <- a.raise(h.ctx, a.done, 3) }()
		<-held.reached
		h.challenge()
		time.Sleep(a.Renew / 2)
		synctest.Wait()
		lock := h.mem.LockOf("t/")
		if lock.Challenger != "" || lock.Floor != 3 {
			t.Errorf("once the holder read the challenge the lock is %v, want it answered with floor 3", lock)
		}
		select {
		case err := <-raised:
			h.must(err)
		default:
			t.Error("the floor is not raised once the answer that carries it landed")
		}
		held.open()
		time.Sleep(time.Second)
		if got := h.mem.LockOf("t/"); got.Seq != lock.Seq || isLost(a) || !a.Valid() {
			t.Errorf("after the version it had on its way was refused the lock is %v; the holder fenced: %v, valid: %v", got, isLost(a), a.Valid())
		}
		if got := logged.aboveInfo(); len(got) > 0 {
			t.Errorf("logged %q above INFO", got)
		}
	})
}

func TestAChallengeThatIsReadLateIsAnsweredOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		slow := aw.on("get", "t/lock", late)
		h.challenge()
		<-slow.reached
		time.Sleep(a.Renew)
		synctest.Wait()
		answered := h.mem.LockOf("t/")
		if answered.Challenger != "" {
			t.Fatalf("the challenge is not answered: %v", answered)
		}
		slow.open()
		time.Sleep(5 * a.Renew)
		if got := h.mem.LockOf("t/"); got.Seq != answered.Seq {
			t.Errorf("the lock went from seq %d to %d on a read of a challenge answered already", answered.Seq, got.Seq)
		}
	})
}

func TestALateReadOfTheVersionBeforeAChallengeLeavesTheAnswerOnItsWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		slow := aw.on("get", "t/lock", late)
		<-slow.reached
		h.challenge()
		answer := aw.on("replace", "t/lock", fail)
		aw.forget()
		<-answer.reached
		sent := time.Now()
		slow.open()
		time.Sleep(a.Renew / 2)
		synctest.Wait()
		if got, want := after(aw.sent("replace", "t/lock"), sent), []time.Duration{0, a.Renew / 4}; !slices.Equal(got, want) || h.mem.LockOf("t/").Challenger != "" {
			t.Errorf("the answer was sent at %v, want %v, and the lock is %v", got, want, h.mem.LockOf("t/"))
		}
	})
}

func TestAChallengeOnAWriteWhoseAnswerDidNotComeIsAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		time.Sleep(a.Renew / 2)
		lost := aw.on("replace", "t/lock", lose)
		raised := make(chan error, 1)
		go func() { raised <- a.raise(h.ctx, a.done, 3) }()
		<-lost.reached
		synctest.Wait()
		h.challenge()
		time.Sleep(a.Renew / 2)
		synctest.Wait()
		if lock := h.mem.LockOf("t/"); lock.Challenger != "" || lock.Floor != 3 {
			t.Errorf("once the holder read the challenge the lock is %v, want it answered with floor 3", lock)
		}
		select {
		case err := <-raised:
			h.must(err)
		default:
			t.Error("the floor is not known to be raised though a read showed the write that carries it")
		}
	})
}

func TestALateAnswerToAWriteThatAReadSettledChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		slow := aw.on("replace", "t/lock", late)
		h.must(a.raise(h.ctx, a.done, 3))
		h.must(a.raise(h.ctx, a.done, 4))
		sent := len(aw.sent("replace", "t/lock"))
		slow.open()
		synctest.Wait()
		a.mu.Lock()
		floor := a.lock.Floor
		a.mu.Unlock()
		if got := len(aw.sent("replace", "t/lock")); floor != 4 || got != sent {
			t.Errorf("the holder counts on floor %d, want 4, and wrote the lock %d times more", floor, got-sent)
		}
	})
}

func TestALateAnswerToASettledWriteLeavesTheNextVersionOnItsWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		time.Sleep(a.Renew / 2)
		slow := aw.on("replace", "t/lock", late)
		h.must(a.raise(h.ctx, a.done, 3))
		lost := aw.on("replace", "t/lock", lose, every)
		aw.on("get", "t/lock", fail, every)
		go func() { _ = a.raise(h.ctx, a.done, 4) }()
		<-lost.reached
		synctest.Wait()
		first := time.Now()
		time.Sleep(a.TTL / 10)
		h.challenge()
		time.Sleep(a.TTL / 4)
		slow.open()
		synctest.Wait()
		aw.heal()
		aw.on("replace", "t/lock", fail, every)
		time.Sleep(a.Renew)
		synctest.Wait()
		if got := validUntil(a).Sub(first); got > a.window() {
			t.Errorf("the lock is valid until %v after the write that landed was first sent, want %v at most", got, a.window())
		}
	})
}

func TestAFloorIsWrittenAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writerAtTheDefaults(h)
		time.Sleep(700 * time.Millisecond)
		asked := time.Now()
		h.must(a.raise(h.ctx, a.done, 3))
		if took := time.Since(asked); took != 0 || h.mem.LockOf("t/").Floor != 3 {
			t.Errorf("the floor took %v, and the lock is %v", took, h.mem.LockOf("t/"))
		}
		seq := h.mem.LockOf("t/").Seq
		h.must(a.raise(h.ctx, a.done, 2))
		time.Sleep(time.Minute)
		if got := h.mem.LockOf("t/"); got.Seq != seq || got.Floor != 3 {
			t.Errorf("a floor below the lock's made it %v from seq %d", got, seq)
		}
	})
}

func TestAHolderAtRestWritesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writerAtTheDefaults(h)
		aw.forget()
		seq := h.mem.LockOf("t/").Seq
		time.Sleep(time.Hour)
		synctest.Wait()
		if all, reads := len(aw.sent("*", "*")), len(aw.sent("get", "t/lock")); all != 1800 || reads != 1800 {
			t.Errorf("an hour took %d calls, %d of them reads of the lock, want a read every 2s", all, reads)
		}
		if got := h.mem.LockOf("t/").Seq; got != seq || !a.Valid() {
			t.Errorf("the lock went from seq %d to %d, and is valid: %v", seq, got, a.Valid())
		}
	})
}

func TestAHolderThatCanReadAndNotWriteKeepsItsLockAndIsStuckOnceAnAppendWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writerAtTheDefaults(h)
		aw.on("replace", "*", fail, every)
		aw.on("append", "*", fail, every)
		time.Sleep(time.Hour)
		if !a.Valid() || a.Stuck() {
			t.Errorf("at rest its lock is valid: %v, and it is stuck: %v", a.Valid(), a.Stuck())
		}
		appended := make(chan error, 1)
		go func() { appended <- a.Append(h.ctx, txn(2)) }()
		time.Sleep(8 * time.Second)
		if !a.Valid() || !a.Stuck() {
			t.Errorf("8s after an append was sent its lock is valid: %v, and it is stuck: %v", a.Valid(), a.Stuck())
		}
		h.cancel()
		if err := <-appended; err == nil {
			t.Error("an append that only failed was answered")
		}
	})
}
