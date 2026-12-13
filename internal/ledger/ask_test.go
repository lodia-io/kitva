package ledger

import (
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/kitvapb"
)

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
			{"its first take and its answers", "a:9090", func(l *kitvapb.Lock) bool { return l.Holder == a.ID() && l.Challenger == "" && !l.Released }},
			{"a challenge by another", "a:9090", func(l *kitvapb.Lock) bool { return l.Holder == a.ID() && l.Challenger == b.ID() }},
			{"its floor", "a:9090", func(l *kitvapb.Lock) bool { return l.Holder == a.ID() && l.Floor == 1 }},
			{"its release", "a:9090", func(l *kitvapb.Lock) bool { return l.Holder == a.ID() && l.Released }},
			{"the take of the next", "b:9090", func(l *kitvapb.Lock) bool { return l.Holder == b.ID() }},
			{"the take of one that was told no address", "", func(l *kitvapb.Lock) bool { return l.Holder == c.ID() }},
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
