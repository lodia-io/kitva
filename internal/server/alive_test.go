package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/ledger"
)

func alive(t *testing.T, n *Node) (sign ledger.Sign, code int) {
	t.Helper()
	w := httptest.NewRecorder()
	Alive(func() *Node { return n }).ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/alive", nil))
	if w.Code == http.StatusOK {
		if err := json.Unmarshal(w.Body.Bytes(), &sign); err != nil {
			t.Errorf("/alive answered %q: %v", w.Body, err)
		}
	}
	return sign, w.Code
}

func saysNo(t *testing.T, n *Node, when string) {
	t.Helper()
	if sign, code := alive(t, n); code != http.StatusServiceUnavailable {
		t.Errorf("%s /alive answered %d %v", when, code, sign)
	}
}

func saysYes(t *testing.T, n *Node, when string) {
	t.Helper()
	if sign, code := alive(t, n); code != http.StatusOK || sign != (ledger.Sign{Holder: n.Ledger.Sign().Holder, Term: n.Ledger.Term(), End: n.Ledger.Loaded()}) {
		t.Errorf("%s /alive answered %d %v", when, code, sign)
	}
}

func TestAliveNamesTheWriterItsTermAndTheLogsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := mem.New()
		saysNo(t, nil, "before there is a node")
		a := startQuietNode(t, store)
		a.waitServing(t)
		saysYes(t, a.Node, "once the node serves")
		before, _ := alive(t, a.Node)
		if err := a.put(t.Context(), "/k", "v"); err != nil {
			t.Fatal(err)
		}
		after, _ := alive(t, a.Node)
		if before.End == 0 || after.End != before.End+1 || after.Term != 1 {
			t.Errorf("a write took the answer from %v to %v", before, after)
		}
		b := startQuietNode(t, store)
		time.Sleep(testTTL)
		saysNo(t, b.Node, "on a node that waits")
	})
}

func TestAliveSaysNoWhileTheWriterIsStuckOrItsLockHasLapsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startQuietNode(t, mem.New())
		a.waitServing(t)
		renew := a.lapse(t)
		saysNo(t, a.Node, "once the lock ran out")
		renew()
		time.Sleep(testRenew)
		saysYes(t, a.Node, "once the lock is valid again")

		land := a.hold("append")
		first := make(chan error, 1)
		go func() { first <- a.put(t.Context(), "/first", "v") }()
		time.Sleep(2*time.Second + testTTL)
		if !a.Ledger.Valid() {
			t.Error("the lock of the stuck writer has run out")
		}
		saysNo(t, a.Node, "while the writer is stuck")
		land()
		if err := <-first; err != nil {
			t.Error(err)
		}
		saysYes(t, a.Node, "once its append landed")
	})
}

func TestAliveSaysNoUntilTheNodeThatTookTheLockHasBegun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := mem.New()
		a := &quietNode{testNode: newNode(t, store, "t/", nil)}
		land := a.hold("append")
		ctx, stop := context.WithCancel(t.Context())
		go func() { a.done <- a.Serve(ctx, &quietListener{closed: make(chan struct{})}) }()
		synctest.Wait()
		if lock, _ := lockOf(t, store); lock.Holder != a.Ledger.Sign().Holder || !a.Ledger.Valid() {
			t.Errorf("before its term's first segment landed the lock is %v", lock)
		}
		saysNo(t, a.Node, "before its term's first segment landed")
		land()
		a.waitServing(t)
		saysYes(t, a.Node, "once it did")
		stop()
		if err := <-a.done; err != nil {
			t.Error(err)
		}
	})
}

func TestAliveSaysNoFromTheStartOfAStopInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newNode(t, mem.New(), "t/", nil)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		go func() { a.done <- a.Serve(ctx, &quietListener{closed: make(chan struct{})}) }()
		a.waitServing(t)
		a.gate.mu.Lock()
		a.gate.onCall = func(op, _ string) {
			if op == "replace" {
				time.Sleep(time.Second)
			}
		}
		a.gate.mu.Unlock()
		stop()
		synctest.Wait()
		if len(a.done) > 0 {
			t.Error("the node ended before its release was answered")
		}
		saysNo(t, a.Node, "while the lock is released")
		if err := <-a.done; err != nil {
			t.Error(err)
		}
	})
}

func TestAliveWaitsForNoLockOfTheState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := startQuietNode(t, mem.New())
		a.waitServing(t)
		a.mu.Lock()
		saysYes(t, a.Node, "while the state is locked")
		a.mu.Unlock()
	})
}

func TestAliveSaysNoOnANodeThatKeepsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := NewNode(Config{Log: testLog()})
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- n.Serve(ctx, &quietListener{closed: make(chan struct{})}) }()
		synctest.Wait()
		if !n.Serving() {
			t.Error("the node does not serve")
		}
		saysNo(t, n, "on a node with no journal")
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}
