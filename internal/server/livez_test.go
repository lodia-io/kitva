package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func livez(t *testing.T, n *Node, within time.Duration) (int, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), within)
	defer cancel()
	w := httptest.NewRecorder()
	Livez(func() *Node { return n }).ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/livez", nil))
	return w.Code, w.Body.String()
}

func TestLivezAnswersOKBeforeThereIsANode(t *testing.T) {
	if code, body := livez(t, nil, time.Second); code != http.StatusOK || body != "ok" {
		t.Errorf("/livez with no node answered %d %q", code, body)
	}
}

func TestLivezAnswersUnavailableWhenTheStateStaysLockedUntilTheRequestEnds(t *testing.T) {
	n := NewNode(Config{Log: testLog()})
	n.mu.Lock()
	code, _ := livez(t, n, 50*time.Millisecond)
	n.mu.Unlock()
	if code != http.StatusServiceUnavailable {
		t.Errorf("/livez while the state is locked answered %d", code)
	}
	if code, body := livez(t, n, time.Second); code != http.StatusOK || body != "ok" {
		t.Errorf("/livez once the state is released answered %d %q", code, body)
	}
}

func TestLivezWaitsForTheStateAndAnswersOKOnceItIsReleased(t *testing.T) {
	n := NewNode(Config{Log: testLog()})
	n.mu.Lock()
	time.AfterFunc(50*time.Millisecond, n.mu.Unlock)
	if code, body := livez(t, n, 5*time.Second); code != http.StatusOK || body != "ok" {
		t.Errorf("/livez while the state is locked for 50 ms answered %d %q", code, body)
	}
}
