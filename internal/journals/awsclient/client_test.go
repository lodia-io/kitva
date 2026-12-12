package awsclient

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
)

type muteConn struct {
	net.Conn
	mute atomic.Bool
}

func (c *muteConn) Write(p []byte) (int, error) {
	if c.mute.Load() {
		return len(p), nil
	}
	return c.Conn.Write(p)
}

type muteListener struct {
	net.Listener
	mu    sync.Mutex
	conns []*muteConn
}

func (l *muteListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	m := &muteConn{Conn: c}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.conns = append(l.conns, m)
	return m, nil
}

func (l *muteListener) muteAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		c.mute.Store(true)
	}
}

func (l *muteListener) accepted() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.conns)
}

func get(ctx context.Context, t *testing.T, c Plain, url string) (*http.Response, error) {
	t.Helper()
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	return c.Do(r)
}

func read(resp *http.Response, err error) error {
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.ReadAll(resp.Body)
	return err
}

func TestOnlyACallThatRunsOutOfTimeClosesTheIdleConnections(t *testing.T) {
	const idle = 3
	for _, c := range []struct {
		name              string
		within, cancelled bool
	}{
		{"out of time before its answer", false, false},
		{"out of time within its body", true, false},
		{"cancelled before its answer", false, true},
		{"cancelled within its body", true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var warm sync.WaitGroup
			warm.Add(idle)
			waits := make(chan struct{}, 1)
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/warm":
					warm.Done()
					warm.Wait()
				case "/call":
					if c.within {
						w.Header().Set("Content-Length", "2")
						_, _ = w.Write([]byte("1"))
						w.(http.Flusher).Flush()
					}
					waits <- struct{}{}
					<-r.Context().Done()
				}
			}))
			l := &muteListener{Listener: srv.Listener}
			srv.Listener = l
			srv.Start()
			defer srv.Close()
			client := New(awshttp.NewBuildableClient())
			var g sync.WaitGroup
			for range idle {
				g.Go(func() {
					if err := read(get(t.Context(), t, client, srv.URL+"/warm")); err != nil {
						t.Error(err)
					}
				})
			}
			g.Wait()

			ctx, cancel := context.WithCancel(t.Context())
			stop, want := cancel, context.Canceled
			if !c.cancelled {
				ctx, cancel = context.WithTimeout(t.Context(), 200*time.Millisecond)
				stop, want = l.muteAll, context.DeadlineExceeded
			}
			defer cancel()
			if !c.within {
				go func() { <-waits; stop() }()
			}
			resp, err := get(ctx, t, client, srv.URL+"/call")
			if c.within {
				if err != nil {
					t.Fatal(err)
				}
				stop()
			}
			if err := read(resp, err); !errors.Is(err, want) {
				t.Fatalf("the call ended with %v, want %v", err, want)
			}

			next, end := context.WithTimeout(t.Context(), 2*time.Second)
			defer end()
			if err := read(get(next, t, client, srv.URL)); err != nil {
				t.Errorf("the next call: %v", err)
			}
			if n := l.accepted(); c.cancelled && n != idle {
				t.Errorf("the next call went out on connection %d, want one of the %d there were", n, idle)
			}
		})
	}
}

func TestNoRedirectIsFollowed(t *testing.T) {
	var followed atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/302":
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
		case "/307":
			http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
		default:
			followed.Add(1)
		}
	}))
	defer srv.Close()
	client := New(awshttp.NewBuildableClient())
	for path, status := range map[string]int{"/302": http.StatusFound, "/307": http.StatusTemporaryRedirect} {
		resp, err := get(t.Context(), t, client, srv.URL+path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if n := followed.Swap(0); resp.StatusCode != status || n != 0 {
			t.Errorf("%s answered %d and was followed %d times", path, resp.StatusCode, n)
		}
	}
}

func TestACallOutlivesTheTimeTheSDKsClientGivesOne(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { time.Sleep(200 * time.Millisecond) }))
	defer srv.Close()
	client := New(awshttp.NewBuildableClient().WithTimeout(50 * time.Millisecond))
	if err := read(get(t.Context(), t, client, srv.URL)); err != nil {
		t.Error(err)
	}
}
