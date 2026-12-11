package robustness

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type backend struct {
	api    net.Listener
	readyz *httptest.Server
	status atomic.Int32
	hang   atomic.Bool
}

func newBackend(t *testing.T, name string, ready bool) *backend {
	t.Helper()
	b := &backend{}
	if ready {
		b.status.Store(http.StatusOK)
	} else {
		b.status.Store(http.StatusServiceUnavailable)
	}
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	b.api = l
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_, _ = c.Write([]byte(name))
				_, _ = io.Copy(c, c)
			}()
		}
	}()
	b.readyz = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if b.hang.Load() {
			<-r.Context().Done()
			return
		}
		w.WriteHeader(int(b.status.Load()))
	}))
	t.Cleanup(b.readyz.Close)
	return b
}

func frontOf(t *testing.T, backends ...*backend) *Front {
	t.Helper()
	var api, readyz []string
	for _, b := range backends {
		api = append(api, b.api.Addr().String())
		readyz = append(readyz, b.readyz.URL)
	}
	f, err := NewFront(api, readyz)
	require.NoError(t, err)
	t.Cleanup(f.Close)
	return f
}

func connect(t *testing.T, f *Front) (net.Conn, string) {
	t.Helper()
	c, err := net.DialTimeout("tcp", f.Address(), time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	who := make([]byte, 1)
	_, err = io.ReadFull(c, who)
	if err != nil {
		return c, ""
	}
	return c, string(who)
}

func echoes(t *testing.T, c net.Conn, name string) {
	t.Helper()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	_, err := c.Write([]byte("x"))
	require.NoError(t, err)
	b := make([]byte, 1)
	_, err = io.ReadFull(c, b)
	require.NoError(t, err)
	require.Equal(t, "x", string(b), "the connection still reaches %s", name)
}

func becomes(t *testing.T, ready func() bool) {
	t.Helper()
	require.Eventually(t, ready, 2*time.Second, 5*time.Millisecond)
}

func becomesWithinAPoll(t *testing.T, ready func() bool) {
	t.Helper()
	require.Eventually(t, ready, 10*pollEvery, 5*time.Millisecond)
}

func TestTheFrontSendsANewConnectionToTheProcessThatIsReady(t *testing.T) {
	a, b := newBackend(t, "A", false), newBackend(t, "B", true)
	f := frontOf(t, a, b)
	becomes(t, func() bool { return f.Ready(1) })

	_, who := connect(t, f)
	require.Equal(t, "B", who)
}

func TestTheFrontLeavesAnOpenConnectionWhereItIs(t *testing.T) {
	a, b := newBackend(t, "A", true), newBackend(t, "B", false)
	f := frontOf(t, a, b)
	becomes(t, func() bool { return f.Ready(0) })
	old, who := connect(t, f)
	require.Equal(t, "A", who)

	a.status.Store(http.StatusServiceUnavailable)
	b.status.Store(http.StatusOK)
	becomes(t, func() bool { return !f.Ready(0) && f.Ready(1) })

	echoes(t, old, "A")
	_, who = connect(t, f)
	require.Equal(t, "B", who)
	echoes(t, old, "A")
}

func TestTheFrontRefusesConnectionsWhileNoProcessIsReady(t *testing.T) {
	a, b := newBackend(t, "A", false), newBackend(t, "B", false)
	f := frontOf(t, a, b)

	require.Never(t, func() bool { return f.Ready(0) || f.Ready(1) }, 200*time.Millisecond, 10*time.Millisecond)
	c, who := connect(t, f)
	require.Empty(t, who)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	_, err := c.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)

	a.status.Store(http.StatusOK)
	becomes(t, func() bool { return f.Ready(0) })
	_, who = connect(t, f)
	require.Equal(t, "A", who)
}

func TestAProcessThatDoesNotAnswerIsNotReady(t *testing.T) {
	a, b := newBackend(t, "A", true), newBackend(t, "B", true)
	f := frontOf(t, a, b)
	becomes(t, func() bool { return f.Ready(0) && f.Ready(1) })

	a.hang.Store(true)
	becomesWithinAPoll(t, func() bool { return !f.Ready(0) })
	require.True(t, f.Ready(1))
	_, who := connect(t, f)
	require.Equal(t, "B", who)
}

func TestTheFrontDropsWhatAnOpenConnectionIsAnsweredOnceItWithholdsAndLeavesLaterOnesAlone(t *testing.T) {
	a := newBackend(t, "A", true)
	f := frontOf(t, a)
	becomes(t, func() bool { return f.Ready(0) })
	old, who := connect(t, f)
	require.Equal(t, "A", who)

	f.Withhold()
	_ = old.SetDeadline(time.Now().Add(200 * time.Millisecond))
	_, err := old.Write([]byte("x"))
	require.NoError(t, err)
	_, err = old.Read(make([]byte, 1))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)

	_, who = connect(t, f)
	require.Equal(t, "A", who)
}

func TestEachProcessIsPolledOnItsOwn(t *testing.T) {
	a, b := newBackend(t, "A", true), newBackend(t, "B", false)
	a.hang.Store(true)
	f := frontOf(t, a, b)

	time.Sleep(3 * pollEvery)
	b.status.Store(http.StatusOK)
	becomesWithinAPoll(t, func() bool { return f.Ready(1) })
	require.False(t, f.Ready(0))
}
