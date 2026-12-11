package robustness

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	pollEvery   = 50 * time.Millisecond
	pollTimeout = 40 * time.Millisecond
)

// Front is a TCP proxy in front of the processes' etcd APIs, as a Service is in front of the vCluster recipe's two
// pods: it sends each new connection to a process whose own /readyz answered 200 at its last poll, and refuses
// connections while none did. A connection it has opened stays with the process it was sent to.
type Front struct {
	listener net.Listener
	targets  []*target
	client   *http.Client

	mu    sync.Mutex
	conns map[net.Conn]struct{}

	opened, withheld atomic.Uint64

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type target struct {
	api, readyz string
	ready       atomic.Bool
}

func NewFront(api, readyz []string) (*Front, error) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	f := &Front{
		listener: l,
		client:   &http.Client{Timeout: pollTimeout, Transport: &http.Transport{DisableKeepAlives: true}},
		conns:    map[net.Conn]struct{}{},
		cancel:   cancel,
	}
	for i := range api {
		t := &target{api: api[i], readyz: readyz[i]}
		f.targets = append(f.targets, t)
		f.wg.Go(func() { f.poll(ctx, t) })
	}
	f.wg.Go(func() { f.accept(ctx) })
	return f, nil
}

func (f *Front) Address() string { return f.listener.Addr().String() }

func (f *Front) Ready(i int) bool { return f.targets[i].ready.Load() }

// Withhold drops what the processes answer on every connection open now: the connections stay open and go on
// sending, and a connection made later is carried as before, which is where a client whose keepalive fails goes.
func (f *Front) Withhold() { f.withheld.Store(f.opened.Load()) }

func (f *Front) WaitReady(ctx context.Context) error {
	for {
		if f.pick() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no process answers /readyz with 200: %w", context.Cause(ctx))
		case <-time.After(pollEvery / 5):
		}
	}
}

func (f *Front) Close() {
	f.cancel()
	_ = f.listener.Close()
	f.mu.Lock()
	for c := range f.conns {
		_ = c.Close()
	}
	f.mu.Unlock()
	f.wg.Wait()
}

func (f *Front) poll(ctx context.Context, t *target) {
	tick := time.NewTicker(pollEvery)
	defer tick.Stop()
	for {
		t.ready.Store(f.answers(ctx, t))
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (f *Front) answers(ctx context.Context, t *target) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.readyz, nil)
	if err != nil {
		return false
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode == http.StatusOK
}

func (f *Front) pick() *target {
	for _, t := range f.targets {
		if t.ready.Load() {
			return t
		}
	}
	return nil
}

func (f *Front) accept(ctx context.Context) {
	for {
		c, err := f.listener.Accept()
		if err != nil {
			return
		}
		t := f.pick()
		if t == nil {
			_ = c.Close()
			continue
		}
		serial := f.opened.Add(1)
		f.wg.Go(func() { f.carry(ctx, c, t, serial) })
	}
}

func (f *Front) carry(ctx context.Context, c net.Conn, t *target, serial uint64) {
	b, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", t.api)
	if err != nil {
		_ = c.Close()
		return
	}
	f.mu.Lock()
	f.conns[c], f.conns[b] = struct{}{}, struct{}{}
	f.mu.Unlock()
	defer func() {
		_ = c.Close()
		_ = b.Close()
		f.mu.Lock()
		delete(f.conns, c)
		delete(f.conns, b)
		f.mu.Unlock()
	}()
	if ctx.Err() != nil {
		return
	}
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(b, c); done <- struct{}{} }()
	go func() { f.answer(c, b, serial); done <- struct{}{} }()
	<-done
}

func (f *Front) answer(client, process net.Conn, serial uint64) {
	buf := make([]byte, 32*1024)
	for {
		n, err := process.Read(buf)
		if n > 0 && serial > f.withheld.Load() {
			if _, werr := client.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}
