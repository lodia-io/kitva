package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	"go.kitva.io/kitva/internal/ledger"
)

// Node is one Kitva process from its start to its end: it loads the bucket, waits for the lock, serves, and lets go.
type Node struct {
	*Server
	serving  atomic.Bool
	kill     chan struct{}
	killOnce sync.Once
}

func NewNode(cfg Config) *Node {
	return &Node{Server: New(cfg), kill: make(chan struct{})}
}

// Serving says whether the node has taken the log and answers requests.
func (n *Node) Serving() bool { return n.serving.Load() && n.Leads() }

// Livez answers 200 once the state of the node can be read, and while node returns none yet; 503 when the state
// stays locked until the request ends, as at a prober's timeout.
func Livez(node func() *Node) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n := node(); n != nil {
			read := make(chan struct{})
			go func() {
				n.Stats()
				close(read)
			}()
			select {
			case <-read:
			case <-r.Context().Done():
				http.Error(w, "the state cannot be read", http.StatusServiceUnavailable)
				return
			}
		}
		_, _ = io.WriteString(w, "ok")
	})
}

// Alive answers the writer's sign of life, and 503 while node returns none yet or one that does not serve, whose lock has
// run out or that is stuck behind an append. It takes no lock that a long read or an append holds.
func Alive(node func() *Node) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := node()
		if n == nil || n.Ledger == nil || !n.Serving() {
			http.Error(w, "not the writer", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(n.Ledger.Sign())
	})
}

// pings has the server ping a connection it has heard nothing from for 30 s and close one that does not answer in 20,
// so the streams of a client whose process hangs or whose machine is gone end within a minute.
var pings = keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 20 * time.Second}

// Kill ends the node as a crash would: nothing is released, and what it was writing is left as it is.
func (n *Node) Kill() { n.killOnce.Do(func() { close(n.kill) }) }

// Serve runs the node on lis until ctx ends, which is a stop in order, until Kill, or until it is replaced.
func (n *Node) Serve(ctx context.Context, lis net.Listener) error {
	defer lis.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	killed := make(chan struct{})
	go func() {
		select {
		case <-n.kill:
			close(killed)
			cancel()
		case <-ctx.Done():
		}
	}()
	wasKilled := func() bool {
		select {
		case <-killed:
			return true
		default:
			return false
		}
	}
	stopped := func(err error) error {
		if !wasKilled() && ledger.Canceled(ctx, err) {
			return nil
		}
		return err
	}

	started := time.Now()
	if led := n.Ledger; led != nil {
		follow := func() {
			if err := led.Load(ctx, n.Server); err != nil && !ledger.Canceled(ctx, err) {
				n.Log.WarnContext(ctx, "the log cannot be followed", "err", err)
			}
			n.holdsPastTheQuota(ctx)
		}
		follow()
		err := led.Acquire(ctx, follow)
		if err == nil {
			err = led.Begin(ctx, n.Server)
		}
		if err != nil {
			if wasKilled() {
				led.Abandon()
			} else {
				led.Release(context.WithoutCancel(ctx))
			}
			return stopped(err)
		}
		n.holdsPastTheQuota(ctx)
		rev, keys, _, _, _ := n.Stats()
		n.Log.InfoContext(ctx, "writer", "term", led.Term(), "segment", led.Loaded(), "revision", rev, "keys", keys, "after", time.Since(started).Round(time.Millisecond))
	}

	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxRequestBytes + grpcOverheadBytes),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		grpc.KeepaliveParams(pings),
		// Windows that are set do not grow, so a write that waits for room holds 64 KiB and not all of its request.
		grpc.InitialWindowSize(64 << 10),
		grpc.InitialConnWindowSize(16 << 20),
	}
	if n.TLS != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(n.TLS)))
	}
	if m := n.GRPCMetrics; m != nil {
		opts = append(opts, grpc.ChainUnaryInterceptor(m.UnaryServerInterceptor()), grpc.ChainStreamInterceptor(m.StreamServerInterceptor()))
	}
	g := grpc.NewServer(opts...)
	n.Register(g)
	if m := n.GRPCMetrics; m != nil {
		m.InitializeMetrics(g)
	}
	go func() { _ = g.Serve(lis) }()
	n.serving.Store(true)

	err := n.Run(ctx)
	switch {
	case wasKilled():
		g.Stop()
		if n.Ledger != nil {
			n.Ledger.Abandon()
		}
		return errors.New("killed")
	case err == nil:
		quiet := make(chan struct{})
		go func() {
			// The drain answers nothing from the state. With the lock no longer kept a challenge that comes meanwhile stands,
			// so a node that is killed before its release is replaced as soon as one that was killed at once.
			if n.Ledger != nil {
				n.Ledger.Abandon()
			}
			g.GracefulStop()
			close(quiet)
		}()
		select {
		case <-quiet:
		case <-time.After(2 * time.Second):
		}
	}
	g.Stop()
	if n.Ledger != nil && !errors.Is(err, ledger.ErrFenced) {
		n.Ledger.Release(context.Background())
	}
	return err
}
