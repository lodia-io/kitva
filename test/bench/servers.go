package bench

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

type binaries struct{ kitva, etcd, benchmark string }

// build compiles Kitva as the image builds it, and etcd's server and its benchmark, which the tool lines of go.mod pin.
func build(ctx context.Context, repo, dir string) (binaries, error) {
	bins := binaries{kitva: filepath.Join(dir, "kitva"), etcd: filepath.Join(dir, "etcd"), benchmark: filepath.Join(dir, "benchmark")}
	for _, b := range []struct{ out, pkg, in string }{
		{bins.kitva, "./cmd/kitva", repo},
		{bins.etcd, "go.etcd.io/etcd/server/v3", "."},
		{bins.benchmark, "go.etcd.io/etcd/v3/tools/benchmark", "."},
	} {
		cmd := exec.CommandContext(ctx, "go", "build", "-trimpath", "-ldflags=-s -w", "-o", b.out, b.pkg) //nolint:gosec // the package is one of three this file names
		cmd.Dir = b.in
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			return bins, fmt.Errorf("go build %s: %w\n%s", b.pkg, err, out)
		}
	}
	return bins, nil
}

type kind int

const (
	kitvaMemory kind = iota // kitva run -memory
	kitvaMem                // kitva run -journal mem://
	kitvaFile               // kitva run -journal file://
	etcdNoFsync             // etcd --unsafe-no-fsync
	etcdFsync               // etcd
)

type server struct {
	key      string
	endpoint string
	admin    string
	journal  bool
	// reraises is whether the server ends by SIGTERM itself once it has shut down: etcd sends it to itself again, and Kitva exits 0.
	reraises bool
	pid      int
	dir      string
	log      string
	cmd      *exec.Cmd
	done     chan struct{}
	exit     error
}

// command returns the binary and the arguments that start a server of kind k, which listens on endpoint and, for another port it needs, on other: Kitva's admin port, etcd's peer port.
func command(bins binaries, k kind, endpoint, other, data string) (bin string, args []string) {
	kitva := []string{"run", "-listen", endpoint, "-admin", other}
	switch k {
	case kitvaMemory:
		return bins.kitva, slices.Concat(kitva, []string{"-memory"})
	case kitvaMem:
		return bins.kitva, slices.Concat(kitva, []string{"-journal", "mem://?prefix=bench/", "-lock-renew", restRenew.String()})
	case kitvaFile:
		return bins.kitva, slices.Concat(kitva, []string{"-journal", "file://" + data + "?prefix=bench/"})
	default:
		args = []string{
			"--name", "bench", "--data-dir", data, "--log-level", "error",
			"--listen-client-urls", "http://" + endpoint, "--advertise-client-urls", "http://" + endpoint,
			"--listen-peer-urls", "http://" + other, "--initial-advertise-peer-urls", "http://" + other, "--initial-cluster", "bench=http://" + other,
			"--quota-backend-bytes", strconv.Itoa(8 << 30),
		}
		if k == etcdNoFsync {
			args = append(args, "--unsafe-no-fsync")
		}
		return bins.etcd, args
	}
}

func prepare(bins binaries, dir, key string, k kind) (s *server, bin string, args []string, err error) {
	root, err := os.MkdirTemp(dir, key+"-")
	if err != nil {
		return nil, "", nil, err
	}
	addrs, err := ports.addrs(2)
	if err != nil {
		return nil, "", nil, err
	}
	s = &server{key: key, endpoint: addrs[0], dir: root, log: filepath.Join(root, "log"), done: make(chan struct{})}
	s.journal = k == kitvaMem || k == kitvaFile
	s.reraises = k == etcdNoFsync || k == etcdFsync
	if !s.reraises {
		s.admin = addrs[1]
	}
	data := filepath.Join(root, "data")
	if k == kitvaFile {
		if err := os.Mkdir(data, 0o700); err != nil {
			return nil, "", nil, err
		}
	}
	bin, args = command(bins, k, addrs[0], addrs[1], data)
	return s, bin, args, nil
}

func start(ctx context.Context, bins binaries, dir, key string, k kind) (*server, error) {
	s, bin, args, err := prepare(bins, dir, key, k)
	if err != nil {
		return nil, err
	}
	if err := s.launch(bin, args); err != nil {
		return nil, err
	}
	if err := s.waitReady(ctx); err != nil {
		_ = s.stop()
		return nil, err
	}
	return s, nil
}

func (s *server) launch(bin string, args []string) error {
	logFile, err := os.Create(s.log)
	if err != nil {
		return err
	}
	defer logFile.Close()
	s.cmd = exec.CommandContext(context.Background(), bin, args...) //nolint:gosec // the binary is one this run built
	s.cmd.Stdout, s.cmd.Stderr = logFile, logFile
	if err := s.cmd.Start(); err != nil {
		return err
	}
	s.pid = s.cmd.Process.Pid
	go func() {
		s.exit = s.cmd.Wait()
		close(s.done)
	}()
	return nil
}

// picker draws ports below the ephemeral ranges of Linux (from 32768) and macOS (from 49152), never one it drew before:
// an ephemeral port may go to a connection, and one drawn before to a server that has not bound it yet, before the
// server it is given to binds it.
type picker struct{ drawn map[int]bool }

var ports = picker{drawn: map[int]bool{}}

func (p *picker) addrs(n int) ([]string, error) {
	var addrs []string
	for tries := 0; len(addrs) < n; tries++ {
		if tries == 1000 {
			return nil, fmt.Errorf("%d free ports below 32768 not found", n)
		}
		port := 20000 + rand.IntN(32768-20000)
		if p.drawn[port] {
			continue
		}
		p.drawn[port] = true
		l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			continue
		}
		l.Close()
		addrs = append(addrs, l.Addr().String())
	}
	return addrs, nil
}

func (s *server) dial() (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{Endpoints: []string{s.endpoint}, DialTimeout: 10 * time.Second, Logger: zap.NewNop()})
}

func (s *server) waitReady(ctx context.Context) error {
	c, err := s.dial()
	if err != nil {
		return s.failure(err)
	}
	defer c.Close()
	deadline := time.Now().Add(time.Minute)
	for {
		select {
		case <-s.done:
			return s.failure(fmt.Errorf("exited before it served: %w", s.exit))
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := c.Get(rctx, "ready")
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return s.failure(fmt.Errorf("does not serve a read after a minute: %w", err))
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (s *server) alive() error {
	select {
	case <-s.done:
		return s.failure(fmt.Errorf("ended: %w", s.exit))
	default:
		return nil
	}
}

func (s *server) failure(err error) error {
	const most = 8 << 10
	text, _ := os.ReadFile(s.log)
	if len(text) > most {
		text = text[len(text)-most:]
	}
	return fmt.Errorf("%s: %w\nthe end of its log:\n%s", s.key, err, text)
}

var stopWithin = 30 * time.Second

func (s *server) stop() error {
	defer os.RemoveAll(s.dir)
	if err := s.alive(); err != nil {
		return err
	}
	_ = s.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-s.done:
	case <-time.After(stopWithin):
		_ = s.cmd.Process.Kill()
		<-s.done
		return s.failure(fmt.Errorf("did not end %v after SIGTERM", stopWithin))
	}
	if s.exit != nil && (!s.reraises || !endedBySigterm(s.exit)) {
		return s.failure(fmt.Errorf("ended with an error after SIGTERM: %w", s.exit))
	}
	return nil
}

func endedBySigterm(err error) bool {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return false
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	return ok && status.Signaled() && status.Signal() == syscall.SIGTERM
}
