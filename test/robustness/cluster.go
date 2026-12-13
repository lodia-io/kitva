package robustness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"go.etcd.io/etcd/tests/v3/framework/e2e"
)

const Prefix = "r/"

const (
	LockTTL   = 1500 * time.Millisecond
	LockRenew = 500 * time.Millisecond

	restartAfter = 200 * time.Millisecond
	stopTimeout  = 10 * time.Second
	socketLimit  = 100
)

type Options struct {
	Processes          int
	CheckpointSegments int
	// Advertise has each process say in its lock where its admin port is, so that a standby asks the writer there;
	// without it a standby challenges it in the lock alone.
	Advertise bool
	Binary    string
	LogDir    string
}

type Cluster struct {
	Store *Store
	Front *Front
	Procs []*Process

	dir string
}

// Process is one kitva process, restarted by its supervisor if it ends while it is wanted.
type Process struct {
	Index int

	cluster *Cluster
	socket  string
	api     string
	admin   string
	args    []string
	binary  string
	logPath string

	mu     sync.Mutex
	cmd    *exec.Cmd
	exited chan struct{}
	wanted bool
	starts int
}

func NewCluster(opts Options) (*Cluster, error) {
	dir, err := os.MkdirTemp("", "kr")
	if err != nil {
		return nil, err
	}
	if n := len(filepath.Join(dir, "s0.sock")); n > socketLimit {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("the socket's path is %d bytes, more than a Unix socket takes: set TMPDIR to a shorter one", n)
	}
	ports, err := freePorts(2 * opts.Processes)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	c := &Cluster{Store: NewStore(opts.Processes), dir: dir}
	var api, readyz []string
	for i := range opts.Processes {
		p := &Process{
			Index:   i,
			cluster: c,
			socket:  filepath.Join(dir, "s"+strconv.Itoa(i)+".sock"),
			api:     "127.0.0.1:" + strconv.Itoa(ports[2*i]),
			admin:   "127.0.0.1:" + strconv.Itoa(ports[2*i+1]),
			binary:  opts.Binary,
			logPath: filepath.Join(opts.LogDir, "kitva-"+strconv.Itoa(i)+".log"),
		}
		p.args = []string{"run",
			"-listen", p.api, "-admin", p.admin,
			"-journal", "unix://" + p.socket + "?prefix=" + Prefix,
			"-lock-ttl", LockTTL.String(), "-lock-renew", LockRenew.String(),
		}
		if opts.Advertise {
			p.args = append(p.args, "-advertise", p.admin)
		}
		if opts.CheckpointSegments > 0 {
			p.args = append(p.args, "-checkpoint-segments", strconv.Itoa(opts.CheckpointSegments))
		}
		if err := c.Store.Serve(i, p.socket); err != nil {
			c.Close()
			return nil, err
		}
		c.Procs = append(c.Procs, p)
		api = append(api, p.api)
		readyz = append(readyz, "http://"+p.admin+"/readyz")
	}
	if c.Front, err = NewFront(api, readyz); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// freePorts picks ports below the ephemeral ranges of Linux (from 32768) and macOS (from 49152): a port taken from
// those could be given to a connection the test or kitva dials between the pick and kitva's bind.
func freePorts(n int) ([]int, error) {
	var listeners []net.Listener
	defer func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}()
	ports := make([]int, 0, n)
	for tries := 0; len(ports) < n; tries++ {
		if tries == 1000 {
			return nil, fmt.Errorf("%d free ports between %d and %d not found", n, firstPort, lastPort)
		}
		port := firstPort + rand.IntN(lastPort-firstPort+1)
		l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			continue
		}
		listeners = append(listeners, l)
		ports = append(ports, port)
	}
	return ports, nil
}

const firstPort, lastPort = 20000, 32767

func (c *Cluster) Start() error {
	for _, p := range c.Procs {
		if err := p.Start(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) Close() {
	for _, p := range c.Procs {
		p.Kill()
	}
	if c.Front != nil {
		c.Front.Close()
	}
	c.Store.Close()
	_ = os.RemoveAll(c.dir)
}

// Etcd is the cluster as etcd's code sees it: one member, the front. Any call that the front does not implement
// panics where it is made.
func (c *Cluster) Etcd() *e2e.EtcdProcessCluster {
	return &e2e.EtcdProcessCluster{Procs: []e2e.EtcdProcess{etcdFront{address: c.Front.Address()}}}
}

type etcdFront struct {
	e2e.EtcdProcess
	address string
}

func (f etcdFront) EndpointsGRPC() []string { return []string{f.address} }

func (c *Cluster) Writer(ctx context.Context) (*Process, error) {
	if err := c.Front.WaitReady(ctx); err != nil {
		return nil, err
	}
	for _, p := range c.Procs {
		if c.Front.Ready(p.Index) {
			return p, nil
		}
	}
	return nil, errors.New("the writer stopped answering before it was found")
}

func (c *Cluster) Standbys(p *Process) []*Process {
	var out []*Process
	for _, q := range c.Procs {
		if q != p {
			out = append(out, q)
		}
	}
	return out
}

// Start starts the process and keeps it running: if it ends, it starts again.
func (p *Process) Start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.wanted = true
	return p.spawn()
}

func (p *Process) spawn() error {
	logFile, err := os.OpenFile(p.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	p.starts++
	_, _ = fmt.Fprintf(logFile, "--- start %d of process %d at %s\n", p.starts, p.Index, time.Now().Format(time.RFC3339Nano))
	cmd := exec.CommandContext(context.Background(), p.binary, p.args...) //nolint:gosec // the binary is the one the test built or was given
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return err
	}
	exited := make(chan struct{})
	p.cmd, p.exited = cmd, exited
	go func() {
		err := cmd.Wait()
		_, _ = fmt.Fprintf(logFile, "--- exit: %v\n", err)
		_ = logFile.Close()
		close(exited)
		time.Sleep(restartAfter)
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.wanted && p.exited == exited {
			_ = p.spawn()
		}
	}()
	return nil
}

func (p *Process) Kill() {
	cmd, exited := p.down()
	if cmd == nil {
		return
	}
	_ = p.mark(sigkill)
	_ = cmd.Process.Kill()
	<-exited
}

func (p *Process) Stop() error {
	cmd, exited := p.down()
	if cmd == nil {
		return nil
	}
	if err := p.mark(sigterm); err != nil {
		return err
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-exited:
		return nil
	case <-time.After(stopTimeout):
		_ = p.mark(sigkill)
		_ = cmd.Process.Kill()
		<-exited
		return fmt.Errorf("process %d did not exit within %v of SIGTERM", p.Index, stopTimeout)
	}
}

func (p *Process) mark(line string) error {
	f, err := os.OpenFile(p.logPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(f, line)
	_ = f.Close()
	return err
}

func (p *Process) down() (*exec.Cmd, chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.wanted = false
	return p.cmd, p.exited
}

func (p *Process) Pause()  { p.signal(syscall.SIGSTOP) }
func (p *Process) Resume() { p.signal(syscall.SIGCONT) }

func (p *Process) signal(sig syscall.Signal) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil {
		_ = p.cmd.Process.Signal(sig)
	}
}

func (p *Process) Exited() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exited
}

func (p *Process) Checkpoint(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+p.admin+"/checkpoint", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("POST /checkpoint on process %d: %s: %s", p.Index, resp.Status, body)
	}
	return nil
}
