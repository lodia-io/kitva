package bench

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	memoryCommand  = "K run -listen 127.0.0.1:1 -admin 127.0.0.1:2 -memory"
	memCommand     = "K run -listen 127.0.0.1:1 -admin 127.0.0.1:2 -journal mem://?prefix=bench/ -lock-renew 2s"
	fileCommand    = "K run -listen 127.0.0.1:1 -admin 127.0.0.1:2 -journal file:///d?prefix=bench/"
	etcdCommand    = "E --name bench --data-dir /d --log-level error --listen-client-urls http://127.0.0.1:1 --advertise-client-urls http://127.0.0.1:1 --listen-peer-urls http://127.0.0.1:2 --initial-advertise-peer-urls http://127.0.0.1:2 --initial-cluster bench=http://127.0.0.1:2 --quota-backend-bytes 8589934592"
	noFsyncCommand = etcdCommand + " --unsafe-no-fsync"
)

func commandOf(k kind) string {
	bin, args := command(binaries{kitva: "K", etcd: "E", benchmark: "B"}, k, "127.0.0.1:1", "127.0.0.1:2", "/d")
	return bin + " " + strings.Join(args, " ")
}

func TestEachKindOfServerStartsWithItsArguments(t *testing.T) {
	for k, want := range map[kind]string{
		kitvaMemory: memoryCommand,
		kitvaMem:    memCommand,
		kitvaFile:   fileCommand,
		etcdFsync:   etcdCommand,
		etcdNoFsync: noFsyncCommand,
	} {
		if got := commandOf(k); got != want {
			t.Errorf("kind %d: got\n%s\nwant\n%s", k, got, want)
		}
	}
}

func TestAServerIsPreparedUnderTheDirectoryItIsGivenAndKnowsWhatItIs(t *testing.T) {
	for _, c := range []struct {
		name                                 string
		k                                    kind
		admin, journal, reraises, hasDataDir bool
	}{
		{"-memory", kitvaMemory, true, false, false, false},
		{"mem://", kitvaMem, true, true, false, false},
		{"file://", kitvaFile, true, true, false, true},
		{"etcd with no fsync", etcdNoFsync, false, false, true, false},
		{"etcd", etcdFsync, false, false, true, false},
	} {
		dir := t.TempDir()
		s, _, args, err := prepare(binaries{}, dir, "key", c.k)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if filepath.Dir(s.dir) != dir || filepath.Dir(s.log) != s.dir {
			t.Errorf("%s: its directory is %s and its log %s, want them under %s", c.name, s.dir, s.log, dir)
		}
		if (s.admin != "") != c.admin || s.journal != c.journal || s.reraises != c.reraises {
			t.Errorf("%s: admin %q, journal %v, reraises %v", c.name, s.admin, s.journal, s.reraises)
		}
		if s.admin != "" && s.admin == s.endpoint {
			t.Errorf("%s: the admin port is the endpoint %s", c.name, s.endpoint)
		}
		data := filepath.Join(s.dir, "data")
		if _, err := os.Stat(data); (err == nil) != c.hasDataDir {
			t.Errorf("%s: the data directory exists %v", c.name, err == nil)
		}
		if c.k == kitvaFile && !strings.Contains(strings.Join(args, " "), "file://"+data+"?prefix=bench/") {
			t.Errorf("%s: the arguments %v do not name %s", c.name, args, data)
		}
	}
}

func helper(t *testing.T, mode string) *server {
	t.Helper()
	t.Setenv(helperMode, mode)
	dir := t.TempDir()
	s := &server{key: "helper", endpoint: "127.0.0.1:1", dir: dir, log: filepath.Join(dir, "log"), done: make(chan struct{})}
	if err := s.launch(os.Args[0], nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = s.cmd.Process.Kill()
		<-s.done
	})
	return s
}

func ready(t *testing.T, s *server) {
	t.Helper()
	for range 500 {
		if text, _ := os.ReadFile(s.log); strings.Contains(string(text), "ready") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the helper is not ready after 5 s")
}

func TestAServerThatEndsInOrderAfterSigtermStopsWithoutError(t *testing.T) {
	s := helper(t, "ends")
	ready(t, s)
	if err := s.stop(); err != nil {
		t.Error(err)
	}
}

func TestAServerThatEndsBySigtermItselfIsStoppedInOrderOnlyIfItIsEtcd(t *testing.T) {
	s := helper(t, "reraises")
	ready(t, s)
	s.reraises = true
	if err := s.stop(); err != nil {
		t.Errorf("etcd's end by its own signal: %v", err)
	}

	k := helper(t, "reraises")
	ready(t, k)
	if err := k.stop(); err == nil || !strings.Contains(err.Error(), "terminated") {
		t.Errorf("Kitva's end by a signal is not an end in order: %v", err)
	}
}

func TestAServerThatDoesNotEndAfterSigtermIsKilledAndIsAnError(t *testing.T) {
	old := stopWithin
	stopWithin = 300 * time.Millisecond
	t.Cleanup(func() { stopWithin = old })
	s := helper(t, "ignores")
	ready(t, s)
	err := s.stop()
	if err == nil || !strings.Contains(err.Error(), "did not end 300ms after SIGTERM") {
		t.Errorf("got %v", err)
	}
}

func TestAServerThatDiedFailsTheRunWithItsLog(t *testing.T) {
	s := helper(t, "dies")
	<-s.done
	if err := s.alive(); err == nil || !strings.Contains(err.Error(), "helper: ended: exit status 3") || !strings.Contains(err.Error(), "the helper's last words") {
		t.Errorf("alive: got %v", err)
	}
	if err := s.stop(); err == nil || !strings.Contains(err.Error(), "the helper's last words") {
		t.Errorf("stop: got %v", err)
	}
}

func TestAServerThatDiesBeforeItServesFailsTheStartWithItsLog(t *testing.T) {
	s := helper(t, "dies")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err := s.waitReady(ctx)
	if err == nil || !strings.Contains(err.Error(), "exited before it served") || !strings.Contains(err.Error(), "the helper's last words") {
		t.Errorf("got %v", err)
	}
}

func TestAServerThatLivesHasNoFailure(t *testing.T) {
	s := helper(t, "ends")
	ready(t, s)
	if err := s.alive(); err != nil {
		t.Error(err)
	}
}

func TestFreeAddrsAreNeverDrawnTwiceAndBelowTheEphemeralRanges(t *testing.T) {
	p := picker{drawn: map[int]bool{}}
	seen := map[string]bool{}
	for port := 20000; port < 32768; port += 50 {
		addr := "127.0.0.1:" + strconv.Itoa(port)
		if l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", addr); err == nil {
			t.Cleanup(func() { l.Close() })
			seen[addr] = true
		}
	}
	for range 500 {
		addrs, err := p.addrs(2)
		if err != nil {
			t.Fatal(err)
		}
		for _, addr := range addrs {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				t.Fatal(err)
			}
			if n, _ := strconv.Atoi(port); seen[addr] || host != "127.0.0.1" || n < 20000 || n >= 32768 {
				t.Fatalf("%s drawn, among %d ports held or drawn before", addr, len(seen))
			}
			seen[addr] = true
		}
	}
}
