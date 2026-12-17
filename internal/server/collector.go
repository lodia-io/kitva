package server

import (
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// collector is how often Go collects, which is the process's and not a server's: one process may run many servers.
var collector struct {
	mu       sync.Mutex
	starting int
	large    atomic.Bool
	percent  int
}

var setGCPercent = debug.SetGCPercent

// pace has Go collect after a growth of 20 % while a start reads and once a server's versions weighed more than its
// history's least size, since beside a large state the garbage may weigh as much as the state, and at Go's 100 %
// otherwise, which costs a small state less time. A GOGC in the environment is left as it is. It runs under
// collector.mu.
func pace() {
	percent := 100
	if collector.starting > 0 || collector.large.Load() {
		percent = 20
	}
	if percent != collector.percent && os.Getenv("GOGC") == "" {
		collector.percent = percent
		setGCPercent(percent)
	}
}

// starting has Go collect sooner while a start reads, until the function it returns is called.
func starting() (done func()) {
	collector.mu.Lock()
	collector.starting++
	pace()
	collector.mu.Unlock()
	return func() {
		collector.mu.Lock()
		collector.starting--
		pace()
		collector.mu.Unlock()
	}
}

// weighed has Go collect sooner until the process ends once the versions weigh more than the history's least size. It
// runs under mu.
func (s *Server) weighed() {
	if collector.large.Load() {
		return
	}
	if live, history := s.kv.Weights(); live+history <= s.least() {
		return
	}
	collector.mu.Lock()
	collector.large.Store(true)
	pace()
	collector.mu.Unlock()
}
