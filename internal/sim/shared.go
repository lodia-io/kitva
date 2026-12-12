package sim

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
)

// Shared is a journal in memory that the ledgers of a test share, which checks on every call what no ledger may
// send: a replace under an empty tag, a trim of a log above the floor of the log's lock, and a delete of a branch's
// pin while the branch's lock carries a floor below its through. The probe's own logs, which have no lock, are not
// checked.
type Shared struct {
	*mem.Journal
	pinKey func(parent, child string) string

	mu     sync.Mutex
	broken []string
	landed func(mem.Call)
}

// NewShared returns an empty journal. pinKey names a branch's pin in its source as the ledger does; with nil, no
// delete of a pin is checked.
func NewShared(pinKey func(parent, child string) string) *Shared {
	s := &Shared{Journal: mem.New(), pinKey: pinKey}
	s.Before, s.After = s.check, s.after
	return s
}

// OnLanded calls f with every call that has taken effect, from now on; nil calls nothing.
func (s *Shared) OnLanded(f func(mem.Call)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.landed = f
}

// Broken returns what the checks found so far.
func (s *Shared) Broken() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.broken)
}

// Excuse drops what the checks found so far that starts with prefix, for a test that breaks a rule on purpose.
func (s *Shared) Excuse(prefix string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.broken = slices.DeleteFunc(s.broken, func(b string) bool { return strings.HasPrefix(b, prefix) })
}

// LockOf returns the lock under prefix as the journal holds it now, empty if there is none.
func (s *Shared) LockOf(prefix string) *kitvapb.Lock {
	lock := &kitvapb.Lock{}
	if data, _, err := s.Get(context.Background(), prefix+"lock"); err == nil {
		_ = protojson.Unmarshal(data, lock)
	}
	return lock
}

func (s *Shared) after(c mem.Call) error {
	s.mu.Lock()
	f := s.landed
	s.mu.Unlock()
	if f != nil {
		f(c)
	}
	return nil
}

func (s *Shared) breaks(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.broken = append(s.broken, fmt.Sprintf(format, args...))
}

func (s *Shared) check(c mem.Call) error {
	switch c.Op {
	case "replace":
		if c.Tag == "" {
			s.breaks("%s replaced under an empty tag", c.Keys[0])
		}
	case "delete":
		if s.pinKey == nil {
			return nil
		}
		for _, k := range c.Keys {
			if parent, _, ok := strings.CutLast(k, "pins/"); ok {
				s.checkPin(parent, k)
			}
		}
	case "trim":
		if strings.Contains(c.Log, "probe/") {
			return nil
		}
		floor := s.LockOf(c.Log).Floor
		for _, n := range c.Indexes {
			if n > floor {
				s.breaks("%s trimmed while %slock carries floor %d", entry(c.Log, n), c.Log, floor)
			}
		}
	}
	return nil
}

func (s *Shared) checkPin(parent, pin string) {
	keys, _ := s.List(context.Background(), "")
	for _, k := range keys {
		child, ok := strings.CutSuffix(k, "root")
		if !ok || s.pinKey(parent, child) != pin {
			continue
		}
		data, _, _ := s.Get(context.Background(), k)
		root := &kitvapb.Root{}
		_ = protojson.Unmarshal(data, root)
		if floor := s.LockOf(child).Floor; floor < root.Through {
			s.breaks("%s deleted while %slock carries floor %d, below through %d", pin, child, floor, root.Through)
		}
	}
}
