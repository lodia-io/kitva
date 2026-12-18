package sim

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/kitvapb"
)

// Shared is a journal in memory that the ledgers of a test share, which checks on every call what no ledger may
// send: a replace under an empty tag, a trim of a log above the floor of the log's lock, a delete of a branch's pin
// while the branch's lock carries a floor below its through, and a checkpoint's header object created at or above the
// floor of its lock that does not read whole. The probe's own logs, which have no lock, are not
// checked. Of a write of a lock that takes effect it checks what it made of the version before: that the term and the
// floor do not go back, that a lock not released changes its holder only once it has carried a challenge for its whole
// validity, and that a challenge is written on a lock that carries none and changes nothing but challenger.
type Shared struct {
	*mem.Journal
	pinKey func(parent, child string) string

	mu     sync.Mutex
	broken []string
	landed func(mem.Call)

	// locks keeps one write of a lock at a time, and written is when the version each lock holds was written.
	locks   sync.Mutex
	written map[string]time.Time
}

// NewShared returns an empty journal. pinKey names a branch's pin in its source as the ledger does; with nil, no
// delete of a pin is checked.
func NewShared(pinKey func(parent, child string) string) *Shared {
	s := &Shared{Journal: mem.New(), pinKey: pinKey, written: map[string]time.Time{}}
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

func (s *Shared) Create(ctx context.Context, key string, data []byte) (string, error) {
	return s.write(key, data, func() (string, error) { return s.Journal.Create(ctx, key, data) })
}

func (s *Shared) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	return s.write(key, data, func() (string, error) { return s.Journal.Replace(ctx, key, data, tag) })
}

func (s *Shared) write(key string, data []byte, do func() (string, error)) (string, error) {
	prefix, ok := strings.CutSuffix(key, "lock")
	if !ok {
		return do()
	}
	s.locks.Lock()
	defer s.locks.Unlock()
	was := s.LockOf(prefix)
	tag, err := do()
	if err == nil {
		is := &kitvapb.Lock{}
		_ = protojson.Unmarshal(data, is)
		s.checkLock(key, was, is)
		s.written[key] = time.Now()
	}
	return tag, err
}

func (s *Shared) checkLock(key string, was, is *kitvapb.Lock) {
	if is.Term < was.Term {
		s.breaks("%s went back from term %d to %d", key, was.Term, is.Term)
	}
	if is.Floor < was.Floor {
		s.breaks("%s went back from floor %d to %d", key, was.Floor, is.Floor)
	}
	if was.Holder != "" && is.Holder != was.Holder && !was.Released {
		stood, validity := time.Since(s.written[key]), time.Duration(was.TtlMs)*time.Millisecond
		if was.Challenger == "" {
			s.breaks("%s was taken from a holder nobody had challenged", key)
		} else if stood < validity {
			s.breaks("%s was taken %v after its challenge, within its validity of %v", key, stood, validity)
		}
	}
	if is.Challenger != "" {
		if was.Challenger != "" {
			s.breaks("%s was challenged while it carried a challenge", key)
		}
		rest := proto.Clone(is).(*kitvapb.Lock)
		rest.Challenger = was.Challenger
		if !proto.Equal(rest, was) {
			s.breaks("%s was changed by its challenge from %v to %v", key, was, is)
		}
	}
}

func (s *Shared) after(c mem.Call) error {
	if c.Op == "create" {
		s.checkCheckpoint(c.Keys[0])
	}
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
