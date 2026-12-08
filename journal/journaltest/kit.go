// Package journaltest checks a journal against the rules of package journal.
//
// A provider runs the kit in its own tests:
//
//	journaltest.Run(t, func() journal.Journal { return open() })
//
// open is called twice and must return two clients of one store, so that a write through one is read through the
// other; a journal in memory returns the same value both times. The kit writes only under
// <prefix>journaltest/<random>/ and removes what it wrote. Rule 10, and rule 2 beyond a cancelled call, need the
// store's faults and a crash, which no client can cause: a provider tests them with a fake of its store.
//
// A binary with no testing.T calls Test, which returns what failed.
package journaltest

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"go.kitva.io/kitva/journal"
)

// Option changes how the kit runs.
type Option func(*config)

type config struct {
	listed int
}

// Listed sets how many objects the listing check creates, 1,100 by default: more than one page of S3 and, at 1 KiB
// each, of DynamoDB. A provider's unit test against a fake that pages at fewer can lower it.
func Listed(n int) Option {
	return func(c *config) { c.listed = n }
}

// Result is what one check found, none if it passed. A failure starts with the rule it names, or with case or size
// for a check that is no rule's, or with error for a call that failed where an answer was due.
type Result struct {
	Name   string
	Failed []string
}

type check struct {
	name string
	rule string
	run  func(*env)
}

var checks = []check{
	{"outcomes", "rule 1", outcomes},
	{"settled-refusals", "rule 3", settledRefusals},
	{"replace-of-missing", "rule 4", replaceOfMissing},
	{"absent-deletes", "rule 5", absentDeletes},
	{"tags", "rule 7", tags},
	{"listing", "rule 8", listing},
	{"seen-through-the-other", "rule 9", seenThroughTheOther},
	{"create-race", "rules 9 and 12", createRace},
	{"append-race", "rules 9 and 12", appendRace},
	{"replace-race", "rules 9 and 12", replaceRace},
	{"readers-beside-replaces", "rules 9 and 12", readersBesideReplaces},
	{"entries-apart", "rule 11", entriesApart},
	{"names-in-case", "case", namesInCase},
	{"second-writes", "rules 1 and 9", secondWrites},
	{"object-of-400kib", "size", objectOf400KiB},
	{"bodies-of-8mib", "size", bodiesOf8MiB},
	{"cancelled-writes", "rule 9", cancelledWrites},
}

type kit struct {
	a, b   journal.Journal
	root   string
	listed int
}

func newKit(prefix string, open func() journal.Journal, opts []Option) *kit {
	c := config{listed: 1100}
	for _, o := range opts {
		o(&c)
	}
	return &kit{a: open(), b: open(), root: fmt.Sprintf("%sjournaltest/%016x/", prefix, rand.Uint64()), listed: c.listed}
}

func (k *kit) run(ctx context.Context, c check) (failed []string) {
	e := &env{ctx: ctx, a: k.a, b: k.b, root: k.root, dir: k.root + c.name + "/", rule: c.rule, listed: k.listed, entries: map[string][]uint64{}}
	defer func() {
		e.cleanup()
		failed = e.failures
	}()
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(abort); !ok {
				panic(r)
			}
		}
	}()
	c.run(e)
	return
}

// Run runs every check as a subtest of t.
func Run(t *testing.T, open func() journal.Journal, opts ...Option) {
	k := newKit("", open, opts)
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) {
			for _, f := range k.run(t.Context(), c) {
				t.Error(f)
			}
		})
	}
}

// Test runs every check against the journals open returns, writing under prefix, and returns what each found.
func Test(ctx context.Context, prefix string, open func() journal.Journal, opts ...Option) []Result {
	k := newKit(prefix, open, opts)
	results := make([]Result, len(checks))
	for i, c := range checks {
		results[i] = Result{Name: c.name, Failed: k.run(ctx, c)}
	}
	return results
}
