// Package journaltest checks a journal against the rules of package journal.
//
// A provider runs the kit in its own tests:
//
//	journaltest.Run(t, func() journal.Journal { return open() })
//
// open is called twice and must return two clients of one store, so that a write through one is read through the
// other; a journal in memory returns the same value both times. The kit writes only under
// <prefix>journaltest/<random>/ and removes what it wrote, but for two things it cannot reach: a cancelled write that
// lands after the kit has ended, and whatever a journal stages outside that directory for a write that is never
// answered. A call whose answer is not known is sent again, four sends at most, as Kitva's probe does; one still not
// known ends its check with error, never with a rule. Rule 10, and rule 2 beyond a cancelled call, need the store's
// faults and a crash, which no client can cause: a provider tests them with a fake of its store.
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
	large  int
}

// Listed sets how many objects the listing check creates, 1,100 by default: more than one page of S3 and, at 1 KiB
// each, of DynamoDB. A provider's unit test against a fake that pages at fewer can lower it.
func Listed(n int) Option {
	return func(c *config) { c.listed = n }
}

// Result is what one check found, none if it passed. A failure starts with the rule it names, or with case or size
// for a check that is no rule's, with error for a call whose answer stayed not known or whose context ended, or with
// cleanup for what the kit may have left in the store.
type Result struct {
	Name   string
	Failed []string
}

type check struct {
	name string
	rule string
	run  func(*env)
}

// cancelled-calls runs first: a write it cancelled may land after its own cleanup, so the kit deletes its keys and
// entries once more after the last check.
var checks = []check{
	{"cancelled-calls", "rule 9", cancelledCalls},
	{"outcomes", "rule 1", outcomes},
	{"settled-refusals", "rule 3", settledRefusals},
	{"replace-of-missing", "rule 4", replaceOfMissing},
	{"absent-deletes", "rules 5 and 9", absentDeletes},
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
}

type kit struct {
	a, b      journal.Journal
	root      string
	listed    int
	large     int
	cancelled *env
}

func newKit(prefix string, open func() journal.Journal, opts []Option) *kit {
	c := config{listed: 1100, large: 8 << 20}
	for _, o := range opts {
		o(&c)
	}
	return &kit{a: open(), b: open(), root: fmt.Sprintf("%sjournaltest/%016x/", prefix, rand.Uint64()), listed: c.listed, large: c.large}
}

func (k *kit) run(ctx context.Context, c check) (failed []string) {
	e := &env{ctx: ctx, a: k.a, b: k.b, root: k.root, dir: k.root + c.name + "/", rule: c.rule, listed: k.listed, large: k.large, keys: map[string]bool{}, entries: map[string]map[uint64]bool{}, late: map[name][]write{}, tags: map[name]map[string][]byte{}, gone: map[name]bool{}}
	if c.name == checks[0].name {
		k.cancelled = e
	}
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

// sweep deletes once more what cancelled-calls wrote, and returns what it could not.
func (k *kit) sweep() []string {
	if k.cancelled == nil {
		return nil
	}
	k.cancelled.failures = nil
	k.cancelled.cleanup()
	return k.cancelled.failures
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
	for _, f := range k.sweep() {
		t.Error(f)
	}
}

// Test runs every check against the journals open returns, writing under prefix, and returns what each found.
func Test(ctx context.Context, prefix string, open func() journal.Journal, opts ...Option) []Result {
	k := newKit(prefix, open, opts)
	results := make([]Result, len(checks))
	for i, c := range checks {
		results[i] = Result{Name: c.name, Failed: k.run(ctx, c)}
	}
	results[0].Failed = append(results[0].Failed, k.sweep()...)
	return results
}
