// Package journaltest checks a journal against the rules of package journal.
//
// A provider runs the kit in its own tests:
//
//	journaltest.Run(t, func() journal.Journal { return open() })
//
// open is called twice and must return two clients of one store, so that a write through one is read through the
// other; a journal in memory returns the same value both times. The kit writes only under
// <prefix>journaltest/<random>/ and removes what it wrote, but for two things it cannot reach: a write, cancelled or
// answered not known, that lands after the kit has ended, and whatever a journal stages outside that directory for a
// write that is never answered. The kit passes a journal's panic on in the goroutine it came in and removes nothing
// after it, so what it wrote stays under that directory, and a check's other goroutines may still be in a call or
// make more; so it does after a call that ends the goroutine of a check as t.Fatal does. A journal ends no goroutine
// a check started: testing allows t.FailNow and t.SkipNow only on the goroutine of their own test, and after one the
// kit's verdict means nothing. A call whose answer is not known is sent again, four sends at most, as Kitva's probe
// does; one still not known ends its check with error, never with a rule. A write whose answer was not known may
// still land later, on a name its check has since removed or written again, and what it leaves there can look like a
// rule broken: what a check finds after such an answer is an error that holds the finding, never a rule, so that
// check gives the journal no verdict. create-race, append-race and replace-race settle the writes they race by
// reading and keep a model of those calls, so what they find after one of them keeps its rule. Rule 10, and rule 2
// beyond a cancelled call, need the store's faults and a crash, which no client can cause: a provider tests them with
// a fake of its store.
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

// Result is what one check found, none if it passed. A failure starts with the rule it names, or with case, length
// or size for a check that is no rule's, with error for a call whose answer stayed not known or whose context ended
// and for what the check found after a write whose answer was not known, or with cleanup for what the kit may have
// left in the store.
type Result struct {
	Name   string
	Failed []string
}

type check struct {
	name string
	rule string
	run  func(*env)
}

// A write cancelled or answered not known may land after its check has removed what it wrote, so the kit deletes
// every check's keys and entries once more after the last check. cancelled-calls runs first, which gives its writes
// the longest time to land before that.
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
	{"names-of-300-bytes", "length", namesOf300Bytes},
	{"second-writes", "rules 1 and 9", secondWrites},
	{"object-of-400kib", "size", objectOf400KiB},
	{"bodies-of-8mib", "size", bodiesOf8MiB},
}

type kit struct {
	a, b   journal.Journal
	root   string
	listed int
	large  int
	ran    []*env
}

func newKit(prefix string, open func() journal.Journal, opts []Option) *kit {
	c := config{listed: 1100, large: 8 << 20}
	for _, o := range opts {
		o(&c)
	}
	return &kit{a: open(), b: open(), root: fmt.Sprintf("%sjournaltest/%016x/", prefix, rand.Uint64()), listed: c.listed, large: c.large}
}

func (k *kit) run(ctx context.Context, c check) []string {
	e := &env{ctx: ctx, a: k.a, b: k.b, root: k.root, dir: k.root + c.name + "/", rule: c.rule, listed: k.listed, large: k.large, keys: map[string]bool{}, entries: map[string]map[uint64]bool{}}
	k.ran = append(k.ran, e)
	k.try(c, e)
	found := e.failures
	e.cleanup()
	return found
}

func (k *kit) try(c check, e *env) {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(abort); !ok {
				panic(r)
			}
		}
	}()
	c.run(e)
}

// sweep deletes once more what each check wrote and returns, in the order the checks ran, what it could not.
func (k *kit) sweep() [][]string {
	left := make([][]string, len(k.ran))
	for i, e := range k.ran {
		e.failures = nil
		e.cleanup()
		left[i] = e.failures
	}
	return left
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
	for _, left := range k.sweep() {
		for _, f := range left {
			t.Error(f)
		}
	}
}

// Test runs every check against the journals open returns, writing under prefix, which is at most 128 bytes in segments
// of at most journal.MaxSegment, and returns what each found.
func Test(ctx context.Context, prefix string, open func() journal.Journal, opts ...Option) []Result {
	k := newKit(prefix, open, opts)
	results := make([]Result, len(checks))
	for i, c := range checks {
		results[i] = Result{Name: c.name, Failed: k.run(ctx, c)}
	}
	for i, left := range k.sweep() {
		results[i].Failed = append(results[i].Failed, left...)
	}
	return results
}
