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
// known ends its check with error, never with a rule. A write whose answer was not known may still land later, on a
// name its check has since removed or written again, and what it leaves there can look like a rule broken: a check
// that fails after such an answer runs again under other names, three times at most, and then ends with error, so a
// journal that answers not known in every try gets no verdict from that check. Rule 10, and rule 2 beyond a cancelled
// call, need the store's faults and a crash, which no client can cause: a provider tests them with a fake of its
// store.
//
// A binary with no testing.T calls Test, which returns what failed.
package journaltest

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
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
// or size for a check that is no rule's, with error for a call whose answer stayed not known or whose context ended,
// or with cleanup for what the kit may have left in the store. Retried is what each try found that was run again,
// whatever the last one found: a failure that comes and goes beside answers not known is the provider's to explain.
type Result struct {
	Name    string
	Failed  []string
	Retried []string
}

type check struct {
	name string
	rule string
	run  func(*env)
}

// cancelled-calls runs first: a write it cancelled may land after its own cleanup, so the kit deletes its keys and
// entries once more after the last check, as it does those of a try with a write whose answer was not known.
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

const tries = 3

type kit struct {
	a, b   journal.Journal
	root   string
	listed int
	large  int
	swept  []*env
}

func newKit(prefix string, open func() journal.Journal, opts []Option) *kit {
	c := config{listed: 1100, large: 8 << 20}
	for _, o := range opts {
		o(&c)
	}
	return &kit{a: open(), b: open(), root: fmt.Sprintf("%sjournaltest/%016x/", prefix, rand.Uint64()), listed: c.listed, large: c.large}
}

func (k *kit) run(ctx context.Context, c check) (failed, retried []string) {
	var left []string
	for try := 1; ; try++ {
		dir := k.root + c.name + "/"
		if try > 1 {
			dir = fmt.Sprintf("%s%s-%d/", k.root, c.name, try)
		}
		e := &env{ctx: ctx, a: k.a, b: k.b, root: k.root, dir: dir, rule: c.rule, listed: k.listed, large: k.large, keys: map[string]bool{}, entries: map[string]map[uint64]bool{}}
		k.try(c, e)
		found := e.failures
		e.failures = nil
		e.cleanup()
		left = append(left, e.failures...)
		late := e.late.Load()
		if late || c.name == checks[0].name {
			k.swept = append(k.swept, e)
		}
		switch {
		case len(found) == 0 || !late || ctx.Err() != nil:
			return append(found, left...), retried
		case try == tries:
			for _, f := range found {
				if !strings.HasPrefix(f, "error: ") {
					f = fmt.Sprintf("error: in each of %d tries, after a write whose answer was not known: %s", tries, f)
				}
				failed = append(failed, f)
			}
			return append(failed, left...), retried
		}
		for _, f := range found {
			retried = append(retried, fmt.Sprintf("try %d: %s", try, f))
		}
	}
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

// sweep deletes once more what cancelled-calls and each try with a write not known wrote, and returns what it could
// not.
func (k *kit) sweep() (failed []string) {
	for _, e := range k.swept {
		e.failures = nil
		e.cleanup()
		failed = append(failed, e.failures...)
	}
	return failed
}

// Run runs every check as a subtest of t.
func Run(t *testing.T, open func() journal.Journal, opts ...Option) {
	k := newKit("", open, opts)
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) {
			failed, retried := k.run(t.Context(), c)
			for _, f := range retried {
				t.Log(f)
			}
			for _, f := range failed {
				t.Error(f)
			}
		})
	}
	for _, f := range k.sweep() {
		t.Error(f)
	}
}

// Test runs every check against the journals open returns, writing under prefix, which is at most
// journal.MaxSegment bytes, and returns what each found.
func Test(ctx context.Context, prefix string, open func() journal.Journal, opts ...Option) []Result {
	k := newKit(prefix, open, opts)
	results := make([]Result, len(checks))
	for i, c := range checks {
		results[i].Name = c.name
		results[i].Failed, results[i].Retried = k.run(ctx, c)
	}
	results[0].Failed = append(results[0].Failed, k.sweep()...)
	return results
}
