package file

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"go.kitva.io/kitva/journal"
)

type held map[uint64]string

func holds(t *testing.T, j *Journal, to uint64) held {
	t.Helper()
	got := held{}
	for index := uint64(1); index <= to; index++ {
		data, err := j.Read(t.Context(), "t/", index)
		if err == nil {
			got[index] = string(data)
		} else if !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("a read of %d answered %v", index, err)
		}
	}
	return got
}

func randomValue(r *rand.Rand, index uint64) string {
	b := fmt.Appendf(nil, "%d:", index)
	for range r.IntN(6) {
		b = append(b, bytes.Repeat([]byte{[]byte{'x', 'y', 0}[r.IntN(3)]}, []int{10, 400, 700, 3000}[r.IntN(4)])...)
	}
	return string(b)
}

func TestACrashAtAnyStepLeavesWhatWasAnsweredAndALogThatGoesOn(t *testing.T) {
	for seed := range uint64(3) {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			t.Parallel()
			crashAtEveryStep(t, seed)
		})
	}
}

func crashAtEveryStep(t *testing.T, seed uint64) {
	const calls, last = 20, 20
	r := rand.New(rand.NewPCG(seed, 1))
	d := newSimDisk(t, rand.New(rand.NewPCG(seed, 2)), 8<<10, 2<<10)
	crashes, landed := 0, 0
	var before, after held
	begun := false
	crash := func(call sysCall) error {
		for _, power := range []bool{false, true, true} {
			crashes++
			left := d.clone(r)
			if power {
				left.cutPower()
			}
			at := fmt.Sprintf("before %v, with the power cut %v", call, power)
			j := left.open("", nil)
			got := holds(t, j, last)
			switch {
			case maps.Equal(got, before):
			case maps.Equal(got, after) && begun:
				landed++
			default:
				t.Fatalf("%s: the log holds %v; it held %v, and %v once the call was done", at, indexes(got), indexes(before), indexes(after))
			}
			got[last] = "after the crash"
			if err := j.Append(t.Context(), "t/", last, []byte(got[last])); err != nil {
				t.Fatalf("%s: the next append answered %v", at, err)
			}
			if again := holds(t, left.open("", nil), last); !maps.Equal(again, got) {
				t.Fatalf("%s: after another append the log holds %v, not %v", at, indexes(again), indexes(got))
			}
		}
		begun = true
		return nil
	}
	j := d.open("", crash)
	after = held{}
	next := uint64(1)
	for range calls {
		before, begun = maps.Clone(after), false
		if next < 4 || r.IntN(4) > 0 {
			after[next] = randomValue(r, next)
			if err := j.Append(t.Context(), "t/", next, []byte(after[next])); err != nil {
				t.Fatal(err)
			}
			next++
			continue
		}
		var trim []uint64
		for index := range next - r.Uint64N(3) {
			if index%5 != 1 || r.IntN(3) == 0 {
				trim = append(trim, index)
				delete(after, index)
			}
		}
		if err := j.Trim(t.Context(), "t/", trim...); err != nil {
			t.Fatal(err)
		}
	}
	before = maps.Clone(after)
	_ = crash(sysCall{op: "nothing more"})
	t.Logf("%d crashes, of which %d left the call cut short done", crashes, landed)
	if landed == 0 || landed == crashes {
		t.Errorf("of %d crashes %d left the call cut short done", crashes, landed)
	}
}

func indexes(h held) []uint64 { return slices.Sorted(maps.Keys(h)) }
