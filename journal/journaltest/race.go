package journaltest

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anishathalye/porcupine"

	"go.kitva.io/kitva/journal"
)

const (
	raceWriters = 8
	raceReaders = 2
	raceRounds  = 20
	counters    = 8
	increments  = 10
	hotReaders  = 6
	hotWrites   = 50
	hotSize     = 64 << 10
)

type onceIn struct {
	read bool
	data string
}

type onceOut struct {
	ok, found bool
	data      string
}

type onceState struct {
	present bool
	data    string
}

var onceModel = porcupine.Model{
	Init: func() any { return onceState{} },
	Step: func(state, input, output any) (bool, any) {
		s, in, out := state.(onceState), input.(onceIn), output.(onceOut)
		switch {
		case in.read:
			return out.found == s.present && (!out.found || out.data == s.data), s
		case s.present:
			return !out.ok, s
		}
		return out.ok, onceState{true, in.data}
	},
}

func createRace(e *env) {
	for round := range raceRounds {
		key := fmt.Sprintf("%sk%02d", e.dir, round)
		e.trackKey(key)
		e.onceRound("a create of "+e.rel(key),
			func(j journal.Journal, data []byte) error {
				_, err := e.createOnce(j, key, data)
				return err
			},
			func(j journal.Journal) ([]byte, error) {
				data, _, err := e.get(j, key)
				return data, err
			})
	}
}

func appendRace(e *env) {
	for round := range raceRounds {
		log := fmt.Sprintf("%sr%02d/", e.dir, round)
		e.trackEntry(log, 1)
		e.onceRound("an append of entry 1 of "+e.rel(log),
			func(j journal.Journal, data []byte) error { return j.Append(e.ctx, log, 1, data) },
			func(j journal.Journal) ([]byte, error) { return e.read(j, log, 1) })
	}
}

// onceRound races writers of one name beside readers. A writer's operation runs from its first send to the answer
// or the read that settles it; a refusal is settled by the bytes there at the end.
func (e *env) onceRound(what string, write func(journal.Journal, []byte) error, read func(journal.Journal) ([]byte, error)) {
	type attempt struct {
		data []byte
		won  bool
		op   int
	}
	var (
		writing, reading sync.WaitGroup
		mu               sync.Mutex
		history          []porcupine.Operation
		attempts         = make([]attempt, raceWriters)
		began            = time.Now()
		start            = make(chan struct{})
		done             atomic.Bool
	)
	now := func() int64 { return time.Since(began).Nanoseconds() }
	record := func(client int, in onceIn, out onceOut, call, ret int64) int {
		mu.Lock()
		defer mu.Unlock()
		history = append(history, porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret})
		return len(history) - 1
	}
	observe := func(client int, j journal.Journal) ([]byte, error) {
		call := now()
		data, err := read(j)
		record(client, onceIn{read: true}, onceOut{found: err == nil, data: string(data)}, call, now())
		return data, err
	}
	for g := range raceWriters {
		e.spawn(&writing, func() {
			j, data := e.client(g), e.data("writer")
			<-start
			call := now()
			won := e.settle(what, data, func() error { return write(j, data) }, func() ([]byte, error) { return observe(g, j) })
			attempts[g] = attempt{data, won, record(g, onceIn{data: string(data)}, onceOut{ok: won}, call, now())}
		})
	}
	for g := range raceReaders {
		e.spawn(&reading, func() {
			<-start
			for n := 0; n < 100 && (n < 5 || !done.Load()); n++ {
				_, _ = observe(raceWriters+g, e.client(g))
			}
		})
	}
	close(start)
	writing.Wait()
	done.Store(true)
	reading.Wait()
	e.abortIfFailed()

	var finals [2][]byte
	for i := range finals {
		data, err := observe(raceWriters+raceReaders+i, e.client(i))
		if err != nil {
			e.failAs("rules 3 and 9", "%s: every writer was answered, and reading through client %d finds nothing there", what, i)
		}
		finals[i] = data
	}
	if !bytes.Equal(finals[0], finals[1]) {
		e.fail("%s: the two clients read different bytes, %s", what, describe(finals[1], finals[0]))
	}
	var winners []int
	for g, a := range attempts {
		switch {
		case a.won:
			winners = append(winners, g)
		case bytes.Equal(a.data, finals[0]):
			winners = append(winners, g)
			history[a.op].Output = onceOut{ok: true}
		}
	}
	if len(winners) != 1 {
		e.fail("%s: %d of %d writers succeeded, want one; reading finds %s", what, len(winners), raceWriters, show(finals[0]))
	}
	if !bytes.Equal(attempts[winners[0]].data, finals[0]) {
		e.fail("%s: reading finds %s, which is not the winner's bytes", what, show(finals[0]))
	}
	e.linearizable(onceModel, history, what)
}

// settle sends a write of data, and reads after each answer that is not known: its own bytes there, the write won;
// another's, it lost; nothing, it is sent again. A refusal is returned as lost.
func (e *env) settle(what string, data []byte, write func() error, read func() ([]byte, error)) bool {
	for i, wait := 1, firstWait; ; i, wait = i+1, 2*wait {
		if err := e.sendOnce(what, write, journal.ErrRefused); !unknown(err) {
			return err == nil
		}
		e.pause(what, wait)
		if got, err := read(); err == nil {
			return bytes.Equal(got, data)
		}
		if i == sends {
			e.failAs("error", "%s is not known after %d sends, and reading finds nothing there", what, sends)
		}
	}
}

func (e *env) linearizable(model porcupine.Model, history []porcupine.Operation, what string) {
	switch porcupine.CheckOperationsTimeout(model, history, 30*time.Second) {
	case porcupine.Ok:
	case porcupine.Illegal:
		e.fail("%s: the history of %d operations is not linearizable", what, len(history))
	default:
		e.fail("%s: no verdict on the history of %d operations in 30 s", what, len(history))
	}
}

type registerIn struct {
	replace        bool
	expected, data string
}

type registerOut struct {
	ok   bool
	data string
}

func registerModel(initial string) porcupine.Model {
	return porcupine.Model{
		Init: func() any { return initial },
		Step: func(state, input, output any) (bool, any) {
			s, in, out := state.(string), input.(registerIn), output.(registerOut)
			switch {
			case !in.replace:
				return out.data == s, s
			case s == in.expected:
				return out.ok, in.data
			}
			return !out.ok, s
		},
	}
}

func formatCounts(v []int) []byte {
	parts := make([]string, len(v))
	for i, n := range v {
		parts[i] = strconv.Itoa(n)
	}
	return []byte(strings.Join(parts, " "))
}

func (e *env) parseCounts(key string, data []byte) []int {
	fields := strings.Fields(string(data))
	if len(fields) != counters {
		e.fail("%s holds %s, which the kit never wrote", e.rel(key), show(data))
	}
	v := make([]int, len(fields))
	for i, f := range fields {
		n, err := strconv.Atoi(f)
		if err != nil {
			e.fail("%s holds %s, which the kit never wrote", e.rel(key), show(data))
		}
		v[i] = n
	}
	return v
}

func replaceRace(e *env) {
	key := e.dir + "counter"
	initial := formatCounts(make([]int, counters))
	e.mustCreate(e.a, key, initial)
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		history []porcupine.Operation
		began   = time.Now()
		start   = make(chan struct{})
	)
	for g := range counters {
		e.spawn(&wg, func() {
			<-start
			ops := e.raise(g, key, began)
			mu.Lock()
			history = append(history, ops...)
			mu.Unlock()
		})
	}
	close(start)
	wg.Wait()
	e.abortIfFailed()

	want := slices.Repeat([]int{increments}, counters)
	for i := range 2 {
		call := time.Since(began).Nanoseconds()
		data, _, err := e.get(e.client(i), key)
		history = append(history, porcupine.Operation{ClientId: counters + i, Input: registerIn{}, Call: call, Output: registerOut{data: string(data)}, Return: time.Since(began).Nanoseconds()})
		if err != nil {
			e.fail("%s is not found though nobody deleted it", e.rel(key))
		}
		if got := e.parseCounts(key, data); !slices.Equal(got, want) {
			e.fail("%d goroutines raised the counter %d times each through two clients and it ends at %v, want %v: an increment was lost", counters, increments, got, want)
		}
	}
	e.linearizable(registerModel(string(initial)), history, "the replaces of "+e.rel(key))
}

// raise adds increments to slot g of the counter, each by a Get and a Replace under its tag, and returns the
// operations. No one else writes slot g, so the next Get settles a replace that was refused or not known: the slot
// one higher, it landed; the counter changed otherwise, it did not and never will, since bytes never repeat and its
// tag is never current again; nothing changed after an answer that is not known, it is sent again.
func (e *env) raise(g int, key string, began time.Time) []porcupine.Operation {
	j := e.client(g)
	what := "a replace of " + e.rel(key)
	now := func() int64 { return time.Since(began).Nanoseconds() }
	var ops []porcupine.Operation
	seen, lost, pending, at, sent, notKnown, wait := 0, 0, -1, 0, 0, false, firstWait
	for {
		call := now()
		data, tag, err := e.get(j, key)
		ret := now()
		if err != nil {
			e.fail("%s is not found though nobody deleted it", e.rel(key))
		}
		ops = append(ops, porcupine.Operation{ClientId: g, Input: registerIn{}, Call: call, Output: registerOut{data: string(data)}, Return: ret})
		v := e.parseCounts(key, data)
		n := v[g]
		if n < seen {
			e.fail("slot %d of %s reads %d after an increment to %d was answered", g, e.rel(key), n, seen)
		}
		resend := false
		if pending >= 0 {
			switch {
			case n == at+1:
				ops[pending].Output = registerOut{ok: true}
			case n != at:
				e.fail("slot %d of %s jumped from %d to %d", g, e.rel(key), at, n)
			case notKnown && string(data) == ops[pending].Input.(registerIn).expected:
				resend = true
			default:
				if lost++; lost > counters*increments {
					e.fail("slot %d of %s: %d replaces under the tag a get answered did not land, more than the other goroutines wrote", g, e.rel(key), lost)
				}
			}
			if !resend {
				if notKnown {
					ops[pending].Return = ret
				}
				pending = -1
			}
		}
		switch {
		case resend && sent == sends:
			e.failAs("error", "%s is not known after %d sends, and reading finds it unchanged", what, sends)
		case !resend && n >= increments:
			return ops
		case !resend:
			v[g]++
			pending, at, sent, wait = len(ops), n, 0, firstWait
			ops = append(ops, porcupine.Operation{ClientId: g, Input: registerIn{replace: true, expected: string(data), data: string(formatCounts(v))}, Call: now(), Output: registerOut{}})
		}
		var newTag string
		err = e.sendOnce(what, func() (err error) {
			newTag, err = e.replaceOnce(j, key, []byte(ops[pending].Input.(registerIn).data), tag)
			return err
		}, journal.ErrRefused)
		sent++
		switch {
		case err == nil && newTag == tag:
			e.failAs("rule 7", "a replace of %s with other bytes answered the tag it was given", e.rel(key))
		case err == nil:
			ops[pending].Output, ops[pending].Return = registerOut{ok: true}, now()
			seen, pending = at+1, -1
		case errors.Is(err, journal.ErrRefused):
			ops[pending].Return, notKnown = now(), false
		default:
			notKnown = true
			e.pause(what, wait)
			wait *= 2
		}
	}
}

func hot(seq uint64) []byte {
	p := bytes.Repeat([]byte{byte(1 + seq%250)}, hotSize)
	binary.BigEndian.PutUint64(p, seq)
	return p
}

func (e *env) hotSeq(data []byte) uint64 {
	if len(data) != hotSize {
		e.fail("a read returned %d bytes of an object that is always %d: it is cut", len(data), hotSize)
	}
	seq := binary.BigEndian.Uint64(data)
	if seq > hotWrites || bytes.Count(data[8:], []byte{byte(1 + seq%250)}) != hotSize-8 {
		e.fail("a read returned a mix of writes: the header of write %d over bytes of another", seq)
	}
	return seq
}

func readersBesideReplaces(e *env) {
	key := e.dir + "hot"
	tag := e.mustCreate(e.a, key, hot(0))
	var (
		reading sync.WaitGroup
		mu      sync.Mutex
		history []porcupine.Operation
		began   = time.Now()
		start   = make(chan struct{})
		done    atomic.Bool
	)
	now := func() int64 { return time.Since(began).Nanoseconds() }
	record := func(client int, in registerIn, out registerOut, call, ret int64) {
		mu.Lock()
		history = append(history, porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret})
		mu.Unlock()
	}
	observe := func(client int, j journal.Journal) {
		call := now()
		data, _, err := e.get(j, key)
		ret := now()
		if err != nil {
			e.fail("%s is not found though nobody deleted it", e.rel(key))
		}
		record(client, registerIn{}, registerOut{data: strconv.FormatUint(e.hotSeq(data), 10)}, call, ret)
	}
	// Only a failure of the check's own waits for the readers: after a journal's panic a lock it still holds may
	// keep them for ever.
	defer func() {
		done.Store(true)
		if r := recover(); r != nil {
			if _, ok := r.(abort); ok {
				reading.Wait()
			}
			panic(r)
		}
	}()
	for g := range hotReaders {
		e.spawn(&reading, func() {
			<-start
			for n := 0; n < 2000 && (n < 20 || !done.Load()); n++ {
				observe(1+g, e.client(g))
			}
		})
	}
	close(start)
	for seq := uint64(1); seq <= hotWrites; seq++ {
		call := now()
		tag = e.mustReplace(e.a, key, hot(seq), tag, "replace")
		record(0, registerIn{replace: true, expected: strconv.FormatUint(seq-1, 10), data: strconv.FormatUint(seq, 10)}, registerOut{ok: true}, call, now())
	}
	done.Store(true)
	reading.Wait()
	e.abortIfFailed()
	for i := range 2 {
		observe(1+hotReaders+i, e.client(i))
	}
	e.linearizable(registerModel("0"), history, "the replaces and reads of "+e.rel(key))
}
