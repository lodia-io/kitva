package journaltest

import (
	"bytes"
	"encoding/binary"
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
		e.onceRound("a create of "+e.rel(key),
			func(j journal.Journal, data []byte) error {
				_, err := e.create(j, key, data)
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
		e.onceRound("an append of entry 1 of "+e.rel(log),
			func(j journal.Journal, data []byte) error { return e.appendEntry(j, log, 1, data) },
			func(j journal.Journal) ([]byte, error) { return e.read(j, log, 1) })
	}
}

func (e *env) onceRound(what string, write func(journal.Journal, []byte) error, read func(journal.Journal) ([]byte, error)) {
	type attempt struct {
		data []byte
		err  error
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
			data := e.data("writer")
			<-start
			call := now()
			err := write(e.client(g), data)
			attempts[g] = attempt{data, err, record(g, onceIn{data: string(data)}, onceOut{ok: err == nil}, call, now())}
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
		case a.err == nil:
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

// raise adds increments to slot g of the counter, each by a Get and a Replace under its tag. No one else writes
// slot g, so a refusal is settled by the next Get: the slot is one higher when the refused write was the goroutine's
// own.
func (e *env) raise(g int, key string, began time.Time) []porcupine.Operation {
	j := e.client(g)
	now := func() int64 { return time.Since(began).Nanoseconds() }
	var ops []porcupine.Operation
	seen, pending, pendingAt := 0, -1, 0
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
		if pending >= 0 {
			switch n {
			case pendingAt:
			case pendingAt + 1:
				ops[pending].Output = registerOut{ok: true}
			default:
				e.fail("slot %d of %s jumped from %d to %d", g, e.rel(key), pendingAt, n)
			}
			pending = -1
		}
		if n >= increments {
			return ops
		}
		v[g]++
		next := formatCounts(v)
		call = now()
		newTag, err := e.replace(j, key, next, tag)
		ret = now()
		ops = append(ops, porcupine.Operation{ClientId: g, Input: registerIn{replace: true, expected: string(data), data: string(next)}, Call: call, Output: registerOut{ok: err == nil}, Return: ret})
		switch {
		case err != nil:
			pending, pendingAt = len(ops)-1, n
		case newTag == tag:
			e.failAs("rule 7", "a replace of %s with other bytes answered the tag it was given", e.rel(key))
		default:
			seen = n + 1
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
		start   = make(chan struct{})
		done    atomic.Bool
	)
	defer func() {
		done.Store(true)
		reading.Wait()
	}()
	for g := range hotReaders {
		e.spawn(&reading, func() {
			<-start
			var last uint64
			for n := 0; n < 2000 && (n < 20 || !done.Load()); n++ {
				data, _, err := e.get(e.client(g), key)
				if err != nil {
					e.fail("%s is not found though nobody deleted it", e.rel(key))
				}
				seq := e.hotSeq(data)
				if seq < last {
					e.fail("a read returned write %d after one returned write %d", seq, last)
				}
				last = seq
			}
		})
	}
	close(start)
	for seq := uint64(1); seq <= hotWrites; seq++ {
		tag = e.mustReplace(e.a, key, hot(seq), tag, "replace")
	}
	done.Store(true)
	reading.Wait()
	e.abortIfFailed()
	for i := range 2 {
		data, _, err := e.get(e.client(i), key)
		if err != nil {
			e.fail("%s is not found though nobody deleted it", e.rel(key))
		}
		if seq := e.hotSeq(data); seq != hotWrites {
			e.fail("a read through client %d after write %d was answered returns write %d", i, hotWrites, seq)
		}
	}
}
