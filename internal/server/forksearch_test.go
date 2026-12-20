package server

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/internal/sim"
	"go.kitva.io/kitva/journal"
)

const (
	simForkWrites  = 6
	simForkAfter   = 2
	simForkLatest  = 400*time.Millisecond + simApart/4
	simChildWrites = 3
	simChildValues = 1000
)

func TestAForkBesideItsSource(t *testing.T) {
	for _, c := range []struct {
		name      string
		after     time.Duration
		steps     int
		schedules []int
	}{
		{"a node starts with it", 0, 107, []int{1, 475, 140_000}},
		{"a node starts 100ms after it", 100 * time.Millisecond, 107, []int{1, 460, 135_000}},
		{"a node starts 1s after it", time.Second, 116, []int{1, 510, 150_000}},
	} {
		t.Run(c.name, func(t *testing.T) {
			sim.Explore(t, sim.Options{Depth: 1, Stall: simStall, Steps: c.steps, Schedules: c.schedules}, func(r *sim.Run) { aForkBesideItsSource(r, c.after) })
		})
	}
}

type forking struct {
	r      *sim.Run
	store  *sim.Shared
	source *world
	child  *world
	start  chan struct{}
	ended  chan struct{}

	mu       sync.Mutex
	acked    int64
	behind   bool
	claimed  bool
	finished bool
	at       uint64
	damaged  bool
	objects  []string
	killed   bool
	forked   *ledger.Forked
	err      error
}

func aForkBesideItsSource(r *sim.Run, after time.Duration) {
	store := sim.NewShared()
	f := &forking{r: r, store: store, source: newWorld(r, store, "t/", "S"), child: newWorld(r, store, "x/", "X"), start: make(chan struct{}), ended: make(chan struct{})}
	f.child.value, f.child.base = simChildValues, f.base
	f.before()
	r.Observe(f.observe)

	go f.source.supervise(f.source.slots[0])
	f.source.clients.Add(1)
	go f.client(f.source, simForkWrites)
	go func() {
		latest := time.NewTimer(simForkLatest)
		defer latest.Stop()
		select {
		case <-f.start:
		case <-latest.C:
		}
		go f.fork()
		if after > 0 {
			time.Sleep(after + simApart/8)
		}
		f.child.supervise(f.child.slots[0])
	}()
	f.child.clients.Add(1)
	go f.client(f.child, simChildWrites)
	for i, w := range []*world{f.source, f.child} {
		w.readers.Add(1)
		go w.reader(3+i, w.slots[0])
	}

	finished := make(chan struct{})
	go func() {
		f.source.clients.Wait()
		f.child.clients.Wait()
		<-f.ended
		close(finished)
	}()
	bound := time.NewTimer(simWorkload)
	select {
	case <-finished:
	case <-bound.C:
		r.Logf("the workload did not finish within %v", simWorkload)
	}
	bound.Stop()
	for _, w := range []*world{f.source, f.child} {
		w.mu.Lock()
		w.over = true
		w.mu.Unlock()
	}
	if r.Default() {
		f.checkShape()
	}
	f.heal()
	for _, w := range []*world{f.source, f.child} {
		w.end()
		w.readers.Wait()
	}
	f.check()
}

func (f *forking) before() {
	w := f.source
	led, err := ledger.Open(context.Background(), ledger.Config{Journal: w.log, Prefix: w.prefix, TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Deadline: simDeadline, PartBytes: 1, Log: testLog()})
	if err != nil {
		f.r.Errorf("the source does not open: %v", err)
		return
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	n := NewNode(Config{Ledger: led, Log: testLog(), CheckpointSegments: 1 << 30})
	ended := make(chan error, 1)
	go func() { ended <- n.Serve(ctx, &quietListener{closed: make(chan struct{})}) }()
	for serving := false; !serving; serving = n.serving.Load() {
		time.Sleep(time.Millisecond)
	}
	for i := 1; i <= 3; i++ {
		v, rev, err := w.read(0, n)
		if err != nil || w.cas(0, n, v, rev) != i {
			f.r.Errorf("the source's write %d failed after a read that answered %v", i, err)
		}
		if i == 2 {
			if err := n.Checkpoint(ctx); err != nil {
				f.r.Errorf("the source's first checkpoint: %v", err)
			}
		}
	}
	stop()
	if err := <-ended; err != nil {
		f.r.Errorf("the source's first node ended with %v", err)
	}
	w.mu.Lock()
	w.acked = 0
	w.mu.Unlock()
}

func (f *forking) client(w *world, writes int) {
	defer w.clients.Done()
	begun := false
	for {
		w.mu.Lock()
		over := w.over || w.acked >= writes
		w.mu.Unlock()
		if over || w == f.child && f.abandoned() {
			return
		}
		_, n := w.slots[0].up()
		if n == nil {
			time.Sleep(simPoll)
			continue
		}
		acked := 0
		if v, rev, err := w.read(0, n); err == nil {
			acked = w.cas(0, n, v, rev)
		}
		if acked == 0 {
			time.Sleep(simPoll)
			continue
		}
		if w == f.source && acked >= simForkAfter && !begun {
			begun = true
			time.Sleep(simApart)
			select {
			case f.start <- struct{}{}:
			default:
			}
		}
		time.Sleep(simPace)
	}
}

func (f *forking) fork() {
	defer close(f.ended)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	p := f.r.Process("F", func() {
		f.mu.Lock()
		f.killed = true
		f.mu.Unlock()
		stop()
	})
	f.source.mu.Lock()
	acked := f.source.last[1]
	f.source.mu.Unlock()
	held, behind := f.store.Indexes("t/"), false
	for _, k := range checkpoints(f.store, "t/") {
		at, _ := sim.CheckpointIndex(k)
		behind = len(held) > 0 && at < held[len(held)-1]
	}
	f.mu.Lock()
	f.acked, f.behind = acked, behind
	f.mu.Unlock()
	forked, err := ledger.Fork(ctx,
		ledger.Config{Journal: p.Gate(readsAlone{f.source.log, f.r}, ""), Prefix: "t/", Deadline: simDeadline, Log: testLog()},
		ledger.Config{Journal: p.Gate(&forks{f.child.log, f}, "x/probe/"), Prefix: "x/", Deadline: simDeadline, PartBytes: 1, Log: testLog()},
		New(Config{Log: testLog()}))
	f.r.Logf("F ended: %+v, %v", forked, err)
	f.mu.Lock()
	f.forked, f.err = forked, err
	f.mu.Unlock()
}

type readsAlone struct {
	journal.Journal
	r *sim.Run
}

func (j readsAlone) Create(_ context.Context, key string, _ []byte) (string, error) {
	j.r.Errorf("the fork created its source's %s", key)
	return "", journal.ErrRefused
}

func (j readsAlone) Replace(_ context.Context, key string, _ []byte, _ string) (string, error) {
	j.r.Errorf("the fork replaced its source's %s", key)
	return "", journal.ErrRefused
}

func (j readsAlone) Delete(_ context.Context, keys ...string) error {
	j.r.Errorf("the fork deleted its source's %v", keys)
	return nil
}

func (j readsAlone) Append(_ context.Context, log string, index uint64, _ []byte) error {
	j.r.Errorf("the fork appended %d to its source's log %s", index, log)
	return journal.ErrRefused
}

func (j readsAlone) Trim(_ context.Context, log string, indexes ...uint64) error {
	j.r.Errorf("the fork trimmed %v of its source's log %s", indexes, log)
	return nil
}

type forks struct {
	journal.Journal
	f *forking
}

func (j *forks) Create(ctx context.Context, key string, data []byte) (string, error) {
	tag, err := j.Journal.Create(ctx, key, data)
	if err == nil && !strings.HasPrefix(key, "x/probe/") {
		j.f.mu.Lock()
		if key == "x/lock" {
			j.f.claimed = true
		} else {
			j.f.objects = append(j.f.objects, key)
		}
		if at, ok := sim.CheckpointIndex(key); ok {
			_, err := sim.ReadCheckpoint(ctx, j.f.store, key)
			j.f.at, j.f.damaged = at, err != nil
		}
		j.f.mu.Unlock()
	}
	return tag, err
}

func (j *forks) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	newTag, err := j.Journal.Replace(ctx, key, data, tag)
	if err == nil && key == "x/lock" {
		value, rev := j.f.base().counter()
		c := j.f.child
		c.mu.Lock()
		c.last, c.ackedAt[value] = [2]int64{int64(value), rev}, rev
		c.history = append(c.history, porcupine.Operation{ClientId: 5, Input: regIn{cas: true, new: value}, Call: -2, Output: regOut{ok: true}, Return: -1})
		c.mu.Unlock()
		j.f.mu.Lock()
		j.f.finished = true
		j.f.mu.Unlock()
	}
	return newTag, err
}

func (f *forking) base() *view {
	f.mu.Lock()
	claimed, at := f.claimed, f.at
	f.mu.Unlock()
	v := emptyView()
	if !claimed {
		return v
	}
	for n := uint64(1); n <= at; n++ {
		seg := f.source.log.written(n)
		if seg == nil {
			f.r.Errorf("the fork stands at segment %d and segment %d of its source was never written", at, n)
			break
		}
		v.replay(n, seg)
	}
	v.starts = nil
	return v
}

func (v *view) counter() (value int, rev int64) {
	got, err := (&kvServer{Server: v.s}).Range(context.Background(), &pb.RangeRequest{Key: []byte("/counter")})
	if err != nil || len(got.Kvs) == 0 {
		return 0, 0
	}
	value, _ = strconv.Atoi(string(got.Kvs[0].Value))
	return value, got.Kvs[0].ModRevision
}

func (f *forking) abandoned() bool {
	select {
	case <-f.ended:
	default:
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claimed && !f.finished || f.damaged
}

func (f *forking) observe() {
	f.source.checkServing()
	f.mu.Lock()
	unfinished := f.claimed && !f.finished
	f.mu.Unlock()
	if in, n := f.child.slots[0].up(); n != nil && unfinished {
		f.r.Errorf("%s serves the child of a fork that had claimed it and not finished", in.p.Name())
		return
	}
	f.child.checkServing()
}

func (f *forking) heal() {
	last := func(log string) uint64 {
		held := f.store.Indexes(log)
		if len(held) == 0 {
			return 0
		}
		return held[len(held)-1]
	}
	sourcesEnd, childsEnd := last("t/"), last("x/")
	within := simHeal
	if f.r.Dropped() {
		within = simHealDropped
	}
	bound := time.NewTimer(within)
	defer bound.Stop()
	f.r.Heal()
	done := make(chan struct{})
	go func() {
		defer close(done)
		until := func(what string, ok func() bool) {
			f.source.lack(what)
			for !ok() && !f.source.hasEnded() {
				time.Sleep(simHealPace)
			}
		}
		until("the heal the fork has not ended", func() bool {
			select {
			case <-f.ended:
				return true
			default:
				return false
			}
		})
		until("the heal the source has not served a write and a read", func() bool { return f.source.serve(f.source.slots) })
		f.source.checkStart()
		f.source.checkStored()
		collects := func(w *world, end uint64) func() bool {
			return func() bool {
				w.serve(w.slots)
				w.log.mu.Lock()
				defer w.log.mu.Unlock()
				return w.log.trimmed > end
			}
		}
		until("the heal no collection has trimmed the source's log above where it ended at the heal", collects(f.source, sourcesEnd))
		if f.abandoned() {
			time.Sleep(simRest)
			return
		}
		until("the heal the child has not served a write and a read", func() bool { return f.child.serve(f.child.slots) })
		until("the heal no collection has trimmed the child's log above where it ended at the heal", collects(f.child, childsEnd))
	}()
	select {
	case <-done:
	case <-bound.C:
		f.source.mu.Lock()
		lacks := f.source.lacks
		f.source.mu.Unlock()
		f.r.Errorf("%v after %s", within, lacks)
		f.source.mu.Lock()
		f.source.ended = true
		f.source.mu.Unlock()
		<-done
	}
}

func (f *forking) check() {
	<-f.ended
	f.mu.Lock()
	claimed, finished, at, objects, killed, forked, err, acked, damaged := f.claimed, f.finished, f.at, f.objects, f.killed, f.forked, f.err, f.acked, f.damaged
	f.mu.Unlock()
	for _, k := range f.r.Rotted() {
		header, _, _ := strings.Cut(k, ".")
		f.store.Excuse(header + " created at or above")
	}
	if damaged {
		f.store.Excuse("x/lock was finished")
	}
	for _, b := range f.store.Broken() {
		f.r.Errorf("the shared journal's check: %s", b)
	}

	base := f.base()
	switch {
	case killed && err == nil:
	case err == nil:
		if !finished || forked.Index != at || forked.Revision != base.s.visible || forked.Keys != int64(base.s.kv.Keys()) || forked.Revision < acked {
			f.r.Errorf("the fork answered %+v, finished %v, where its checkpoint stands at %d, the source had revision %d there, and %d was acknowledged before the fork began", *forked, finished, at, base.s.visible, acked)
		}
	case strings.Contains(err.Error(), "can be run again into the same prefix"):
		if claimed || len(objects) > 0 {
			f.r.Errorf("the fork that answered %q left its claim %v and %v", err, claimed, objects)
		}
	case !strings.Contains(err.Error(), "fork into another prefix"):
		f.r.Errorf("the fork answered %q, which does not say what becomes of the child's prefix", err)
	case finished && !strings.Contains(err.Error(), "the child may be whole"):
		f.r.Errorf("the fork answered %q where the child is whole", err)
	}
	if !claimed && len(objects) > 0 {
		f.r.Errorf("the fork that never claimed the child wrote %v there", objects)
	}
	if lock := f.store.LockOf("x/"); claimed && lock.Unfinished == finished {
		f.r.Errorf("the child's lock is %v where the fork finished %v", lock, finished)
	}

	f.source.checkStart()
	f.source.checkStored()
	f.source.checkWritten()
	f.source.checkHistory()
	f.child.checkHistory()
	f.child.checkWritten()
	if !damaged && (!claimed || finished) {
		f.child.checkStart()
		f.child.checkStored()
	}
}

func (f *forking) checkShape() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.source.log.mu.Lock()
	trimmed := f.source.log.trimmed
	f.source.log.mu.Unlock()
	f.child.mu.Lock()
	writes := f.child.acked
	f.child.mu.Unlock()
	if !f.finished || f.err != nil || !f.behind || trimmed < f.at || writes < simChildWrites {
		f.r.Errorf("by default the fork finished %v and answered %v, its source had entries past its last checkpoint %v and trimmed its log to %d after the fork at %d, and the child took %d writes", f.finished, f.err, f.behind, trimmed, f.at, writes)
	}
}
