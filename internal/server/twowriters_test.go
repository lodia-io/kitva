package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/internal/sim"
	"go.kitva.io/kitva/journal"
)

const (
	simWrites      = 7
	simCheckpoints = 2
	simPace        = 30 * time.Millisecond
	simRest        = 130 * time.Millisecond
	simPoll        = 20 * time.Millisecond
	simRestart     = 150 * time.Millisecond
	simStall       = 500 * time.Millisecond
	simDeadline    = 200*time.Millisecond + 3*time.Microsecond
	simChallenge   = 190 * time.Millisecond
	simApart       = 100 * time.Microsecond
	simWorkload    = 3*time.Second + simApart/2
	simHeal        = 2 * time.Second
	simHealDropped = 4 * time.Second
	simHealPace    = simPace + 7*time.Microsecond
	simUnanswered  = math.MaxInt64 / 2
	simOrderBits   = 20
)

func TestTwoWriters(t *testing.T) {
	sim.Explore(t, sim.Options{Depth: 1, Stall: simStall, Steps: 100, Schedules: []int{1, 400, 125_000, 22_000_000}}, twoWriters)
}

func twoWriters(r *sim.Run) {
	w := newWorld(r, sim.NewShared(), "t/", "A", "B")
	r.Observe(w.checkServing)
	for _, s := range w.slots {
		go w.supervise(s)
	}
	w.clients.Add(len(w.slots))
	w.readers.Add(len(w.slots))
	for i, s := range w.slots {
		go w.client(i, s)
		go w.reader(len(w.slots)+2+i, s)
	}
	bound := time.NewTimer(simWorkload)
	select {
	case <-w.finished:
	case <-bound.C:
		r.Logf("the workload did not finish within %v", simWorkload)
	}
	bound.Stop()
	w.mu.Lock()
	w.over = true
	w.mu.Unlock()
	if r.Default() {
		w.checkShape()
	}
	w.heal()
	w.end()
	<-w.recovered
	w.readers.Wait()
	for _, k := range r.Rotted() {
		header, _, _ := strings.Cut(k, ".")
		w.store.Excuse(header + " created at or above")
	}
	for _, b := range w.store.Broken() {
		r.Errorf("the shared journal's check: %s", b)
	}
	w.checkStart()
	w.checkStored()
	w.checkWritten()
	w.checkHistory()
}

type world struct {
	r       *sim.Run
	store   *sim.Shared
	prefix  string
	base    func() *view
	log     *record
	slots   []*slot
	clients sync.WaitGroup
	readers sync.WaitGroup
	began   time.Time
	order   atomic.Int64

	mu       sync.Mutex
	over     bool
	ended    bool
	acked    int
	value    int
	last     [2]int64
	ackedAt  map[int]int64
	unknown  map[int]bool
	history  []porcupine.Operation
	finished chan struct{}

	lacks     string
	recovered chan struct{}
}

func newWorld(r *sim.Run, store *sim.Shared, prefix string, slots ...string) *world {
	w := &world{
		r:        r,
		store:    store,
		prefix:   prefix,
		base:     emptyView,
		log:      &record{Journal: store, prefix: prefix, store: store, r: r, first: map[uint64]*kitvapb.Segment{}, entries: map[string]*kitvapb.Segment{}, gone: map[uint64]bool{}, late: map[string]bool{}},
		began:    time.Now(),
		ackedAt:  map[int]int64{},
		unknown:  map[int]bool{},
		finished: make(chan struct{}),

		lacks:     "the heal a write in flight then has no answer",
		recovered: make(chan struct{}),
	}
	for _, name := range slots {
		w.slots = append(w.slots, &slot{name: name, done: make(chan struct{})})
	}
	return w
}

func (w *world) now() int64 { return int64(time.Since(w.began))<<simOrderBits + w.order.Add(1) }

func instant(at int64) time.Duration { return time.Duration(at >> simOrderBits) }

type slot struct {
	name string
	done chan struct{}

	mu      sync.Mutex
	current *instance
	ended   bool
}

type instance struct {
	p          *sim.Process
	ctx        context.Context
	cancelOpen context.CancelFunc
	stop       context.CancelFunc

	mu     sync.Mutex
	node   *Node
	killed bool
	want   *view
	wrong  bool
}

func (in *instance) kill() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.killed = true
	in.cancelOpen()
	if in.node != nil {
		in.node.Kill()
	}
}

func (in *instance) stopInOrder() {
	in.cancelOpen()
	in.stop()
}

func (s *slot) end() {
	s.mu.Lock()
	s.ended = true
	in := s.current
	s.mu.Unlock()
	if in != nil {
		in.stopInOrder()
	}
}

func (s *slot) up() (*instance, *Node) {
	s.mu.Lock()
	in := s.current
	s.mu.Unlock()
	if in == nil {
		return nil, nil
	}
	in.mu.Lock()
	n := in.node
	in.mu.Unlock()
	if n == nil || !n.serving.Load() {
		return nil, nil
	}
	return in, n
}

func (s *slot) serving() *Node {
	_, n := s.up()
	if n == nil || !n.Serving() {
		return nil
	}
	return n
}

type quietListener struct {
	closed chan struct{}
	once   sync.Once
}

func (l *quietListener) Accept() (net.Conn, error) {
	<-l.closed
	return nil, net.ErrClosed
}

func (l *quietListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *quietListener) Addr() net.Addr { return &net.TCPAddr{} }

func (w *world) supervise(s *slot) {
	defer close(s.done)
	for w.start(s) {
		time.Sleep(simRestart)
	}
}

func (w *world) start(s *slot) bool {
	openCtx, cancelOpen := context.WithCancel(context.Background())
	defer cancelOpen()
	serveCtx, stop := context.WithCancel(context.Background())
	defer stop()
	in := &instance{ctx: serveCtx, cancelOpen: cancelOpen, stop: stop}
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return false
	}
	in.p = w.r.Process(s.name, in.kill)
	s.current = in
	s.mu.Unlock()
	led, err := ledger.Open(openCtx, ledger.Config{Journal: in.p.Gate(w.log, w.prefix+"probe/"), Prefix: w.prefix, TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Challenge: simChallenge, Deadline: simDeadline, PartBytes: 1, Address: s.name, Ask: w.ask(in), Log: testLog()})
	if err != nil {
		w.r.Logf("%s did not open: %v", in.p.Name(), err)
		return true
	}
	n := NewNode(Config{Ledger: led, Log: testLog(), CheckpointSegments: simCheckpoints})
	in.mu.Lock()
	in.node = n
	if in.killed {
		n.Kill()
	}
	in.mu.Unlock()
	ended := make(chan struct{})
	go w.watch(in.p.Name(), led, ended)
	err = n.Serve(serveCtx, &quietListener{closed: make(chan struct{})})
	close(ended)
	select {
	case <-n.stopped:
		w.checkView(in, n)
	default:
	}
	w.r.Logf("%s ended: %v", in.p.Name(), err)
	return true
}

func (w *world) ask(in *instance) func(context.Context, string) (ledger.Sign, error) {
	return func(ctx context.Context, address string) (sign ledger.Sign, err error) {
		s := w.slots[slices.IndexFunc(w.slots, func(s *slot) bool { return s.name == address })]
		err = in.p.Ask(ctx, address, func() error {
			s.mu.Lock()
			to := s.current
			s.mu.Unlock()
			to.mu.Lock()
			n := to.node
			to.mu.Unlock()
			answer := httptest.NewRecorder()
			Alive(func() *Node { return n }).ServeHTTP(answer, nil)
			if answer.Code != http.StatusOK {
				return errors.New(strings.TrimSpace(answer.Body.String()))
			}
			return json.Unmarshal(answer.Body.Bytes(), &sign)
		})
		return sign, err
	}
}

func (w *world) watch(name string, led *ledger.Ledger, ended <-chan struct{}) {
	select {
	case <-led.Lost():
	case <-ended:
		select {
		case <-led.Lost():
		default:
			return
		}
	}
	lock := w.store.LockOf(w.prefix).Term
	var segment uint64
	for _, n := range w.store.Indexes(w.prefix) {
		if seg := w.segment(n); seg != nil {
			segment = max(segment, seg.Term)
		}
	}
	if term := led.Term(); lock <= term && segment <= term {
		w.r.Errorf("%s was fenced at term %d while the journal holds no lock or segment of a higher term: the lock's term is %d, the highest segment's %d", name, term, lock, segment)
	}
}

func (w *world) segment(n uint64) *kitvapb.Segment {
	data, err := w.store.Read(context.Background(), w.prefix, n)
	if err != nil {
		return nil
	}
	w.log.mu.Lock()
	defer w.log.mu.Unlock()
	return w.log.entries[string(data)]
}

func (w *world) client(id int, s *slot) {
	defer w.clients.Done()
	var asked *instance
	for {
		w.mu.Lock()
		over := w.over || w.acked >= simWrites
		w.mu.Unlock()
		if over {
			return
		}
		in, n := s.up()
		if n == nil {
			time.Sleep(simPoll)
			continue
		}
		if in != asked {
			asked = in
			_ = n.Checkpoint(in.ctx)
		}
		acked := 0
		v, rev, err := w.read(id, n)
		if noLeader(err) {
			w.mu.Lock()
			v, rev, err = int(w.last[0]), w.last[1], nil
			w.mu.Unlock()
		}
		if err == nil {
			acked = w.cas(id, n, v, rev)
		}
		if acked == 0 {
			time.Sleep(simPoll)
			continue
		}
		time.Sleep(simPace)
		switch acked {
		case simWrites / 2:
			time.Sleep(simRest)
		case simWrites/2 + 1:
			time.Sleep(simApart)
			w.r.Logf("%s is stopped in order after %d writes", in.p.Name(), acked)
			in.stopInOrder()
		case simWrites:
			time.Sleep(simApart / 2)
			close(w.finished)
		}
	}
}

func (w *world) reader(id int, s *slot) {
	defer w.readers.Done()
	for {
		if _, n := s.up(); n != nil {
			_, _, _ = w.read(id, n)
		}
		select {
		case <-s.done:
			return
		case <-time.After(simPoll):
		}
	}
}

func (w *world) read(id int, n *Node) (int, int64, error) {
	call := w.now()
	got, err := (&kvServer{Server: n.Server}).Range(context.Background(), &pb.RangeRequest{Key: []byte("/counter")})
	ret := w.now()
	if err != nil {
		return 0, 0, err
	}
	value, rev := 0, int64(0)
	if len(got.Kvs) > 0 {
		value, _ = strconv.Atoi(string(got.Kvs[0].Value))
		rev = got.Kvs[0].ModRevision
	}
	if got.Header.Revision != max(rev, 1) {
		w.r.Errorf("a read answers at revision %d what the only key held at %d", got.Header.Revision, rev)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.history = append(w.history, porcupine.Operation{ClientId: id, Input: regIn{}, Call: call, Output: regOut{value: value}, Return: ret})
	return value, rev, nil
}

func (w *world) cas(id int, n *Node, old int, rev int64) int {
	w.mu.Lock()
	w.value++
	value := w.value
	w.mu.Unlock()
	in := regIn{cas: true, old: old, new: value}
	call := w.now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	got, err := (&kvServer{Server: n.Server}).Txn(ctx, &pb.TxnRequest{
		Compare: []*pb.Compare{{Key: []byte("/counter"), Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_ModRevision{ModRevision: rev}}},
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("/counter"), Value: []byte(strconv.Itoa(value))}}},
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("/a"), Value: []byte("same")}}},
		},
	})
	cancel()
	ret := w.now()
	w.mu.Lock()
	defer w.mu.Unlock()
	acked := 0
	op := porcupine.Operation{ClientId: id, Input: in, Call: call, Output: regOut{ok: err == nil && got.Succeeded}, Return: ret}
	switch {
	case noLeader(err):
		return 0
	case err != nil:
		w.unknown[value] = true
		op.Output, op.Return = regOut{unknown: true}, simUnanswered
	case got.Succeeded:
		w.ackedAt[value] = got.Header.Revision
		if got.Header.Revision > w.last[1] {
			w.last = [2]int64{int64(value), got.Header.Revision}
		}
		w.acked++
		acked = w.acked
	}
	w.history = append(w.history, op)
	return acked
}

func (w *world) heal() {
	var end uint64
	if held := w.store.Indexes(w.prefix); len(held) > 0 {
		end = held[len(held)-1]
	}
	within := simHeal
	if w.r.Dropped() {
		within = simHealDropped
	}
	bound := time.NewTimer(within)
	defer bound.Stop()
	w.r.Heal()
	go w.recover(end, bound, within)
	select {
	case <-w.recovered:
	case <-bound.C:
		w.mu.Lock()
		w.r.Errorf("%v after %s", within, w.lacks)
		w.mu.Unlock()
	}
}

func (w *world) recover(end uint64, bound *time.Timer, within time.Duration) {
	defer close(w.recovered)
	w.clients.Wait()
	w.lack("the heal no process has served a write and a read")
	served := false
	for {
		if w.serve(w.slots) && !served {
			served = true
			w.checkStart()
			w.checkStored()
			w.lack(fmt.Sprintf("the heal no collection has trimmed the log above segment %d, where it ended at the heal", end))
		}
		time.Sleep(simHealPace)
		w.log.mu.Lock()
		trimmed := w.log.trimmed
		w.log.mu.Unlock()
		if w.hasEnded() || served && trimmed > end && w.handOver(bound, within) {
			return
		}
	}
}

func (w *world) handOver(bound *time.Timer, within time.Duration) bool {
	i := slices.IndexFunc(w.slots, func(s *slot) bool {
		n := s.serving()
		return n != nil
	})
	if i < 0 {
		w.lack("the heal no process serves that could be stopped in order")
		return false
	}
	stopped, other := w.slots[i], w.slots[1-i]
	stopped.end()
	bound.Reset(within)
	w.lack(fmt.Sprintf("%s was stopped in order %s has not served a write and a read", stopped.name, other.name))
	for !w.serve([]*slot{other}) && !w.hasEnded() {
		time.Sleep(simHealPace)
	}
	return true
}

func (w *world) hasEnded() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ended
}

func (w *world) lack(what string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lacks = what
}

func (w *world) serve(slots []*slot) bool {
	id := len(w.slots)
	for _, s := range slots {
		n := s.serving()
		if n == nil {
			continue
		}
		if v, rev, err := w.read(id, n); err == nil && w.cas(id, n, v, rev) > 0 {
			if _, _, err := w.read(id, n); err == nil {
				return true
			}
		}
	}
	return false
}

func (w *world) end() {
	w.mu.Lock()
	w.ended = true
	w.mu.Unlock()
	for _, s := range w.slots {
		s.end()
	}
	for _, s := range w.slots {
		<-s.done
	}
}

func (w *world) checkStart() {
	led, err := ledger.Open(context.Background(), ledger.Config{Journal: w.log, Prefix: w.prefix, TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Deadline: simDeadline, Log: testLog()})
	if err != nil {
		w.r.Errorf("a third process does not open: %v", err)
		return
	}
	s := New(Config{Log: testLog()})
	if err := led.Load(context.Background(), s); err != nil {
		w.r.Errorf("a third process does not load: %v", err)
		return
	}
	at := func(rev int64) *mvccpb.KeyValue {
		got, err := (&kvServer{Server: s}).Range(context.Background(), &pb.RangeRequest{Key: []byte("/counter"), Revision: rev})
		if err != nil || len(got.Kvs) == 0 {
			return nil
		}
		return got.Kvs[0]
	}
	value := func(kv *mvccpb.KeyValue) int {
		if kv == nil {
			return 0
		}
		v, _ := strconv.Atoi(string(kv.Value))
		return v
	}
	s.mu.RLock()
	oldest, visible := max(s.kv.Oldest(), 1), s.visible
	s.mu.RUnlock()
	now := at(visible)
	w.mu.Lock()
	defer w.mu.Unlock()
	end := w.now()
	w.history = append(w.history, porcupine.Operation{ClientId: len(w.slots) + 1, Input: regIn{}, Call: end, Output: regOut{value: value(now)}, Return: end})
	held := int64(value(now)) == w.last[0] && (now == nil || now.ModRevision == w.last[1])
	if !held && !w.unknown[value(now)] {
		w.r.Errorf("a start holds the counter at %d, revision %d, where the last write acknowledged is %d at revision %d and %d is no write whose answer never came", value(now), now.GetModRevision(), w.last[0], w.last[1], value(now))
	}
	for rev := oldest; rev <= visible; rev++ {
		kv := at(rev)
		if kv == nil || kv.ModRevision != rev {
			continue
		}
		v := value(kv)
		if acked, ok := w.ackedAt[v]; ok && acked != rev || !ok && !w.unknown[v] {
			w.r.Errorf("a start holds %d at revision %d, which no write acknowledged there or left unanswered put there", v, rev)
		}
	}
	for _, v := range slices.Sorted(maps.Keys(w.ackedAt)) {
		rev := w.ackedAt[v]
		if rev > visible {
			w.r.Errorf("a start holds revision %d, below the write of %d acknowledged at %d", visible, v, rev)
			continue
		}
		kv := at(max(rev, oldest))
		if kv == nil || kv.ModRevision < rev || kv.ModRevision == rev && value(kv) != v {
			w.r.Errorf("a start lost the write of %d acknowledged at revision %d: it holds %v there", v, rev, kv)
		}
	}
}

func (w *world) checkHistory() {
	w.mu.Lock()
	history := slices.Clone(w.history)
	w.mu.Unlock()
	if !porcupine.CheckOperations(register.ToModel(), history) {
		var b strings.Builder
		for _, op := range history {
			fmt.Fprintf(&b, "\n\tclient %d %+v -> %+v, %v to %v", op.ClientId, op.Input, op.Output, instant(op.Call), instant(op.Return))
		}
		w.r.Errorf("the history of %d operations is not linearizable:%s", len(history), b.String())
	}
}

func (w *world) checkServing() {
	for _, s := range w.slots {
		if in, n := s.up(); n != nil {
			w.checkView(in, n)
		}
	}
}

func (w *world) checkView(in *instance, n *Node) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.wrong {
		return
	}
	if in.want == nil {
		in.want = w.base()
	}
	index, want := n.Ledger.Loaded(), in.want.s
	n.mu.RLock()
	defer n.mu.RUnlock()
	if index > 0 && index == in.want.index && n.visible == want.visible && len(n.history) == len(want.history) {
		return
	}
	problem := ""
	for problem == "" && in.want.index < index {
		if seg := w.log.written(in.want.index + 1); seg != nil {
			in.want.replay(in.want.index+1, seg)
		} else {
			problem = fmt.Sprintf("segment %d was never written", in.want.index+1)
		}
	}
	if problem == "" {
		problem = stateDiffers(n.Server, want)
	}
	if problem == "" {
		want.history = historyAfter(want.history, n.kv.Oldest())
		problem = historyDiffers(historyAfter(n.history, n.kv.Oldest()), want.history)
	}
	if problem != "" {
		in.wrong = true
		w.r.Errorf("%s serves from segment %d what the log's first-written segments up to it do not give: %s", in.p.Name(), index, problem)
	}
}

func historyAfter(history []entry, rev int64) []entry {
	return slices.DeleteFunc(slices.Clone(history), func(e entry) bool { return e.rev <= rev })
}

func historyDiffers(a, b []entry) string {
	revisions := func(history []entry) []int64 {
		revs := make([]int64, len(history))
		for i, e := range history {
			revs[i] = e.rev
		}
		return revs
	}
	if ra, rb := revisions(a), revisions(b); !slices.Equal(ra, rb) {
		return fmt.Sprintf("a watch history of revisions %v against %v", ra, rb)
	}
	for i := range a {
		if !slices.EqualFunc(a[i].events, b[i].events, func(x, y *mvccpb.Event) bool { return proto.Equal(x, y) }) {
			return fmt.Sprintf("the events of revision %d are %v against %v", a[i].rev, a[i].events, b[i].events)
		}
	}
	return ""
}

func stateDiffers(a, b *Server) string {
	if a.visible != b.visible || a.kv.CompactRev() != b.kv.CompactRev() {
		return fmt.Sprintf("revision %d compacted at %d against revision %d compacted at %d", a.visible, a.kv.CompactRev(), b.visible, b.kv.CompactRev())
	}
	ka, kb := a.kv.Snapshot(a.visible), b.kv.Snapshot(b.visible)
	if !slices.EqualFunc(ka, kb, func(x, y *mvccpb.KeyValue) bool { return proto.Equal(x, y) }) {
		return fmt.Sprintf("keys %v against %v", ka, kb)
	}
	return ""
}

type view struct {
	s      *Server
	index  uint64
	starts []uint64
	term   uint64
}

func emptyView() *view { return &view{s: New(Config{Log: testLog()})} }

func checkpointView(j journal.Journal, key string) (*view, error) {
	c, err := sim.ReadCheckpoint(context.Background(), j, key)
	if err != nil {
		return nil, err
	}
	v := emptyView()
	v.s.Restore(c.Header, c.Leases, c.KVs)
	v.index, _ = sim.CheckpointIndex(key)
	v.starts, v.term = c.Header.TermStarts, c.Header.Term
	return v, nil
}

func (v *view) replay(n uint64, seg *kitvapb.Segment) {
	v.s.Replay(seg)
	v.index = n
	v.term = max(v.term, seg.Term)
	if len(seg.Records) > 0 && seg.Records[0].GetTermStart() != nil {
		v.starts = append(v.starts, n)
	}
}

func (v *view) differs(o *view) string {
	if v.index != o.index || !slices.Equal(v.starts, o.starts) || v.term != o.term {
		return fmt.Sprintf("index %d, term starts %v, term %d against index %d, term starts %v, term %d", v.index, v.starts, v.term, o.index, o.starts, o.term)
	}
	return stateDiffers(v.s, o.s)
}

func (w *world) checkWritten() {
	w.log.mu.Lock()
	created := slices.Clone(w.log.checkpoints)
	w.log.mu.Unlock()
	slices.SortStableFunc(created, func(a, b checkpoint) int { return cmp.Compare(a.index, b.index) })
	want := w.base()
	for _, c := range created {
		got := c.view
		if got == nil {
			continue
		}
		for want.index < c.index {
			seg := w.log.written(want.index + 1)
			if seg == nil {
				w.r.Errorf("checkpoint %d was written while segment %d was never written", c.index, want.index+1)
				break
			}
			want.replay(want.index+1, seg)
		}
		if d := got.differs(want); d != "" {
			w.r.Errorf("checkpoint %d is not the state of the log's first-written segments up to it: %s", c.index, d)
		}
	}
}

func (w *world) checkStored() {
	keys := checkpoints(w.store, w.prefix)
	views := make([]*view, len(keys))
	for i, k := range keys {
		v, err := checkpointView(w.store, k)
		if err != nil {
			if i >= len(keys)-2 && !w.rotted(k) {
				w.r.Errorf("%s, one of the two newest checkpoints, does not read whole: %v", k, err)
			}
			continue
		}
		views[i] = v
	}
	for j, older := range keys {
		if views[j] == nil || j < len(keys)-2 && w.log.landedLate(older) {
			continue
		}
		got, _ := checkpointView(w.store, older)
		var in sim.Stream
		newer := j + 1
		for n := got.index + 1; ; n++ {
			data, err := w.store.Read(context.Background(), w.prefix, n)
			if err != nil {
				break
			}
			seg, err := in.Read(data)
			if err != nil {
				w.r.Errorf("entry %d does not read on from %s: %v", n, older, err)
				break
			}
			got.replay(n, seg)
			for ; newer < len(keys) && (views[newer] == nil || views[newer].index <= n); newer++ {
				if want := views[newer]; want != nil && want.index == n {
					if d := got.differs(want); d != "" {
						w.r.Errorf("%s is not what %s and the segments between give: %s", keys[newer], older, d)
					}
				}
			}
		}
	}
}

func (w *world) rotted(header string) bool {
	return slices.ContainsFunc(w.r.Rotted(), func(k string) bool { return k == header || strings.HasPrefix(k, header+".") })
}

func (w *world) checkShape() {
	w.log.mu.Lock()
	defer w.log.mu.Unlock()
	checkpoints := map[uint64]int{}
	for _, c := range w.log.checkpoints {
		if c.view != nil {
			checkpoints[c.view.term]++
		}
	}
	terms := 0
	for term, n := range checkpoints {
		if n >= 2 && w.log.trims[term] > 0 {
			terms++
		}
	}
	if terms < 2 || w.log.released == 0 || w.log.takeovers == 0 {
		w.r.Errorf("the default schedule holds %d terms with two checkpoints and a collection (checkpoints by term %v, trims by term %v), %d stops in order and %d takeovers", terms, checkpoints, w.log.trims, w.log.released, w.log.takeovers)
	}
}

type record struct {
	journal.Journal
	prefix string
	store  *sim.Shared
	r      *sim.Run

	mu          sync.Mutex
	first       map[uint64]*kitvapb.Segment
	entries     map[string]*kitvapb.Segment
	stream      sim.Stream
	gone        map[uint64]bool
	checkpoints []checkpoint
	late        map[string]bool
	trims       map[uint64]int
	trimmed     uint64
	holder      string
	released    int
	takeovers   int
}

type checkpoint struct {
	index uint64
	view  *view
}

func checkpoints(j journal.Journal, prefix string) []string {
	keys, _ := j.List(context.Background(), prefix+"checkpoint/")
	keys = slices.DeleteFunc(keys, func(k string) bool {
		_, ok := sim.CheckpointIndex(k)
		return !ok
	})
	slices.Sort(keys)
	return keys
}

func (j *record) written(index uint64) *kitvapb.Segment {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.first[index]
}

func (j *record) landedLate(checkpoint string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.late[checkpoint]
}

func (j *record) Append(ctx context.Context, log string, index uint64, data []byte) error {
	err := j.Journal.Append(ctx, log, index, data)
	if err == nil && log == j.prefix {
		j.mu.Lock()
		if _, ok := j.first[index]; !ok {
			if seg, err := j.stream.Read(data); err != nil {
				j.r.Errorf("entry %d, first written, does not read on from the one before it: %v", index, err)
			} else {
				j.first[index], j.entries[string(data)] = seg, seg
			}
		}
		j.mu.Unlock()
	}
	return err
}

func (j *record) Create(ctx context.Context, key string, data []byte) (string, error) {
	tag, err := j.Journal.Create(ctx, key, data)
	if err == nil {
		j.landed(key, data)
	}
	return tag, err
}

func (j *record) Replace(ctx context.Context, key string, data []byte, old string) (string, error) {
	tag, err := j.Journal.Replace(ctx, key, data, old)
	if err == nil {
		j.landed(key, data)
	}
	return tag, err
}

func (j *record) landed(key string, data []byte) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if index, ok := sim.CheckpointIndex(key); ok && strings.HasPrefix(key, j.prefix) {
		v, _ := checkpointView(j.store, key)
		j.checkpoints = append(j.checkpoints, checkpoint{index: index, view: v})
		j.late[key] = slices.Max(checkpoints(j.store, j.prefix)) != key
	}
	if key != j.prefix+"lock" {
		return
	}
	lock := &kitvapb.Lock{}
	if protojson.Unmarshal(data, lock) != nil {
		return
	}
	if j.holder != "" && lock.Holder != j.holder {
		j.takeovers++
	}
	if lock.Released {
		j.released++
	}
	for n := uint64(1); n <= lock.Collected; n++ {
		if seg := j.first[n]; seg != nil && !j.gone[n] && (len(seg.Records) == 0 || seg.Records[0].GetTermStart() == nil) {
			j.r.Errorf("the lock says the log is collected through %d, and segment %d was never trimmed", lock.Collected, n)
			break
		}
	}
	j.holder = lock.Holder
}

func (j *record) Trim(ctx context.Context, log string, indexes ...uint64) error {
	err := j.Journal.Trim(ctx, log, indexes...)
	if err == nil && log == j.prefix && len(indexes) > 0 {
		term := j.store.LockOf(j.prefix).Term
		j.mu.Lock()
		if j.trims == nil {
			j.trims = map[uint64]int{}
		}
		j.trims[term]++
		for _, n := range indexes {
			j.gone[n] = true
		}
		j.trimmed = max(j.trimmed, slices.Max(indexes))
		j.mu.Unlock()
	}
	return err
}
