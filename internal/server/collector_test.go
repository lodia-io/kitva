package server

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type paces struct {
	mu  sync.Mutex
	set []int
}

func (p *paces) String() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return fmt.Sprint(p.set)
}

func paced(t *testing.T) *paces {
	t.Helper()
	p := &paces{}
	reset := func() {
		collector.mu.Lock()
		collector.starting, collector.percent = 0, 0
		collector.large.Store(false)
		collector.mu.Unlock()
	}
	reset()
	was := setGCPercent
	setGCPercent = func(percent int) int {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.set = append(p.set, percent)
		return 0
	}
	t.Cleanup(func() {
		setGCPercent = was
		reset()
	})
	return p
}

func holdTheStart(t *testing.T, n *testNode) (reached <-chan struct{}, release func()) {
	t.Helper()
	held, let := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(let) })
	t.Cleanup(release)
	var once sync.Once
	n.gate.mu.Lock()
	n.gate.onCall = func(string, string) { once.Do(func() { close(held); <-let }) }
	n.gate.mu.Unlock()
	return held, release
}

func TestGoCollectsSoonerWhileAStartReadsAndOnceTheVersionsOutweighTheLeastSize(t *testing.T) {
	p := paced(t)
	mem := testBucket(t)
	a := newNode(t, mem, "t/", func(cfg *Config) { cfg.Memory = 8 << 20 })
	reached, release := holdTheStart(t, a)
	a.serve(t)
	<-reached
	if got := p.String(); got != "[20]" {
		t.Fatalf("while a start reads Go's pace was set to %s, want [20]", got)
	}
	release()
	a.waitServing(t)
	if got := p.String(); got != "[20 100]" {
		t.Fatalf("once a small state started Go's pace was set to %s, want [20 100]", got)
	}
	putALargeState(t, a.client)
	if got := p.String(); got != "[20 100 20]" {
		t.Fatalf("once the versions weighed more than the least size Go's pace was set to %s, want [20 100 20]", got)
	}

	deleted, err := a.client.Delete(short(t), "/k", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the writer's own compaction of what was deleted", func() bool {
		compacted, live, history := weightsOf(a)
		return compacted == deleted.Header.Revision && live+history < a.least()
	})
	if _, err := a.client.Put(short(t), "/small", "v"); err != nil {
		t.Fatal(err)
	}
	b := newNode(t, mem, "t/", nil)
	reached, release = holdTheStart(t, b)
	b.serve(t)
	<-reached
	release()
	eventually(t, "the standby following the writer", func() bool { return b.Ledger.Loaded() >= a.Ledger.Loaded() })
	if got := p.String(); got != "[20 100 20]" {
		t.Fatalf("after the state shrank and a second start read Go's pace was set to %s, want [20 100 20]", got)
	}
}

func TestStartsSideBySideKeepGoCollectingSoonerUntilTheLastEnds(t *testing.T) {
	p := paced(t)
	mem := testBucket(t)
	a := newNode(t, mem, "a/", nil)
	b := newNode(t, mem, "b/", nil)
	reachedA, releaseA := holdTheStart(t, a)
	reachedB, releaseB := holdTheStart(t, b)
	a.serve(t)
	b.serve(t)
	<-reachedA
	<-reachedB
	releaseA()
	a.waitServing(t)
	if got := p.String(); got != "[20]" {
		t.Fatalf("with one start ended and another reading Go's pace was set to %s, want [20]", got)
	}
	releaseB()
	b.waitServing(t)
	if got := p.String(); got != "[20 100]" {
		t.Fatalf("with both starts ended Go's pace was set to %s, want [20 100]", got)
	}
}

func TestAGOGCInTheEnvironmentIsLeftAsItIs(t *testing.T) {
	t.Setenv("GOGC", "150")
	p := paced(t)
	n := startNode(t, testBucket(t), "t/", func(cfg *Config) { cfg.Memory = 8 << 20 })
	n.waitServing(t)
	putALargeState(t, n.client)
	if got := p.String(); got != "[]" {
		t.Fatalf("with GOGC set Go's pace was set to %s", got)
	}
}

func putALargeState(t *testing.T, c *clientv3.Client) {
	t.Helper()
	for i := range 2 {
		if _, err := c.Put(short(t), fmt.Sprint("/k", i), strings.Repeat("v", 600<<10)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAStandbyThatFollowsALargeStateHasGoCollectSooner(t *testing.T) {
	p := paced(t)
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	b := startNode(t, mem, "t/", func(cfg *Config) { cfg.Memory = 8 << 20 })
	eventually(t, "the standby's start", func() bool { return p.String() == "[20 100 20 100]" })
	putALargeState(t, a.client)
	eventually(t, "the standby following the writer", func() bool { return b.Ledger.Loaded() >= a.Ledger.Loaded() })
	if got := p.String(); got != "[20 100 20 100 20]" {
		t.Fatalf("once the standby's versions weighed more than its least size Go's pace was set to %s, want [20 100 20 100 20]", got)
	}
}

func TestAStartFromACheckpointOfALargeStateHasGoCollectSooner(t *testing.T) {
	p := paced(t)
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	putALargeState(t, a.client)
	checkpointNow(t, a)
	a.stopInOrder(t)
	b := startNode(t, mem, "t/", func(cfg *Config) { cfg.Memory = 8 << 20 })
	b.waitServing(t)
	if got := p.String(); got != "[20 100 20]" {
		t.Fatalf("after a start from a checkpoint whose versions weigh more than the least size Go's pace was set to %s, want [20 100 20]", got)
	}
}
