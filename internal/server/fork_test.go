package server

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"

	"go.kitva.io/kitva/internal/journals"
	"go.kitva.io/kitva/internal/ledger"
	"go.kitva.io/kitva/internal/mvcc"
	"go.kitva.io/kitva/journal"
)

func fork(t *testing.T, source journal.Journal, from string, child journal.Journal, to string) (*ledger.Forked, *Server) {
	t.Helper()
	s := New(Config{Log: testLog()})
	f, err := ledger.Fork(t.Context(), ledger.Config{Journal: source, Prefix: from, Log: testLog()}, ledger.Config{Journal: child, Prefix: to, Log: testLog()}, s)
	if err != nil {
		t.Fatal(err)
	}
	return f, s
}

func leasesOf(s *Server) []string {
	leases := s.kv.Leases()
	slices.SortFunc(leases, func(a, b *mvcc.Lease) int { return cmp.Compare(a.ID, b.ID) })
	var out []string
	for _, l := range leases {
		out = append(out, fmt.Sprintf("%d for %d s on %q", l.ID, l.TTL, l.Keys()))
	}
	return out
}

func loaded(t *testing.T, j journal.Journal, prefix string) *Server {
	t.Helper()
	led, err := ledger.Open(t.Context(), ledger.Config{Journal: j, Prefix: prefix, TTL: testTTL, Renew: testRenew, Log: testLog()})
	if err != nil {
		t.Fatal(err)
	}
	s := New(Config{Log: testLog()})
	if err := led.Load(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestAForkIntoADirectoryHoldsItsSourcesRevisionsLeasesAndCompactions(t *testing.T) {
	source := testBucket(t)
	a := startNode(t, source, "t/", nil)
	a.waitServing(t)
	lease := func(ttl int64, keys ...string) {
		t.Helper()
		got, err := a.client.Grant(short(t), ttl)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			if _, err := a.client.Put(short(t), k, "leased", clientv3.WithLease(got.ID)); err != nil {
				t.Fatal(err)
			}
		}
	}
	putN(t, a.client, "k", 10)
	lease(600, "/l/1", "/l/2")
	if _, err := a.client.Compact(short(t), 4); err != nil {
		t.Fatal(err)
	}
	checkpointNow(t, a)
	putN(t, a.client, "k", 5)
	lease(900, "/l/3")
	lease(1200)
	if _, err := a.client.Delete(short(t), "/l/1"); err != nil {
		t.Fatal(err)
	}
	compacted := putN(t, a.client, "k", 2) - 1
	if _, err := a.client.Compact(short(t), compacted); err != nil {
		t.Fatal(err)
	}
	before := loaded(t, source, "t/")

	ctx, stop := context.WithCancel(t.Context())
	var written atomic.Int64
	go func() {
		for ctx.Err() == nil {
			if _, err := a.client.Put(ctx, fmt.Sprintf("/after/%d", written.Load()), "v"); err == nil {
				written.Add(1)
			}
		}
	}()
	eventually(t, "writes while the fork runs", func() bool { return written.Load() > 5 })
	acknowledged := before.visible + written.Load()
	u, err := journals.Parse("file://" + t.TempDir() + "?prefix=x/")
	if err != nil {
		t.Fatal(err)
	}
	opened, err := journals.Open(t.Context(), u)
	if err != nil {
		t.Fatal(err)
	}
	f, held := fork(t, source, "t/", opened.Journal, u.Prefix)
	if f.Revision < acknowledged || f.Keys != int64(held.kv.Keys()) {
		t.Fatalf("the fork stands at %+v, where its source had acknowledged revision %d before it", *f, acknowledged)
	}

	eventually(t, "a write after the fork", func() bool { return before.visible+written.Load() > f.Revision })
	stop()

	child := loaded(t, opened.Journal, u.Prefix)
	if differs := stateDiffers(held, child); differs != "" || child.kv.CompactRev() != compacted {
		t.Errorf("the child starts with another state than the fork loaded: %s, compacted at %d of %d", differs, child.kv.CompactRev(), compacted)
	}
	if got, want := leasesOf(child), leasesOf(before); len(want) != 3 || !slices.Equal(got, want) {
		t.Errorf("the child has the leases %v, want its source's %v", got, want)
	}

	x := startNode(t, opened.Journal, u.Prefix, nil)
	x.waitServing(t)
	got, err := x.client.Get(short(t), "", clientv3.WithPrefix(), clientv3.WithRev(f.Revision))
	if err != nil || got.Header.Revision != f.Revision || got.Count != f.Keys {
		t.Errorf("the child serves %d keys at revision %d: %v, want %+v", got.Count, got.Header.Revision, err, *f)
	}
	_, err = x.client.Compact(short(t), compacted)
	mustBeCompacted(t, "the source's compaction made again on the child", err)
	_, err = valueAt(t, x.client, "k", compacted)
	mustBeCompacted(t, "a read of the child below the fork", err)
}

func TestAForkAndItsSourceShareNothingTheyWrite(t *testing.T) {
	j := testBucket(t)
	a := startNode(t, j, "t/", nil)
	a.waitServing(t)
	var rev int64
	write := func(from, to int) {
		t.Helper()
		for i := from; i <= to; i++ {
			var err error
			if rev, err = bump(t.Context(), a.client, rev, i); err != nil {
				t.Fatal(err)
			}
		}
	}
	write(1, 16)
	checkpointNow(t, a)
	write(17, 20)
	f, _ := fork(t, j, "t/", j, "x/")
	if f.Revision != rev {
		t.Fatalf("the fork stands at %+v, its source at %d", *f, rev)
	}

	x := startNode(t, j, "x/", nil)
	x.waitServing(t)
	if n, at := counter(t, x.client); n != 20 || at != rev {
		t.Fatalf("the fork has the counter at %d (%d)", n, at)
	}
	at, err := bump(t.Context(), x.client, rev, 1000)
	if err != nil {
		t.Fatal(err)
	}
	write(21, 40)
	checkpointNow(t, a)
	write(41, 60)
	checkpointNow(t, a)
	for i := 1001; i <= 1003; i++ {
		checkpointNow(t, x)
		if at, err = bump(t.Context(), x.client, at, i); err != nil {
			t.Fatal(err)
		}
	}
	if n, _ := counter(t, x.client); n != 1003 {
		t.Fatalf("the source's writes reached the fork: %d", n)
	}
	if n, _ := counter(t, a.client); n != 60 {
		t.Fatalf("the fork's writes reached the source: %d", n)
	}

	x.stopInOrder(t)
	a.stopInOrder(t)
	for prefix, want := range map[string]int{"t/": 60, "x/": 1003} {
		n := startNode(t, j, prefix, nil)
		n.waitServing(t)
		if got, _ := counter(t, n.client); got != want {
			t.Fatalf("%s after a restart: %d, want %d", prefix, got, want)
		}
	}
}
