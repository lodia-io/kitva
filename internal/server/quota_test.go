package server

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const quota = 100_000

func atTheQuota(t *testing.T) *testNode {
	t.Helper()
	n := startNode(t, testBucket(t), "t/", func(cfg *Config) { cfg.QuotaBytes = quota })
	n.waitServing(t)
	return n
}

func fillToTheQuota(t *testing.T, c *clientv3.Client, prefix string, value int) (created int) {
	t.Helper()
	for i := range quota / 256 {
		_, err := c.Put(short(t), fmt.Sprintf("%s%05d", prefix, i), strings.Repeat("v", value))
		if errors.Is(err, rpctypes.ErrNoSpace) {
			return i
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatalf("%d creates were not refused", quota/256)
	return 0
}

func inUse(t *testing.T, n *testNode) int64 {
	t.Helper()
	st, err := n.client.Status(short(t), n.client.Endpoints()[0])
	if err != nil {
		t.Fatal(err)
	}
	if st.DbSize != st.DbSizeInUse || st.DbSizeQuota != quota {
		t.Fatalf("Status answers a size of %d, %d in use and a quota of %d", st.DbSize, st.DbSizeInUse, st.DbSizeQuota)
	}
	return st.DbSizeInUse
}

func noSpace(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, rpctypes.ErrNoSpace) {
		t.Fatalf("%s: %v, want %v", what, err, rpctypes.ErrNoSpace)
	}
}

func TestHeartbeatsDeletesAndTheCompactRevKeyGoOnAtTheQuota(t *testing.T) {
	n := atTheQuota(t)
	c := n.client
	beat := "1"
	for _, kv := range [][2]string{{"compact_rev_key", "1"}, {"/lease", beat}} {
		if _, err := c.Put(short(t), kv[0], kv[1]); err != nil {
			t.Fatal(err)
		}
	}
	fillToTheQuota(t, c, "/o/", 1000)
	for range 50 {
		beat += "1"
		if _, err := c.Put(short(t), "/lease", beat); err != nil {
			t.Fatalf("a heartbeat one byte longer than the last at the quota: %v", err)
		}
	}
	for i := range 3 {
		got, err := c.Get(short(t), "compact_rev_key")
		if err != nil {
			t.Fatal(err)
		}
		kv := got.Kvs[0]
		resp, err := c.Txn(short(t)).
			If(clientv3.Compare(clientv3.Version("compact_rev_key"), "=", kv.Version)).
			Then(clientv3.OpPut("compact_rev_key", strconv.FormatInt(got.Header.Revision*1000, 10))).
			Else(clientv3.OpGet("compact_rev_key")).Commit()
		if err != nil || !resp.Succeeded {
			t.Fatalf("compact_rev_key's transaction %d at the quota: %v, %v", i, resp, err)
		}
	}
	if _, err := c.Delete(short(t), "/o/", clientv3.WithPrefix()); err != nil {
		t.Fatalf("a delete at the quota: %v", err)
	}
}

func TestACreateIsRefusedAtTheQuotaAndAcceptedAfterADelete(t *testing.T) {
	n := atTheQuota(t)
	created := fillToTheQuota(t, n.client, "/o/", 1000)
	next := clientv3.OpPut(fmt.Sprintf("/o/%05d", created), strings.Repeat("v", 1000))
	_, err := n.client.Txn(short(t)).Then(clientv3.OpDelete("/o/00000"), next).Commit()
	noSpace(t, "a create beside a delete of as much at the quota", err)
	resp, err := n.client.Txn(short(t)).If(clientv3.Compare(clientv3.Version("/o/00000"), "=", 0)).Then(next).Else(clientv3.OpPut("/o/00000", strings.Repeat("w", 1000))).Commit()
	if err != nil || resp.Succeeded {
		t.Fatalf("an update at the quota beside a create in the branch that does not run: %v, %v", resp, err)
	}
	if _, err := n.client.Delete(short(t), "/o/00000"); err != nil {
		t.Fatal(err)
	}
	if _, err := n.client.Do(short(t), next); err != nil {
		t.Fatalf("a create after a delete at the quota: %v", err)
	}
}

func TestAnUpdateThatGrowsIsRefusedASixteenthPastTheQuota(t *testing.T) {
	n := atTheQuota(t)
	fillToTheQuota(t, n.client, "/o/", 1000)
	room := quota + quota/16 - inUse(t, n)
	_, err := n.client.Put(short(t), "/o/00000", strings.Repeat("v", 1000+int(room)+1))
	noSpace(t, fmt.Sprintf("an update that grows by %d with %d left", room+1, room), err)
	if _, err := n.client.Put(short(t), "/o/00000", strings.Repeat("v", 1000+int(room))); err != nil {
		t.Fatalf("an update that grows by the %d left: %v", room, err)
	}
	if got := inUse(t, n); got != quota+quota/16 {
		t.Fatalf("after it %d is in use, want %d", got, quota+quota/16)
	}
	if _, err := n.client.Put(short(t), "/o/00001", "v"); err != nil {
		t.Fatalf("an update that shrinks past the quota: %v", err)
	}
}

func TestAGrantIsRefusedASixteenthPastTheQuotaAndAKeepaliveAndARevokeAreTakenThere(t *testing.T) {
	n := atTheQuota(t)
	lease, err := n.client.Grant(short(t), 600)
	if err != nil {
		t.Fatal(err)
	}
	fillToTheQuota(t, n.client, "/o/", 1000)
	for i := range quota / 256 {
		_, err := n.client.Grant(short(t), 600)
		if errors.Is(err, rpctypes.ErrNoSpace) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if i == quota/256-1 {
			t.Fatalf("%d grants were not refused", quota/256)
		}
	}
	if got := inUse(t, n); got > quota+quota/16 || got <= quota+quota/16-256 {
		t.Fatalf("grants were refused with %d in use, want them refused 256 bytes short of %d", got, quota+quota/16)
	}
	if _, err := n.client.KeepAliveOnce(short(t), lease.ID); err != nil {
		t.Fatalf("a keepalive at the quota: %v", err)
	}
	if _, err := n.client.Revoke(short(t), lease.ID); err != nil {
		t.Fatalf("a revoke at the quota: %v", err)
	}
}

func TestACreateBesideAPutThatKeepsItsValueIsRefusedAtTheQuota(t *testing.T) {
	n := atTheQuota(t)
	if _, err := n.client.Put(short(t), "/big", strings.Repeat("v", 10_000)); err != nil {
		t.Fatal(err)
	}
	fillToTheQuota(t, n.client, "/o/", 1000)
	before := inUse(t, n)
	_, err := n.client.Txn(short(t)).Then(clientv3.OpPut("/big", "", clientv3.WithIgnoreValue()), clientv3.OpPut("/o/new", strings.Repeat("v", 1000))).Commit()
	noSpace(t, "a create beside a put that keeps a value of 10,000 B, at the quota", err)
	if got := inUse(t, n); got != before {
		t.Fatalf("after it %d is in use, want the %d before it", got, before)
	}
}

func TestAPutOfAKeyADeleteToTheEndTookIsNoCreateAtTheQuota(t *testing.T) {
	n := atTheQuota(t)
	last := fmt.Sprintf("/o/%05d", fillToTheQuota(t, n.client, "/o/", 1000)-1)
	value := strings.Repeat("v", 1000)
	before := inUse(t, n)
	if _, err := n.client.Txn(short(t)).Then(clientv3.OpDelete(last, clientv3.WithFromKey()), clientv3.OpPut(last, value)).Commit(); err != nil {
		t.Fatalf("a delete of %s to the end, then a put of it as it was, at the quota: %v", last, err)
	}
	if got := inUse(t, n); got != before {
		t.Fatalf("after it %d is in use, want the %d before it", got, before)
	}
	grows := len(last) + len(value) + 256
	if _, err := n.client.Txn(short(t)).Then(clientv3.OpDelete(last, clientv3.WithFromKey()), clientv3.OpPut(last, value+strings.Repeat("v", grows))).Commit(); err != nil {
		t.Fatalf("a delete of %s to the end, then a put of it %d B heavier, at the quota: %v", last, grows, err)
	}
	if got := inUse(t, n); got != before+int64(grows) {
		t.Fatalf("after it %d is in use, want %d", got, before+int64(grows))
	}
	if _, err := n.client.Txn(short(t)).Then(clientv3.OpDelete("/o/", clientv3.WithFromKey()), clientv3.OpPut(last, value)).Commit(); err != nil {
		t.Fatalf("a delete of every key to the end, then a put of %s as it was, at the quota: %v", last, err)
	}
	if got, want := inUse(t, n), int64(len(last)+len(value)+256); got != want {
		t.Fatalf("after it %d is in use, want %d", got, want)
	}
}

func TestValuesOf30BAreRefusedAtTheQuotasWeightNotAtTheirBytes(t *testing.T) {
	n := atTheQuota(t)
	weight := len("/s/00000") + 30 + 256
	if created := fillToTheQuota(t, n.client, "/s/", 30); created != quota/weight {
		t.Fatalf("%d keys of 30 B were created under a quota of %d, want %d", created, quota, quota/weight)
	}
	if got := inUse(t, n); got != int64(quota/weight*weight) {
		t.Fatalf("Status answers %d in use, want %d", got, quota/weight*weight)
	}
}

func warnings(l *logLines) []string {
	var out []string
	for _, line := range l.aboveInfo() {
		if strings.Contains(line, "the state weighs more than the quota") {
			out = append(out, line)
		}
	}
	return out
}

func putKiBs(t *testing.T, c *clientv3.Client, n int) {
	t.Helper()
	for i := range n {
		if _, err := c.Put(short(t), fmt.Sprintf("/o/%05d", i), strings.Repeat("v", 1000)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAWriterThatBeginsAboveItsQuotaWarns(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	putKiBs(t, a.client, 10)
	a.stopInOrder(t)
	logged := &logLines{}
	b := startNode(t, mem, "t/", func(cfg *Config) {
		cfg.QuotaBytes = 4096
		cfg.Log = slog.New(slog.NewTextHandler(logged, nil))
	})
	b.waitServing(t)
	want := fmt.Sprintf("weight=%d quota=4096", 10*(len("/o/00000")+1000+256))
	if got := warnings(logged); len(got) != 1 || !strings.Contains(got[0], want) {
		t.Fatalf("a writer that begins above its quota warned %q, want once with %s", got, want)
	}
	if _, err := b.client.Put(short(t), "/o/00000", strings.Repeat("w", 1000)); err != nil {
		t.Fatalf("an update that does not grow, past the quota and a sixteenth: %v", err)
	}
	_, err := b.client.Put(short(t), "/o/00000", strings.Repeat("w", 1001))
	noSpace(t, "an update that grows, past the quota and a sixteenth", err)
}

func TestAWriterWhoseOwnLoadAsItBeginsPassesItsQuotaWarns(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	putKiBs(t, a.client, 3)
	logged := &logLines{}
	b := newNode(t, mem, "t/", func(cfg *Config) {
		cfg.QuotaBytes = 4096
		cfg.Log = slog.New(slog.NewTextHandler(logged, nil))
	})
	var hold atomic.Bool
	held, let := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(let) })
	t.Cleanup(release)
	b.gate.onCall = func(op, key string) {
		if op == "get" && key == "t/lock" && hold.CompareAndSwap(true, false) {
			close(held)
			<-let
		}
	}
	b.serve(t)
	eventually(t, "the standby following the writer", func() bool { return b.Ledger.Loaded() >= a.Ledger.Loaded() })
	hold.Store(true)
	select {
	case <-held:
	case <-time.After(10 * time.Second):
		t.Fatal("the standby does not read the lock")
	}
	if got := warnings(logged); len(got) != 0 {
		t.Fatalf("a standby below its quota warned %q", got)
	}
	putKiBs(t, a.client, 13)
	a.stopInOrder(t)
	release()
	b.waitServing(t)
	want := fmt.Sprintf("weight=%d quota=4096", 13*(len("/o/00000")+1000+256))
	if got := warnings(logged); len(got) != 1 || !strings.Contains(got[0], want) {
		t.Fatalf("a writer whose own load as it begins passes its quota warned %q, want once with %s", got, want)
	}
}

func TestAStandbyThatFollowsPastItsQuotaWarnsOnce(t *testing.T) {
	mem := testBucket(t)
	a := startNode(t, mem, "t/", nil)
	a.waitServing(t)
	logged := &logLines{}
	b := startNode(t, mem, "t/", func(cfg *Config) {
		cfg.QuotaBytes = 4096
		cfg.Log = slog.New(slog.NewTextHandler(logged, nil))
	})
	w := len("/o/00000") + 1000 + 256
	for range 2 {
		putKiBs(t, a.client, 10)
		eventually(t, "the standby following the writer", func() bool { return b.Ledger.Loaded() >= a.Ledger.Loaded() })
	}
	got := warnings(logged)
	var weight int
	if len(got) == 1 {
		_, field, _ := strings.Cut(got[0], "weight=")
		_, _ = fmt.Sscanf(field, "%d quota=4096", &weight)
	}
	if weight <= 4096 || weight > 10*w || weight%w != 0 {
		t.Fatalf("a standby that follows past a quota of 4096 to %d warned %q, want once with what it held then", 10*w, got)
	}
}
