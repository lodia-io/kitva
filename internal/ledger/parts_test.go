package ledger

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/klauspost/compress/zstd"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/sim"
	"go.kitva.io/kitva/journal"
)

func partKeys(h *harness) []string {
	return slices.DeleteFunc(h.list("t/checkpoint/"), func(k string) bool { return !strings.HasPrefix(k, key("t/", "checkpoint", 2)+".") })
}

func randomKVs(n, size int, seed byte) []*mvccpb.KeyValue {
	src := rand.NewChaCha8([32]byte{seed})
	kvs := make([]*mvccpb.KeyValue, n)
	for i := range kvs {
		value := make([]byte, size)
		_, _ = src.Read(value)
		kvs[i] = &mvccpb.KeyValue{Key: fmt.Appendf(nil, "/k/%04d", i), Value: value, ModRevision: 2, CreateRevision: 2, Version: 1}
	}
	return kvs
}

func clones(kvs []*mvccpb.KeyValue) []*mvccpb.KeyValue {
	out := make([]*mvccpb.KeyValue, len(kvs))
	for i, kv := range kvs {
		out[i] = proto.Clone(kv).(*mvccpb.KeyValue)
	}
	return out
}

func writerWith(h *harness, cfg Config) *Ledger {
	h.t.Helper()
	cfg.Prefix, cfg.TTL, cfg.Renew = "t/", 600*time.Millisecond, 100*time.Millisecond
	var l *Ledger
	if cfg.Journal == nil {
		l, _ = h.openWith(cfg)
	} else {
		cfg.Log = h.log
		var err error
		l, err = Open(h.ctx, cfg)
		h.must(err)
		h.ledgers = append(h.ledgers, l)
	}
	h.must(l.Acquire(h.ctx, func() {}))
	h.must(l.Begin(h.ctx, &recorded{}))
	return l
}

func TestACheckpointIsWrittenAsPartsWithTheLeasesFirstAndRestoresWhole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 1 << 10})
		h.must(a.Append(h.ctx, txn(2)))
		var leases []*kitvapb.LeaseGrant
		for id := int64(1000); id > 0; id-- {
			leases = append(leases, &kitvapb.LeaseGrant{Id: id, Ttl: 60})
		}
		kvs := randomKVs(100, 100, 1)
		want := clones(kvs)
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, leases, kvs))

		k := key("t/", "checkpoint", 2)
		c, err := sim.ReadCheckpoint(h.ctx, h.mem, k)
		if err != nil {
			t.Fatal(err)
		}
		if h := c.Header; h.Format != 1 || h.LeaseCount != 1000 || h.Keys != 100 {
			t.Errorf("the header is %v", h)
		}
		var named []string
		for _, p := range c.Header.Parts {
			named = append(named, partKey(k, p))
		}
		slices.Sort(named)
		if got := partKeys(h); len(got) < 6 || !slices.Equal(got, named) {
			t.Errorf("the journal holds the parts %v, the header names %v", got, named)
		}

		b, _ := h.open()
		state := &recorded{}
		h.must(b.Load(h.ctx, state))
		for i, l := range state.leases {
			if l.Id != int64(i+1) || l.Ttl != 60 {
				t.Fatalf("lease %d restored as %v", i, l)
			}
		}
		if len(state.leases) != 1000 {
			t.Errorf("%d leases restored, want 1000", len(state.leases))
		}
		if !slices.EqualFunc(state.kvs, want, func(a, b *mvccpb.KeyValue) bool { return proto.Equal(a, b) }) {
			t.Errorf("%d keys restored, not the %d written", len(state.kvs), len(want))
		}
	})
}

func TestAPartIsCutOnceItsBytesAndThoseTheEncoderHoldsReachItsSize(t *testing.T) {
	for _, c := range []struct {
		name                 string
		partBytes, keys, val int
		most                 int64
	}{
		{"of 16 KiB, a fourth of the encoder's block", 16 << 10, 200, 1 << 10, 16<<10 + 1<<10 + 512},
		{"of 6 MiB, with values of 1.5 MiB", 0, 12, 3 << 19, 8 << 20},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a := writerWith(h, Config{PartBytes: c.partBytes})
				h.must(a.Append(h.ctx, txn(2)))
				h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, randomKVs(c.keys, c.val, 2)))
				var sizes []int64
				for _, k := range partKeys(h) {
					data, _, err := h.mem.Get(h.ctx, k)
					h.must(err)
					sizes = append(sizes, int64(len(data)))
				}
				if len(sizes) < 2 || slices.Max(sizes) > c.most {
					t.Errorf("the parts hold %v bytes, want two or more of %d at most", sizes, c.most)
				}
			})
		})
	}
}

func damage(h *harness, k string, change func([]byte) []byte) {
	h.t.Helper()
	data, tag, err := h.mem.Get(h.ctx, k)
	h.must(err)
	_, err = h.mem.Replace(h.ctx, k, change(slices.Clone(data)), tag)
	h.must(err)
}

func flip(at func(int) int) func([]byte) []byte {
	return func(b []byte) []byte {
		b[at(len(b))] ^= 0x10
		return b
	}
}

func recount(t *testing.T, change func(*kitvapb.CheckpointHeader)) func([]byte) []byte {
	return func(data []byte) []byte {
		dec, err := zstd.NewReader(bytes.NewReader(data[4:]), zstd.WithDecoderConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		defer dec.Close()
		all, err := io.ReadAll(dec)
		if err != nil {
			t.Fatal(err)
		}
		in := bytes.NewReader(all)
		header := &kitvapb.CheckpointHeader{}
		if err := (protodelim.UnmarshalOptions{MaxSize: -1}).UnmarshalFrom(in, header); err != nil {
			t.Fatal(err)
		}
		change(header)
		var plain bytes.Buffer
		if _, err := protodelim.MarshalTo(&plain, header); err != nil {
			t.Fatal(err)
		}
		_, _ = in.WriteTo(&plain)
		enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		defer enc.Close()
		out := enc.EncodeAll(plain.Bytes(), make([]byte, 4))
		binary.BigEndian.PutUint32(out, crc32.Checksum(out[4:], castagnoli))
		return out
	}
}

func TestEachObjectOfACheckpointIsCheckedWholeBeforeAByteOfItIsDecoded(t *testing.T) {
	for _, c := range []struct {
		name   string
		damage func(h *harness, header string, parts []string)
		want   string
	}{
		{"a byte of the header object changed", func(h *harness, header string, _ []string) {
			damage(h, header, flip(func(n int) int { return n / 2 }))
		}, "its header object does not match its sum"},
		{"a byte of its sum changed", func(h *harness, header string, _ []string) {
			damage(h, header, flip(func(int) int { return 0 }))
		}, "its header object does not match its sum"},
		{"a byte of a part changed", func(h *harness, _ string, parts []string) {
			damage(h, parts[1], flip(func(n int) int { return n / 2 }))
		}, "does not hold what its name says"},
		{"a part cut short", func(h *harness, _ string, parts []string) {
			damage(h, parts[1], func(b []byte) []byte { return b[:len(b)-1] })
		}, "does not hold what its name says"},
		{"a key more counted than it holds", func(h *harness, header string, _ []string) {
			damage(h, header, recount(h.t, func(c *kitvapb.CheckpointHeader) { c.Keys++ }))
		}, "50 leases and 40 keys, where its header says 50 and 41"},
		{"a lease fewer counted than it holds", func(h *harness, header string, _ []string) {
			damage(h, header, recount(h.t, func(c *kitvapb.CheckpointHeader) { c.LeaseCount-- }))
		}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a := writerWith(h, Config{PartBytes: 256})
				h.must(a.Append(h.ctx, txn(2)))
				var leases []*kitvapb.LeaseGrant
				for id := range int64(50) {
					leases = append(leases, &kitvapb.LeaseGrant{Id: id + 1, Ttl: 60})
				}
				h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, leases, randomKVs(40, 50, 3)))
				k := key("t/", "checkpoint", 2)
				c.damage(h, k, partKeys(h))
				b, _ := h.open()
				_, err := b.readCheckpoint(h.ctx, k, b.patience())
				if !errors.Is(err, errDamaged) || !strings.Contains(fmt.Sprint(err), c.want) {
					t.Errorf("the read answered %v, want it damaged: %q", err, c.want)
				}
			})
		})
	}
}

type keeping struct {
	journal.Journal
	cut func(key string) bool

	mu       sync.Mutex
	first    map[string][]byte
	waiting  map[string]bool
	inFlight int
	most     int
}

func (k *keeping) Create(ctx context.Context, key string, data []byte) (string, error) {
	k.mu.Lock()
	_, sent := k.first[key]
	if !sent {
		k.first[key] = data
	}
	cut := !sent && k.cut(key)
	k.waiting[key] = cut
	k.inFlight++
	k.most = max(k.most, k.inFlight)
	k.mu.Unlock()
	defer func() {
		k.mu.Lock()
		k.waiting[key] = false
		k.inFlight--
		k.mu.Unlock()
	}()
	if cut {
		<-ctx.Done()
		return "", ctx.Err()
	}
	if strings.Contains(key, "checkpoint/") {
		time.Sleep(2 * time.Second)
	}
	return k.Journal.Create(ctx, key, data)
}

func TestTwoPartsAreOnTheirWayAtOnceAndABufferIsFilledAgainOnlyOnceItsFirstSendSucceeded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		k := &keeping{Journal: &wire{Journal: h.mem, t: t}, first: map[string][]byte{}, waiting: map[string]bool{}}
		header := key("t/", "checkpoint", 2)
		var parts []string
		var held bool
		k.cut = func(name string) bool {
			switch {
			case name == header:
				for _, p := range parts {
					held = held || k.waiting[p]
				}
			case strings.HasPrefix(name, header+"."):
				parts = append(parts, name)
				return len(parts) == 2
			}
			return false
		}
		a := writerWith(h, Config{Journal: k, PartBytes: 4 << 10})
		h.must(a.Append(h.ctx, txn(2)))
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, randomKVs(100, 1<<10, 4)))
		if held {
			t.Errorf("the header was created while a part's send was on its way")
		}
		if len(parts) < 10 || k.most != 2 {
			t.Errorf("%d parts were sent, at most %d at once, want ten or more and two", len(parts), k.most)
		}
		data := k.first[parts[1]]
		if sum := sha256.Sum256(data); partKey(header, sum[:]) != parts[1] {
			t.Errorf("the bytes of %s were changed after its first send was cut", parts[1])
		}
	})
}

func TestAKeyIsLetGoOnceItIsEncoded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{})
		h.must(a.Append(h.ctx, txn(2)))
		kvs := randomKVs(10, 10, 5)
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, kvs))
		if slices.ContainsFunc(kvs, func(kv *mvccpb.KeyValue) bool { return kv != nil }) {
			t.Errorf("the checkpoint holds on to keys it encoded: %v", kvs)
		}
	})
}

func TestTheLastCheckpointsSizesAreThoseItsNodeWroteOrRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 4 << 10})
		h.must(a.Append(h.ctx, txn(2)))
		leases := []*kitvapb.LeaseGrant{{Id: 1, Ttl: 60}, {Id: 2, Ttl: 60}}
		kvs := randomKVs(100, 1<<10, 4)
		raw := 0
		for _, lease := range leases {
			n, _ := protodelim.MarshalTo(io.Discard, lease)
			raw += n
		}
		for _, kv := range kvs {
			n, _ := protodelim.MarshalTo(io.Discard, kv)
			raw += n
		}
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, leases, kvs))
		stored := 0
		for _, k := range h.list("t/checkpoint/") {
			data, _, err := h.mem.Get(h.ctx, k)
			h.must(err)
			stored += len(data)
		}
		if _, _, s, r := a.SinceCheckpoint(); s != stored || r != raw {
			t.Errorf("the writer's last checkpoint stored %d and held %d, want %d and %d", s, r, stored, raw)
		}
		b, _ := h.open()
		h.must(b.Load(h.ctx, &recorded{}))
		if _, _, s, r := b.SinceCheckpoint(); s != stored || r != raw {
			t.Errorf("the reader's last checkpoint stored %d and held %d, want %d and %d", s, r, stored, raw)
		}
	})
}

func TestCutReturnsTheLastIndexAndStartsTheLogsCountAnew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		for rev := int64(2); rev <= 4; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
		}
		if n, b, _, _ := a.SinceCheckpoint(); n != 4 || b == 0 {
			t.Errorf("before the cut the log took %d segments and %d bytes, want 4", n, b)
		}
		if at := a.Cut(); at != 4 {
			t.Errorf("the cut is at %d, want 4", at)
		}
		if n, b, _, _ := a.SinceCheckpoint(); n != 0 || b != 0 {
			t.Errorf("after the cut the log took %d segments and %d bytes, want none", n, b)
		}
		h.must(a.Append(h.ctx, txn(5)))
		if n, _, _, _ := a.SinceCheckpoint(); n != 1 || a.Cut() != 5 {
			t.Errorf("after one more segment the log took %d, want 1, and the cut is not at 5", n)
		}
	})
}

func TestNoIndexIsTriedTwice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		h.must(a.Append(h.ctx, txn(2)))
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, nil))
		aw.forget()
		if err := a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, nil); err != nil || len(aw.sent("create", "*")) > 0 {
			t.Errorf("a checkpoint again at the index written answered %v and sent %v", err, aw.sent("create", "*"))
		}
		h.must(a.Append(h.ctx, txn(3)))
		aw.on("create", key("t/", "checkpoint", 3), fail, every)
		failed := a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 3}, nil, nil)
		if failed == nil {
			t.Fatal("the checkpoint whose sends all failed answered nil")
		}
		aw.heal()
		aw.forget()
		if err := a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 3}, nil, nil); !errors.Is(err, failed) || len(aw.sent("create", "*")) > 0 {
			t.Errorf("a checkpoint again at the index that failed answered %v and sent %v, want %v and nothing sent", err, aw.sent("create", "*"), failed)
		}
		h.must(a.Append(h.ctx, txn(4)))
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 4}, nil, nil))
	})
}

var errNoSpace = errors.New("no space left on the device")

type filling struct {
	journal.Journal
	room int

	mu   sync.Mutex
	used map[string]int
}

func (f *filling) Create(ctx context.Context, key string, data []byte) (string, error) {
	if !strings.Contains(key, "checkpoint/") {
		return f.Journal.Create(ctx, key, data)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	total := len(data)
	for _, n := range f.used {
		total += n
	}
	if total > f.room {
		return "", errNoSpace
	}
	tag, err := f.Journal.Create(ctx, key, data)
	if err == nil {
		f.used[key] = len(data)
	}
	return tag, err
}

func (f *filling) Delete(ctx context.Context, keys ...string) error {
	err := f.Journal.Delete(ctx, keys...)
	if err == nil {
		f.mu.Lock()
		for _, k := range keys {
			delete(f.used, k)
		}
		f.mu.Unlock()
	}
	return err
}

func TestAStoreWhoseSpaceEndsMidCheckpointHoldsNoMoreAfterTwentyTriesThanAfterOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		f := &filling{Journal: &wire{Journal: h.mem, t: t}, room: 64 << 10, used: map[string]int{}}
		a := writerWith(h, Config{Journal: f, PartBytes: 8 << 10})
		var held []int
		for try := range 20 {
			h.must(a.Append(h.ctx, txn(int64(try+2))))
			if err := a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: int64(try + 2)}, nil, randomKVs(100, 1<<10, 6)); !errors.Is(err, errNoSpace) {
				t.Fatalf("try %d answered %v", try, err)
			}
			held = append(held, len(h.list("t/checkpoint/")))
		}
		if slices.Max(held) > 0 {
			t.Errorf("after each try the journal held %v objects under checkpoint/, want none", held)
		}
	})
}

func TestTheCheckpointOfANodeThatStopsSendsNothingOnceItStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		w := &wire{Journal: h.mem, t: t}
		a := writerWith(h, Config{Journal: w, PartBytes: 1 << 10})
		h.must(a.Append(h.ctx, txn(2)))
		held := []*plan{w.on("create", "t/checkpoint/*", hold, second), w.on("create", "t/checkpoint/*", hold)}
		ctx, stop := context.WithCancel(h.ctx)
		kvs := randomKVs(20, 1<<10, 8)
		done := make(chan error, 1)
		go func() {
			done <- a.Checkpoint(ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, kvs)
		}()
		for _, p := range held {
			<-p.reached
		}
		synctest.Wait()
		creates := len(w.sent("create", "t/checkpoint/*"))
		stop()
		err := <-done
		synctest.Wait()
		creates = len(w.sent("create", "t/checkpoint/*")) - creates
		deletes := w.sent("delete", "t/checkpoint/*")
		for _, p := range held {
			p.open()
		}
		if !Canceled(ctx, err) || len(deletes) > 0 {
			t.Errorf("a checkpoint whose node stopped answered %v and sent %d deletes, want its cancellation and none", err, len(deletes))
		}
		if left := len(slices.DeleteFunc(kvs, func(kv *mvccpb.KeyValue) bool { return kv == nil })); creates > 1 || left == 0 {
			t.Errorf("after the stop the checkpoint sent %d creates and left %d keys unencoded, want the part that waited for its turn alone and the keys after it", creates, left)
		}
	})
}

func TestAHeaderWhoseSendsFailedAndWhoseFirstLandsLateFindsItsParts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 256})
		aw := h.wires[len(h.wires)-1]
		h.must(a.Append(h.ctx, txn(2)))
		k := key("t/", "checkpoint", 2)
		stranded := aw.on("create", k, strand)
		for range sends - 1 {
			aw.on("create", k, fail)
		}
		if err := a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, randomKVs(20, 50, 7)); err == nil {
			t.Fatal("the checkpoint whose header's sends all failed answered nil")
		}
		h.must(stranded.land())
		if _, err := sim.ReadCheckpoint(h.ctx, h.mem, k); err != nil || len(partKeys(h)) < 2 {
			t.Errorf("the header landed and its checkpoint does not read whole: %v", err)
		}
	})
}

type reading struct {
	journal.Journal

	mu       sync.Mutex
	inFlight int
	most     int
}

func (r *reading) Get(ctx context.Context, key string) ([]byte, string, error) {
	if !strings.Contains(key, "checkpoint/") {
		return r.Journal.Get(ctx, key)
	}
	r.mu.Lock()
	r.inFlight++
	r.most = max(r.most, r.inFlight)
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.inFlight--
		r.mu.Unlock()
	}()
	time.Sleep(2 * time.Second)
	return r.Journal.Get(ctx, key)
}

func TestFourPartsAreReadAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 256})
		h.must(a.Append(h.ctx, txn(2)))
		kvs := randomKVs(20, 300, 9)
		want := clones(kvs)
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, kvs))
		r := &reading{Journal: &wire{Journal: h.mem, t: t}}
		b, err := Open(h.ctx, Config{Journal: r, Prefix: "t/", TTL: 600 * time.Millisecond, Renew: 100 * time.Millisecond, Log: h.log})
		h.must(err)
		h.ledgers = append(h.ledgers, b)
		state := &recorded{}
		h.must(b.Load(h.ctx, state))
		if parts := len(partKeys(h)); parts < 10 || r.most != 4 || !slices.EqualFunc(state.kvs, want, func(a, b *mvccpb.KeyValue) bool { return proto.Equal(a, b) }) {
			t.Errorf("%d parts were read, at most %d at once, and %d keys restored, want ten or more, four and the %d written", parts, r.most, len(state.kvs), len(want))
		}
	})
}

func TestTheStartAndAForkTakeHeadersAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 256})
		h.must(a.Append(h.ctx, txn(2)))
		h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 2}, nil, randomKVs(20, 50, 7)))
		h.must(a.Append(h.ctx, txn(3)))
		orphan := []byte("a part whose header never came")
		sum := sha256.Sum256(orphan)
		_, err := h.mem.Create(h.ctx, partKey(key("t/", "checkpoint", 3), sum[:]), orphan)
		h.must(err)

		b, _ := h.open()
		state := &recorded{}
		h.must(b.Load(h.ctx, state))
		if state.restored != 2 || len(state.kvs) != 20 || b.Loaded() != 3 {
			t.Errorf("the start restored revision %d with %d keys and loaded %d, want checkpoint 2 and the log to 3", state.restored, len(state.kvs), b.Loaded())
		}
		root, err := Fork(h.ctx, h.mem, "t/", "x/")
		h.must(err)
		if root.Checkpoint != 2 {
			t.Errorf("the fork took checkpoint %d, want 2", root.Checkpoint)
		}
	})
}

func TestACollectionDeletesEveryObjectOfACheckpointBelowItsFloorUnlessAPinNamesItsIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := writerWith(h, Config{PartBytes: 256})
		plant := func(at uint64) string {
			orphan := fmt.Appendf(nil, "a part of %d whose header never came", at)
			sum := sha256.Sum256(orphan)
			k := partKey(key("t/", "checkpoint", at), sum[:])
			_, err := h.mem.Create(h.ctx, k, orphan)
			h.must(err)
			return k
		}
		for rev := int64(2); rev <= 5; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
			h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: rev}, nil, randomKVs(10, 50, byte(rev))))
			if rev == 2 {
				_, err := Fork(h.ctx, h.mem, "t/", "x/")
				h.must(err)
			}
		}
		below, above := plant(3), plant(6)
		before := h.list("t/checkpoint/")
		h.must(a.Collect(h.ctx))
		var want []string
		for _, k := range before {
			if n, _ := index(k); n != 3 {
				want = append(want, k)
			}
		}
		if got := h.list("t/checkpoint/"); !slices.Equal(got, want) || !slices.Contains(got, above) || slices.Contains(got, below) || len(partKeys(h)) == 0 {
			t.Errorf("the collection at floor %d left %v of %v, want all but those of index 3", h.mem.LockOf("t/").Floor, got, before)
		}
	})
}

func TestACollectionsFloorComesFromCheckpointsItsNodeReadWholeOrWroteAndNeverFromAList(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2, 2)
		h.must(a.Append(h.ctx, txn(3)))
		_, err := h.mem.Create(h.ctx, key("t/", "checkpoint", 3), []byte("a header no node wrote whole"))
		h.must(err)
		h.mem.Excuse(key("t/", "checkpoint", 3))
		h.must(a.Append(h.ctx, txn(4)))
		h.checkpoint(a, 4, 4)
		if floor := h.mem.LockOf("t/").Floor; floor != 2 || !slices.Contains(h.list("t/checkpoint/"), key("t/", "checkpoint", 2)) {
			t.Errorf("the collection raised the floor to %d and left %v, want 2 and checkpoint 2", floor, h.list("t/checkpoint/"))
		}
	})
}
