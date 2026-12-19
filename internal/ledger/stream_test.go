package ledger

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/sim"
	"go.kitva.io/kitva/journal"
)

func renewal(writer string, i int) *kitvapb.Segment {
	value := fmt.Appendf(nil, `{"kind":"Lease","apiVersion":"coordination.k8s.io/v1","metadata":{"name":"node-%d","namespace":"kube-node-lease","uid":"6f1c5c2e-1f6e-4f62-9d1a-%012d","resourceVersion":"%d","managedFields":[{"manager":"kubelet","operation":"Update","apiVersion":"coordination.k8s.io/v1","time":"2026-12-18T10:%02d:%02dZ"}]},"spec":{"holderIdentity":"node-%d","leaseDurationSeconds":40,"renewTime":"2026-12-18T10:%02d:%02d.%06dZ"}}`, i%7, i%7, 1000+i, i/60%60, i%60, i%7, i/60%60, i%60, i*7919%1000000)
	kv := &mvccpb.KeyValue{Key: fmt.Appendf(nil, "/registry/leases/kube-node-lease/node-%d", i%7), Value: value, CreateRevision: 2, ModRevision: int64(1000 + i), Version: int64(i)}
	return &kitvapb.Segment{Term: 1, Writer: writer, Records: []*kitvapb.Record{{Kind: &kitvapb.Record_Txn{Txn: &kitvapb.Txn{Revision: int64(1000 + i), Events: []*mvccpb.Event{{Kv: kv}}}}}}}
}

func heartbeat(i int) []*kitvapb.Record {
	at := fmt.Sprintf("2026-12-18T10:%02d:%02dZ", i/60%60, i%60)
	var conditions []string
	for _, c := range []string{"MemoryPressure", "DiskPressure", "PIDPressure", "Ready"} {
		conditions = append(conditions, fmt.Sprintf(`{"type":%q,"status":"False","lastHeartbeatTime":%q,"lastTransitionTime":"2026-12-18T09:00:00Z","reason":"Kubelet%s","message":"kubelet has no %s"}`, c, at, c, c))
	}
	value := fmt.Appendf(nil, `{"kind":"Node","apiVersion":"v1","metadata":{"name":"worker-%d","uid":"0b8e3c1d-5a7f-4f0e-8d2c-%012d","resourceVersion":"%d","labels":{"kubernetes.io/arch":"arm64","kubernetes.io/hostname":"worker-%d","kubernetes.io/os":"linux"}},"spec":{"podCIDR":"10.244.%d.0/24"},"status":{"capacity":{"cpu":"16","memory":"49152Mi","pods":"110"},"allocatable":{"cpu":"16","memory":"48000Mi","pods":"110"},"conditions":[%s],"addresses":[{"type":"InternalIP","address":"172.18.0.%d"},{"type":"Hostname","address":"worker-%d"}],"nodeInfo":{"kernelVersion":"6.12.0","osImage":"Debian GNU/Linux 13","containerRuntimeVersion":"containerd://2.2.0","kubeletVersion":"v1.38.0"}}}`, i%3, i%3, 5000+i, i%3, i%3, strings.Join(conditions, ","), 2+i%3, i%3)
	kv := &mvccpb.KeyValue{Key: fmt.Appendf(nil, "/registry/minions/worker-%d", i%3), Value: value, CreateRevision: 2, ModRevision: int64(5000 + i), Version: int64(1 + i/3)}
	return []*kitvapb.Record{{Kind: &kitvapb.Record_Txn{Txn: &kitvapb.Txn{Revision: int64(5000 + i), Events: []*mvccpb.Event{{Kv: kv}}}}}}
}

func pack(t *testing.T, segments ...*kitvapb.Segment) [][]byte {
	t.Helper()
	var p packer
	var out [][]byte
	for i, s := range segments {
		raw, err := proto.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		data, err := p.pack(raw, i == 0)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, data)
	}
	return out
}

func summed(entry []byte) []byte {
	return append(binary.BigEndian.AppendUint32(nil, crc32.Checksum(entry, castagnoli)), entry...)
}

type replaced struct {
	journal.Journal
	index uint64
	data  []byte
}

func (r replaced) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	data, err := r.Journal.Read(ctx, log, index)
	if err == nil && index == r.index {
		return r.data, nil
	}
	return data, err
}

func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestAnEntryChangedInAnyByteEmptyOutOfOrderOrOfAnotherStreamIsRefusedWithNoLargeAllocation(t *testing.T) {
	a := pack(t, renewal("a", 1), renewal("a", 2), renewal("a", 3))
	b := pack(t, renewal("b", 1), renewal("b", 2))
	const most = 1 << 20
	refused := func(what string, u *unpacker, data []byte) {
		t.Helper()
		var err error
		if n := allocated(func() { _, err = u.unpack(data) }); n > most {
			t.Errorf("%s allocated %d bytes", what, n)
		}
		if err == nil {
			t.Errorf("%s was not refused", what)
		}
	}
	read := func(what string, u *unpacker, data []byte) {
		t.Helper()
		if _, err := u.unpack(data); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}

	var u unpacker
	for i, e := range a[:2] {
		for at := range e {
			for _, x := range []byte{0x01, 0x80, 0xff} {
				changed := slices.Clone(e)
				changed[at] ^= x
				refused(fmt.Sprintf("entry %d with byte %d changed by %#x", i+1, at, x), &u, changed)
			}
		}
		read(fmt.Sprintf("entry %d after its changed copies", i+1), &u, e)
	}
	read("entry 3", &u, a[2])

	u = unpacker{}
	read("entry 1", &u, a[0])
	for _, empty := range [][]byte{nil, {}, {0, 0, 0, 0}} {
		refused(fmt.Sprintf("the entry %v read first", empty), &unpacker{}, empty)
		refused(fmt.Sprintf("the entry %v after entry 1", empty), &u, empty)
	}

	resum := func(data []byte, change func(*kitvapb.Entry)) []byte {
		e := &kitvapb.Entry{}
		if err := proto.Unmarshal(data[4:], e); err != nil {
			t.Fatal(err)
		}
		change(e)
		out, err := proto.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		return summed(out)
	}
	refused("an entry that begins a stream of the next format", &unpacker{}, resum(a[0], func(e *kitvapb.Entry) { e.Begins = streamFormat + 1 }))
	u = unpacker{}
	read("entry 1", &u, a[0])
	refused("entry 2 saying it holds a gibibyte", &u, resum(a[1], func(e *kitvapb.Entry) { e.Size = 1 << 30 }))

	u = unpacker{}
	refused("entry 2 read first", &u, a[1])
	u = unpacker{}
	read("entry 1", &u, a[0])
	refused("another stream's entry 2 after entry 1", &u, b[1])
	refused("entry 3 after a refused entry 2", &u, a[2])
}

func TestTheSimulationsPackerPacksAsTheLogs(t *testing.T) {
	segments := make([]*kitvapb.Segment, 10)
	for i := range segments {
		segments[i] = &kitvapb.Segment{Term: 1, Writer: "a", Records: heartbeat(i)}
	}
	var p sim.Packer
	for i, want := range pack(t, segments...) {
		if got := p.Pack(segments[i], i == 0); !slices.Equal(got, want) {
			t.Fatalf("entry %d has %d bytes as the simulation packs it and %d as the log does, or others", i+1, len(got), len(want))
		}
	}
}

func TestAnEntryThatHoldsNoBytesIsRefusedAndIsNotTheEndOfTheLog(t *testing.T) {
	for _, empty := range [][]byte{nil, {}} {
		for _, by := range []string{"Load", "Begin"} {
			t.Run(fmt.Sprintf("by %s of a journal that answers %#v", by, empty), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHarness(t)
					defer h.close()
					a, _ := writer(h)
					h.must(a.Append(h.ctx, txn(2)))
					h.must(a.Append(h.ctx, txn(3)))
					a.Release(h.ctx)
					b, bw := h.open()
					bw.Journal = replaced{h.mem, 3, empty}
					ctx, cancel := context.WithTimeout(h.ctx, 4*b.patience())
					defer cancel()
					state := &recorded{}
					pass := b.Load
					if by == "Begin" {
						h.must(b.Acquire(ctx, func() {}))
						pass = b.Begin
					}
					if err := pass(ctx, state); !errors.Is(err, errEntry) || !state.has(2) || b.Loaded() != 2 {
						t.Errorf("the node holds %s up to %d: %v", state, b.Loaded(), err)
					}
				})
			})
		}
	}
}

func TestAnEntryAnsweredWrongOnceIsReadAgain(t *testing.T) {
	t.Run("by a reader", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			defer h.close()
			a, _ := writer(h)
			for rev := int64(2); rev <= 5; rev++ {
				h.must(a.Append(h.ctx, txn(rev)))
			}
			b, bw := h.open()
			bw.on("read", key("t/", "log", 3), wrong)
			state := &recorded{}
			h.must(b.Load(h.ctx, state))
			if !state.has(5) || b.Loaded() != 5 {
				t.Errorf("the reader holds %s up to %d", state, b.Loaded())
			}
			if reads := len(bw.sent("read", key("t/", "log", 3))); reads != 2 {
				t.Errorf("entry 3 was read %d times", reads)
			}
		})
	})
	t.Run("by a writer that settles its append", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			defer h.close()
			a, aw := writer(h)
			k := key("t/", "log", 2)
			aw.on("append", k, lose)
			aw.on("read", k, wrong)
			h.must(a.Append(h.ctx, txn(2)))
			select {
			case <-a.Lost():
				t.Error("the writer took the answer with a byte changed for another writer's entry")
			default:
			}
			if reads := len(aw.sent("read", k)); reads != 2 {
				t.Errorf("the writer read its entry %d times", reads)
			}
		})
	})
}

func TestAnEntryRefusedAfterPatienceHasTheNextPassRestoreOnceAndIsThenRefusedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		h.must(a.Append(h.ctx, txn(2)))
		h.checkpoint(a, 2)
		for rev := int64(3); rev <= 5; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
		}
		b, bw := h.open()
		bw.on("read", key("t/", "log", 4), wrong, every)
		state := &recorded{}
		for pass, want := range []int{1, 3, 3, 3} {
			if pass == 1 {
				bw.on("read", key("t/", "log", 3), wrong)
			}
			began := time.Now()
			ctx, cancel := context.WithTimeout(h.ctx, 2*b.patience())
			err := b.Load(ctx, state)
			cancel()
			if !errors.Is(err, errEntry) {
				t.Fatalf("pass %d ended with %v", pass+1, err)
			}
			if took := time.Since(began); (took >= b.patience()) != (pass == 0) {
				t.Errorf("pass %d refused the entry after %v, with a patience of %v", pass+1, took, b.patience())
			}
			if state.restores != want || !state.has(3) || state.has(4) {
				t.Errorf("after pass %d the reader holds %s, want %d restores", pass+1, state, want)
			}
		}
		bw.heal()
		bw.on("read", key("t/", "log", 5), wrong)
		h.must(b.Load(h.ctx, state))
		if !state.has(5) || state.restores != 3 {
			t.Errorf("once the entry reads right the reader holds %s", state)
		}
	})
}

func TestABeginAfterARefusalWaitsForTheEntryToReadRight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		h.must(a.Append(h.ctx, txn(2)))
		h.must(a.Append(h.ctx, txn(3)))
		a.Release(h.ctx)
		b, bw := h.open()
		bw.on("read", key("t/", "log", 3), wrong, every)
		time.AfterFunc(b.patience()*3/2, bw.heal)
		state := &recorded{}
		if err := b.Load(h.ctx, state); !errors.Is(err, errEntry) {
			t.Fatalf("a pass over the entry ended with %v", err)
		}
		h.must(b.Acquire(h.ctx, func() {}))
		h.must(b.Begin(h.ctx, state))
		if !state.has(3) {
			t.Errorf("the writer begins with %s", state)
		}
	})
}

func TestABeginPastDamageThatANewerCheckpointCovers(t *testing.T) {
	var p packer
	noSegment, err := p.pack([]byte{0xff}, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		damage func([]byte) []byte
	}{
		{"a byte changed", flip(func(n int) int { return n / 2 })},
		{"an entry that does not parse", func([]byte) []byte { return summed([]byte{0xff}) }},
		{"a segment that does not parse", func([]byte) []byte { return noSegment }},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := writer(h)
				h.must(a.Append(h.ctx, txn(2)))
				h.checkpoint(a, 2)
				h.must(a.Append(h.ctx, txn(3)))
				h.must(a.Append(h.ctx, txn(4)))
				data, err := h.mem.Read(h.ctx, "t/", 4)
				h.must(err)
				b, bw := h.open()
				bw.Journal = replaced{h.mem, 4, c.damage(data)}
				state := &recorded{}
				ctx, cancel := context.WithTimeout(h.ctx, 4*b.patience())
				defer cancel()
				for range 2 {
					if err := b.Load(ctx, state); !errors.Is(err, errEntry) {
						t.Fatalf("a pass over the damage ended with %v", err)
					}
				}
				h.must(a.Append(h.ctx, txn(5)))
				h.must(a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 5}, nil, nil))
				h.must(a.Append(h.ctx, txn(6)))
				a.Release(h.ctx)
				h.must(b.Acquire(h.ctx, func() {}))
				began := time.Now()
				h.must(b.Begin(h.ctx, state))
				if took := time.Since(began); took >= b.patience() {
					t.Errorf("the term started after %v, with a patience of %v", took, b.patience())
				}
				if !state.has(6) || state.restored != 5 {
					t.Errorf("the writer begins with %s", state)
				}
			})
		})
	}
}

func TestAStreamAcrossACheckpointATakeoverAndAFailedCheckpointReadsBackAsWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, aw := writer(h)
		for rev := int64(2); rev <= 3; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
		}
		h.checkpoint(a, 3)
		for rev := int64(4); rev <= 5; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
		}
		aw.on("create", "t/checkpoint/*", fail, every)
		if err := a.Checkpoint(h.ctx, a.Cut(), &kitvapb.CheckpointHeader{Revision: 5}, nil, nil); err == nil {
			t.Fatal("the checkpoint that fails was written")
		}
		aw.heal()
		for rev := int64(6); rev <= 7; rev++ {
			h.must(a.Append(h.ctx, txn(rev)))
		}
		a.Release(h.ctx)
		b, _ := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		h.must(b.Begin(h.ctx, &recorded{}))
		for rev := int64(8); rev <= 9; rev++ {
			h.must(b.Append(h.ctx, txn(rev)))
		}

		var written []int64
		for _, from := range []uint64{0, 3} {
			var u unpacker
			var got []int64
			for n := from + 1; n <= b.Loaded(); n++ {
				data, err := h.mem.Read(h.ctx, "t/", n)
				h.must(err)
				raw, err := u.unpack(data)
				if err != nil {
					t.Fatalf("entry %d read from %d: %v", n, from, err)
				}
				segment := &kitvapb.Segment{}
				h.must(proto.Unmarshal(raw, segment))
				if records := segment.Records; records[0].GetTermStart() != nil {
					got = append(got, 0)
				} else {
					got = append(got, records[0].GetTxn().Revision)
				}
			}
			if from == 0 {
				written = got
			} else if !slices.Equal(got, written[from:]) {
				t.Errorf("read from the checkpoint at %d: %v, want %v", from, got, written[from:])
			}
		}
		if want := []int64{0, 2, 3, 4, 5, 6, 7, 0, 8, 9}; !slices.Equal(written, want) {
			t.Errorf("the log reads back as %v, want %v", written, want)
		}
		c, _ := h.open()
		state := &recorded{}
		h.must(c.Load(h.ctx, state))
		if state.restored != 3 || !slices.Equal(state.replayed, []int64{4, 5, 6, 7, 8, 9}) {
			t.Errorf("a start reads %s", state)
		}
	})
}

func TestSimilarSegmentsTakeNoMoreThanATenthOfTheirBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		for i := range 500 {
			h.must(a.Append(h.ctx, heartbeat(i)))
		}
		var u unpacker
		stored, raw := 0, 0
		for n := uint64(1); n <= a.Loaded(); n++ {
			data, err := h.mem.Read(h.ctx, "t/", n)
			h.must(err)
			segment, err := u.unpack(data)
			h.must(err)
			stored, raw = stored+len(data), raw+len(segment)
		}
		if stored*10 > raw {
			t.Errorf("%d bytes of segments are stored in %d", raw, stored)
		}
		b, _ := h.open()
		h.must(b.Load(h.ctx, &recorded{}))
		for _, l := range []*Ledger{a, b} {
			if _, size, _, _ := l.SinceCheckpoint(); size != raw {
				t.Errorf("the log took %d bytes since the last checkpoint by the count of a ledger, want %d, its segments' before compression", size, raw)
			}
		}
	})
}

func TestABeginWhoseTermStartFindsItsIndexTakenBeginsAStreamAtTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a := h.sourceUpToA()
		b, bw := h.open()
		h.must(b.Acquire(h.ctx, func() {}))
		h.beginBWithAHeldTermStart(a, b, bw)
		h.must(b.Append(h.ctx, txn(4)))
		c, _ := h.open()
		state := &recorded{}
		h.must(c.Load(h.ctx, state))
		if !state.has(3) || !state.has(4) || c.Loaded() != 5 {
			t.Errorf("a start after the term reads %s up to %d", state, c.Loaded())
		}
	})
}

func TestTwoLateAppendsPutBackInARowAreReadAndRestoredPast(t *testing.T) {
	for _, by := range []string{"Load", "Begin"} {
		t.Run(by, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.close()
				a, _ := writer(h)
				h.must(a.Append(h.ctx, txn(2)))
				s, _ := h.open()
				state := &recorded{}
				h.must(s.Load(h.ctx, state))
				a.Release(h.ctx)
				b, bw := h.open()
				h.must(b.Acquire(h.ctx, func() {}))
				first := bw.on("append", key("t/", "log", 3), strand, meanwhile(func() { h.must(a.Append(h.ctx, txn(3))) }))
				second := bw.on("append", key("t/", "log", 4), strand, meanwhile(func() { h.must(a.Append(h.ctx, txn(4))) }))
				h.must(b.Begin(h.ctx, &recorded{}))
				var taken chan error
				if by == "Begin" {
					taken = make(chan error, 1)
					go func() { taken <- s.Acquire(h.ctx, func() {}) }()
					time.Sleep(s.Renew)
				}
				h.must(b.Append(h.ctx, txn(5)))
				h.checkpoint(b, 5)
				h.must(b.Append(h.ctx, txn(6)))
				h.checkpoint(b, 6)
				h.must(first.land())
				h.must(second.land())
				if got := h.mem.Indexes("t/"); !slices.Equal(got, []uint64{1, 3, 4, 5, 7}) {
					t.Fatalf("the log holds %v", got)
				}
				b.Release(h.ctx)
				if by == "Load" {
					taken = h.acquire(s, state)
				}
				h.must(<-taken)
				h.must(s.Begin(h.ctx, state))
				if !state.has(3) || !state.has(4) || !state.has(6) {
					t.Errorf("S begins with %s", state)
				}
			})
		})
	}
}

func TestAWriterEndsWhenWhatItPackedDoesNotUnpackAsTheSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		h.must(a.Append(h.ctx, txn(2)))
		raw, err := proto.Marshal(&kitvapb.Segment{Term: a.Term(), Writer: a.id, Records: txn(3)})
		h.must(err)
		var other packer
		_, err = other.pack(raw, true)
		h.must(err)
		a.out = other
		if err := a.Append(h.ctx, txn(3)); err == nil || errors.Is(err, ErrFenced) {
			t.Errorf("the writer went on with %v", err)
		}
		if got := h.mem.Indexes("t/"); !slices.Equal(got, []uint64{1, 2}) {
			t.Errorf("the log holds %v", got)
		}
	})
}

func TestAWriterThatFollowedTheLogKeepsNoDecoderOfItsReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		h.must(a.Append(h.ctx, txn(2)))
		a.Release(h.ctx)
		b, _ := h.open()
		state := &recorded{}
		h.must(b.Load(h.ctx, state))
		if b.in.dec == nil || !state.has(2) {
			t.Fatalf("the standby follows with no decoder and holds %s", state)
		}
		h.must(b.Acquire(h.ctx, func() {}))
		h.must(b.Begin(h.ctx, state))
		if b.in.dec != nil {
			t.Error("the writer keeps the decoder it followed the log with")
		}
	})
}

func TestABufferOfTheStreamIsKeptWhileSegmentsNeedItAndALargeOneGoesWithTheNextSmallSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		defer h.close()
		a, _ := writer(h)
		b, _ := h.open()
		small, quarter, middle, large := &mvccpb.KeyValue{Key: []byte("k")}, randomKVs(1, 250<<10, 1)[0], randomKVs(1, 800<<10, 1)[0], randomKVs(1, 1<<20, 1)[0]
		at := map[string]*byte{}
		for rev, c := range []struct {
			name string
			kv   *mvccpb.KeyValue
			kept bool
		}{
			{"a segment of a little over 1 MiB", large, false},
			{"another", large, true},
			{"one of 250 KiB after it", quarter, false},
			{"a third of a little over 1 MiB", large, false},
			{"a small one after it", small, false},
			{"another small one", small, true},
			{"one of 800 KiB", middle, false},
			{"another of 800 KiB", middle, true},
		} {
			h.must(a.Append(h.ctx, []*kitvapb.Record{{Kind: &kitvapb.Record_Txn{Txn: &kitvapb.Txn{Revision: int64(rev + 2), Events: []*mvccpb.Event{{Kv: c.kv}}}}}}))
			h.must(b.Load(h.ctx, &recorded{}))
			for what, buf := range map[string]*bytes.Buffer{"what the writer's encoder gave": &a.out.out, "the segment the writer unpacked": &a.own.raw, "the segment the reader unpacked": &b.in.raw} {
				now := &buf.Bytes()[0]
				if at[what] != nil && (at[what] == now) != c.kept {
					t.Errorf("after %s the buffer of %s is the one before it: %v", c.name, what, !c.kept)
				}
				if at[what] = now; c.kv == small && buf.Cap() > 1<<20 {
					t.Errorf("after %s the buffer of %s holds %d bytes", c.name, what, buf.Cap())
				}
			}
			if held := a.own.in.Size() + b.in.in.Size(); held > 0 {
				t.Errorf("after %s the unpackers hold %d bytes of its entry", c.name, held)
			}
		}
	})
}
