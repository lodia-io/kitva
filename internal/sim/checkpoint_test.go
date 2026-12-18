package sim

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"slices"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
)

func frame(t *testing.T, ms ...proto.Message) []byte {
	t.Helper()
	var plain bytes.Buffer
	for _, m := range ms {
		if _, err := protodelim.MarshalTo(&plain, m); err != nil {
			t.Fatal(err)
		}
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	return enc.EncodeAll(plain.Bytes(), nil)
}

func TestTheSharedJournalFindsAHeaderCreatedAtOrAboveItsFloorThatDoesNotReadWhole(t *testing.T) {
	ctx := context.Background()
	s := NewShared(nil)
	if _, err := s.Create(ctx, "t/lock", []byte(`{"floor":"3"}`)); err != nil {
		t.Fatal(err)
	}
	part := frame(t, &mvccpb.KeyValue{Key: []byte("/a"), Value: []byte("1")})
	sum := sha256.Sum256(part)
	object := func(at uint64) []byte {
		header := &kitvapb.CheckpointHeader{Format: 1, Revision: int64(at), Keys: 2, Parts: [][]byte{sum[:]}}
		data := append(make([]byte, 4), frame(t, header)...)
		data = append(data, frame(t, &mvccpb.KeyValue{Key: []byte("/b"), Value: []byte("2")})...)
		binary.BigEndian.PutUint32(data, crc32.Checksum(data[4:], crc32.MakeTable(crc32.Castagnoli)))
		return data
	}
	name := func(at uint64) string { return fmt.Sprintf("t/checkpoint/%020d", at) }
	for _, at := range []uint64{2, 3} {
		if _, err := s.Create(ctx, name(at), object(at)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Create(ctx, fmt.Sprintf("%s.%x", name(4), sum), part); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, name(4), object(4)); err != nil {
		t.Fatal(err)
	}
	damaged := object(5)
	damaged[len(damaged)-1] ^= 0x10
	if _, err := s.Create(ctx, name(5), damaged); err != nil {
		t.Fatal(err)
	}
	got := s.Broken()
	want := []string{
		name(3) + " created at or above t/lock's floor 3 does not read whole: " + name(3) + ".",
		name(5) + " created at or above t/lock's floor 3 does not read whole: its header object does not match its sum",
	}
	if len(got) != len(want) || !strings.HasPrefix(got[0], want[0]) || got[1] != want[1] {
		t.Errorf("found\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if _, err := s.Create(ctx, fmt.Sprintf("%s.%x", name(3), sum), part); err != nil {
		t.Fatal(err)
	}
	c, err := ReadCheckpoint(ctx, s, name(4))
	if err != nil || c.Header.Revision != 4 || !slices.EqualFunc(c.KVs, []string{"/a", "/b"}, func(kv *mvccpb.KeyValue, k string) bool { return string(kv.Key) == k }) {
		t.Errorf("checkpoint 4 reads as %v, %v", c, err)
	}
}
