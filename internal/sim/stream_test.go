package sim

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"slices"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
)

func logOf(writers ...string) ([]*kitvapb.Segment, [][]byte) {
	var p Packer
	var segments []*kitvapb.Segment
	var entries [][]byte
	for i, w := range writers {
		s := &kitvapb.Segment{Term: uint64(i + 1), Writer: fmt.Sprintf("%x", sha256.Sum256([]byte(w)))}
		segments, entries = append(segments, s), append(entries, p.Pack(s, i == 0))
	}
	return segments, entries
}

func summed(entry []byte) []byte {
	return append(binary.BigEndian.AppendUint32(nil, crc32.Checksum(entry, castagnoli)), entry...)
}

func changed(t *testing.T, data []byte, change func(*kitvapb.Entry)) []byte {
	t.Helper()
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

func TestAStreamReadsItsEntriesAndRefusesEachThatDoesNotReadOn(t *testing.T) {
	segments, a := logOf("a", "b", "b")
	_, b := logOf("c", "c")
	var s Stream
	for i, data := range append(slices.Clone(a), a[0]) {
		if got, err := s.Read(data); err != nil || !proto.Equal(got, segments[i%3]) {
			t.Fatalf("entry %d reads as %v: %v", i%3+1, got, err)
		}
	}

	var third kitvapb.Entry
	if err := proto.Unmarshal(a[2][4:], &third); err != nil {
		t.Fatal(err)
	}
	noSegment := []byte{0xff}
	var packed bytes.Buffer
	enc, err := zstd.NewWriter(&packed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Write(noSegment); err != nil {
		t.Fatal(err)
	}
	if err := enc.Flush(); err != nil {
		t.Fatal(err)
	}
	unparsed, err := proto.Marshal(&kitvapb.Entry{Begins: 1, Sum: crc32.Checksum(noSegment, castagnoli), Size: 1, Data: packed.Bytes()})
	if err != nil {
		t.Fatal(err)
	}
	const (
		outer  = "does not match its sum"
		goesOn = "goes on with a stream that was not read up to it"
		inner  = "is not what its size and sum say"
	)
	for _, c := range []struct {
		name   string
		before [][]byte
		data   []byte
		why    string
	}{
		{"no bytes", a[:1], nil, outer},
		{"a part of a sum", a[:1], a[1][:3], outer},
		{"the sum of nothing", a[:1], summed(nil), outer},
		{"a byte changed", a[:1], damaged(a[1]), outer},
		{"no Entry", a[:1], summed([]byte{0xff}), "cannot parse"},
		{"a stream of another format", nil, changed(t, a[0], func(e *kitvapb.Entry) { e.Begins = 2 }), "begins a stream of format 2"},
		{"an entry that goes on, first", nil, a[1], goesOn},
		{"an entry that goes on after one refused", [][]byte{a[0], changed(t, a[1], func(e *kitvapb.Entry) { e.Sum++ })}, a[2], goesOn},
		{"an entry that goes on after one missing", a[:1], a[2], inner},
		{"an entry of another stream", a[:1], b[1], inner},
		{"a sum of another segment", a[:1], changed(t, a[1], func(e *kitvapb.Entry) { e.Sum++ }), inner},
		{"a size below its segment's", a[:1], changed(t, a[1], func(e *kitvapb.Entry) { e.Size-- }), inner},
		{"a size above its segment's", a[:1], changed(t, a[1], func(e *kitvapb.Entry) { e.Size++ }), "does not come out"},
		{"what another segment gave after its own", a[:1], changed(t, a[1], func(e *kitvapb.Entry) { e.Data = append(e.Data, third.Data...) }), inner},
		{"no Segment", nil, summed(unparsed), "cannot parse"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var s Stream
			for _, data := range c.before {
				_, _ = s.Read(data)
			}
			if got, err := s.Read(c.data); err == nil || !strings.Contains(err.Error(), c.why) {
				t.Errorf("it reads as %v: %v, want an error with %q", got, err, c.why)
			}
		})
	}
}
