package sim

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
)

// Stream reads the entries of a log in their order as a test reads them, apart from the ledger's own reader. An entry
// is the CRC-32C of what follows in four bytes, then a kitvapb.Entry: the sum and the size of its segment, and what the
// log's zstd stream gave for the segment, flushed. The entry that begins a stream says so with the stream's format, 1;
// one that goes on with the stream reads only after the entry before it.
type Stream struct {
	dec   *zstd.Decoder
	in    bytes.Reader
	going bool
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Read returns the segment that the entry data holds, or why it does not read on from the entry read before it.
func (s *Stream) Read(data []byte) (*kitvapb.Segment, error) {
	if len(data) <= 4 || binary.BigEndian.Uint32(data) != crc32.Checksum(data[4:], castagnoli) {
		return nil, errors.New("the entry does not match its sum")
	}
	e := &kitvapb.Entry{}
	if err := proto.Unmarshal(data[4:], e); err != nil {
		return nil, err
	}
	going := s.going
	s.going = false
	switch {
	case e.Begins == 1:
		if s.dec == nil {
			dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
			if err != nil {
				return nil, err
			}
			s.dec = dec
		}
		if err := s.dec.Reset(&s.in); err != nil {
			return nil, err
		}
	case e.Begins != 0:
		return nil, fmt.Errorf("the entry begins a stream of format %d", e.Begins)
	case !going:
		return nil, errors.New("the entry goes on with a stream that was not read up to it")
	}
	s.in.Reset(e.Data)
	raw := make([]byte, e.Size)
	if _, err := io.ReadFull(s.dec, raw); err != nil {
		return nil, fmt.Errorf("the entry's segment does not come out: %w", err)
	}
	if s.in.Len() > 0 || crc32.Checksum(raw, castagnoli) != e.Sum {
		return nil, errors.New("the entry's segment is not what its size and sum say")
	}
	segment := &kitvapb.Segment{}
	if err := proto.Unmarshal(raw, segment); err != nil {
		return nil, err
	}
	s.going = true
	return segment, nil
}

// Packer packs segments into entries as a writer of the log does, at its encoder's level and window, for a test that writes
// entries of its own.
type Packer struct {
	enc *zstd.Encoder
	out bytes.Buffer
}

// Pack returns the entry of segment, which begins a stream if begins says so and goes on with the stream of the entry
// packed before it if not.
func (p *Packer) Pack(segment *kitvapb.Segment, begins bool) []byte {
	raw, err := proto.Marshal(segment)
	if err != nil {
		panic(err)
	}
	e := &kitvapb.Entry{Sum: crc32.Checksum(raw, castagnoli), Size: uint32(len(raw))}
	p.out.Reset()
	if begins {
		if p.enc == nil {
			if p.enc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithWindowSize(1<<20), zstd.WithEncoderConcurrency(1)); err != nil {
				panic(err)
			}
		}
		p.enc.Reset(&p.out)
		e.Begins = 1
	}
	if _, err := p.enc.Write(raw); err != nil {
		panic(err)
	}
	if err := p.enc.Flush(); err != nil {
		panic(err)
	}
	e.Data = p.out.Bytes()
	data, err := proto.MarshalOptions{}.MarshalAppend(make([]byte, 4), e)
	if err != nil {
		panic(err)
	}
	binary.BigEndian.PutUint32(data, crc32.Checksum(data[4:], castagnoli))
	return data
}
