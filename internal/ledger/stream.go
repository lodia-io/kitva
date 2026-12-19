package ledger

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

const (
	// streamFormat numbers how the log's stream is written, which the entry that begins one carries.
	streamFormat = 1
	// zstdWindow is how far back the encoders of the log and of a checkpoint look, and what a buffer of the log's stream may
	// hold whatever the segments need.
	zstdWindow = 1 << 20
)

var (
	// errEntry is an entry of the log that a reader refuses: one that does not match its sum or does not parse, one of a
	// stream it cannot go on with, and one whose segment does not come out as its size and sum say or does not parse.
	errEntry = errors.New("ledger: the log's entry is refused")
	// errSum is an answer of the log that does not match its sum, which is not known, like a call that failed.
	errSum = errors.New("ledger: the answer does not match its sum")
)

// whole says whether an entry matches the CRC-32C it begins with.
func whole(data []byte) bool {
	return len(data) > 4 && binary.BigEndian.Uint32(data) == crc32.Checksum(data[4:], castagnoli)
}

// fit empties b for a segment of size bytes, and lets go of more than zstdWindow that a larger one grew it to, once a
// segment needs no more than a quarter of it: large ones in a row would otherwise leave a buffer each for Go to collect.
func fit(b *bytes.Buffer, size int) {
	if b.Cap() > zstdWindow && size <= b.Cap()/4 {
		*b = bytes.Buffer{}
	}
	b.Reset()
}

// packer packs segments into the log's stream, flushed after each.
type packer struct {
	enc *zstd.Encoder
	out bytes.Buffer
}

// pack returns the entry of raw, a segment's bytes, which begins a stream if begins says so and goes on with the stream
// of the entry packed before it if not.
func (p *packer) pack(raw []byte, begins bool) ([]byte, error) {
	e := &kitvapb.Entry{Sum: crc32.Checksum(raw, castagnoli), Size: uint32(len(raw))}
	fit(&p.out, len(raw))
	if begins {
		if p.enc == nil {
			enc, err := newEncoder()
			if err != nil {
				return nil, err
			}
			p.enc = enc
		}
		p.enc.Reset(&p.out)
		e.Begins = streamFormat
	}
	if _, err := p.enc.Write(raw); err != nil {
		return nil, err
	}
	if err := p.enc.Flush(); err != nil {
		return nil, err
	}
	e.Data = p.out.Bytes()
	data, err := proto.MarshalOptions{}.MarshalAppend(make([]byte, 4, 4+proto.Size(e)), e)
	if err != nil {
		return nil, err
	}
	binary.BigEndian.PutUint32(data, crc32.Checksum(data[4:], castagnoli))
	return data, nil
}

// unpacker reads entries of the log in their order, with a decoder that keeps its place in the stream from one to the
// next.
type unpacker struct {
	dec *zstd.Decoder
	in  bytes.Reader
	raw bytes.Buffer
	// going says that the last entry given came out whole, so the next may go on with its stream.
	going bool
}

// unpack returns the segment's bytes that an entry holds, which are the unpacker's until its next call, or why the entry
// is refused. Nothing of an entry that does not match its sum is decoded, so the decoder keeps its place.
func (u *unpacker) unpack(data []byte) ([]byte, error) {
	if !whole(data) {
		return nil, errors.New("it does not match its sum")
	}
	e := &kitvapb.Entry{}
	if err := proto.Unmarshal(data[4:], e); err != nil {
		return nil, err
	}
	going := u.going
	u.going = false
	switch {
	case e.Begins == streamFormat:
		if u.dec == nil {
			dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
			if err != nil {
				return nil, err
			}
			u.dec = dec
		}
		if err := u.dec.Reset(&u.in); err != nil {
			return nil, err
		}
	case e.Begins != 0:
		return nil, fmt.Errorf("it begins a stream of format %d, which this node does not know", e.Begins)
	case !going:
		return nil, errors.New("it goes on from an entry this node did not read")
	}
	u.in.Reset(e.Data)
	fit(&u.raw, int(e.Size))
	_, err := io.CopyN(&u.raw, u.dec, int64(e.Size))
	u.in.Reset(nil)
	if err != nil || crc32.Checksum(u.raw.Bytes(), castagnoli) != e.Sum {
		return nil, errors.New("its segment does not come out as its size and sum say")
	}
	u.going = true
	return u.raw.Bytes(), nil
}
