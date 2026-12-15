package file

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"slices"
)

const (
	sectorSize = 512
	headerSize = 32
)

const (
	// kindFile is the first record of a file, whose index is the byte where the file before it ends.
	kindFile uint32 = iota + 0x4b4c_0001
	kindEntry
	kindTrim
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// A record is its header, its body and at least one byte more, up to a multiple of the header's size, so that a header
// never crosses a sector. Both the header, which ends in the kind, and the record, which ends in a 1, end in a byte
// that is never zero, so that the rest of one cut short is told from a whole one.
type header struct {
	size  uint32
	index uint64
	// sum is of the body, and zeros how many of the record's own sectors hold nothing but zeros: a loss of power leaves
	// more of them.
	sum, zeros uint32
	kind       uint32
}

func (h header) whole() int64 { return headerSize + (int64(h.size)/headerSize+1)*headerSize }

func (h header) isEntryOrTrim() bool { return h.kind == kindEntry || h.kind == kindTrim }

// complete reports whether b, read from at on, holds the record of h to its end and without the loss of a sector. A
// write cut short keeps its first bytes, so the end is there where the record's last byte or its body's last byte is
// set, and a record whose last byte alone the disk lost is not taken for one cut short unless its body is empty or ends
// in a zero byte, as every trim's does, or that byte is the only one set in its sector: such a last record then reads as
// never written.
func (h header) complete(b []byte, at int64) bool {
	whole := h.whole()
	return int64(len(b)) >= whole && (b[whole-1] != 0 || b[headerSize-1+int64(h.size)] != 0) && zeroSectors(b[:whole], at) <= h.zeros
}

func (h header) holds(body []byte) bool {
	return len(body) == int(h.size) && crc32.Checksum(body, castagnoli) == h.sum
}

type record struct {
	header
	body []byte
}

func newRecord(kind uint32, index uint64, body []byte) record {
	return record{header{kind: kind, index: index, size: uint32(len(body)), sum: crc32.Checksum(body, castagnoli)}, body}
}

func newTrim(indexes []uint64) record {
	var body []byte
	for _, index := range indexes {
		body = binary.LittleEndian.AppendUint64(body, index)
	}
	return newRecord(kindTrim, 0, body)
}

func (r record) trimmed() []uint64 {
	var indexes []uint64
	for b := r.body; len(b) >= 8; b = b[8:] {
		indexes = append(indexes, binary.LittleEndian.Uint64(b))
	}
	return indexes
}

// about reports whether what the log holds at index rests on r, which may be nil.
func (r *record) about(index uint64) bool {
	switch {
	case r == nil:
		return false
	case r.kind == kindTrim:
		return slices.Contains(r.trimmed(), index)
	}
	return r.index == index
}

// appendTo appends r to b as it stands at the byte at of the file seq.
func (r record) appendTo(b []byte, seq uint64, at int64) []byte {
	from := len(b)
	b = slices.Grow(b, int(r.whole()))[:from+int(r.whole())]
	own := b[from:]
	clear(own)
	copy(own[headerSize:], r.body)
	own[len(own)-1] = 1
	binary.LittleEndian.PutUint32(own[4:], r.size)
	binary.LittleEndian.PutUint64(own[8:], r.index)
	binary.LittleEndian.PutUint32(own[16:], r.sum)
	binary.LittleEndian.PutUint32(own[20:], zeroSectors(own, at))
	binary.LittleEndian.PutUint32(own[28:], r.kind)
	binary.LittleEndian.PutUint32(own, headerSum(own, seq, at))
	return b
}

// headerSum is the sum of a header where it stands, so that it is right nowhere else.
func headerSum(b []byte, seq uint64, at int64) uint32 {
	var place [16]byte
	binary.LittleEndian.PutUint64(place[:], seq)
	binary.LittleEndian.PutUint64(place[8:], uint64(at))
	return crc32.Update(crc32.Checksum(place[:], castagnoli), castagnoli, b[4:headerSize])
}

// parse reads the header that stands at the byte at of the file seq. Zeros are none, though there are places where their
// sum is right.
func parse(b []byte, seq uint64, at int64) (header, bool) {
	if len(b) < headerSize || b[headerSize-1] == 0 || binary.LittleEndian.Uint32(b) != headerSum(b, seq, at) {
		return header{}, false
	}
	return header{
		size:  binary.LittleEndian.Uint32(b[4:]),
		index: binary.LittleEndian.Uint64(b[8:]),
		sum:   binary.LittleEndian.Uint32(b[16:]),
		zeros: binary.LittleEndian.Uint32(b[20:]),
		kind:  binary.LittleEndian.Uint32(b[28:]),
	}, true
}

// cutShort reports whether b, all that the file seq holds from at on, is what is left of one write that died: up to
// some byte, as by the end of its process, or without some of its sectors, as by a loss of power. A whole record behind
// it says that it was on the disk once, for a writer writes one only then; its kind is asked too, since a large body may
// hold bytes whose sum is right by chance.
func cutShort(b []byte, seq uint64, at int64) bool {
	for i := int64(headerSize); i+headerSize <= int64(len(b)); i += headerSize {
		if h, ok := parse(b[i:], seq, at+i); ok && h.isEntryOrTrim() {
			return false
		}
	}
	h, ok := parse(b, seq, at)
	if !ok {
		return len(b) < headerSize || zero(b[headerSize-1:]) || zero(b[:headerSize])
	}
	return !h.complete(b, at)
}

// zeroSectors counts the sectors, or the parts of one, that hold nothing but zeros in the record b at at, its header
// left out.
func zeroSectors(b []byte, at int64) uint32 {
	count := uint32(0)
	for i := int64(headerSize); i < int64(len(b)); {
		next := min(i+sectorSize-(at+i)%sectorSize, int64(len(b)))
		if zero(b[i:next]) {
			count++
		}
		i = next
	}
	return count
}

func zero(b []byte) bool { return len(bytes.TrimLeft(b, "\x00")) == 0 }
