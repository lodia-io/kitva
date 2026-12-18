package sim

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"strconv"
	"strings"

	"github.com/klauspost/compress/zstd"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/encoding/protodelim"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

// Checkpoint is a checkpoint as a test reads it, apart from the ledger's own reader.
type Checkpoint struct {
	Header *kitvapb.CheckpointHeader
	Leases []*kitvapb.LeaseGrant
	KVs    []*mvccpb.KeyValue
}

// CheckpointIndex returns the index of the checkpoint whose header object is at key, and false for any other key: a
// part's, whose last segment holds a dot.
func CheckpointIndex(key string) (uint64, bool) {
	_, name, ok := strings.CutLast(key, "checkpoint/")
	if !ok || strings.ContainsAny(name, "/.") {
		return 0, false
	}
	n, err := strconv.ParseUint(name, 10, 64)
	return n, err == nil
}

// ReadCheckpoint reads the checkpoint whose header object j holds at key, as j holds it now. The header object is the
// CRC-32C of what follows in four bytes, then zstd frames: the first holds the delimited header, the rest what follows
// the last part. A part is one zstd frame under the header's key, a dot and the hex of its SHA-256. The leases come
// first, delimited, then the keys.
func ReadCheckpoint(ctx context.Context, j journal.Journal, key string) (*Checkpoint, error) {
	data, _, err := j.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(data) < 4 || binary.BigEndian.Uint32(data) != crc32.Checksum(data[4:], crc32.MakeTable(crc32.Castagnoli)) {
		return nil, errors.New("its header object does not match its sum")
	}
	head, err := zstd.NewReader(bytes.NewReader(data[4:]), zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	defer head.Close()
	opts := protodelim.UnmarshalOptions{MaxSize: -1}
	tail := bufio.NewReader(head)
	c := &Checkpoint{Header: &kitvapb.CheckpointHeader{}}
	if err := opts.UnmarshalFrom(tail, c.Header); err != nil {
		return nil, fmt.Errorf("its header: %w", err)
	}
	var sequence []io.Reader
	var decoders []*zstd.Decoder
	defer func() {
		for _, d := range decoders {
			d.Close()
		}
	}()
	for _, p := range c.Header.Parts {
		name := fmt.Sprintf("%s.%x", key, p)
		part, _, err := j.Get(ctx, name)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if sum := sha256.Sum256(part); !bytes.Equal(sum[:], p) {
			return nil, fmt.Errorf("%s does not hold what its name says", name)
		}
		d, err := zstd.NewReader(bytes.NewReader(part), zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, err
		}
		decoders = append(decoders, d)
		sequence = append(sequence, d)
	}
	in := bufio.NewReader(io.MultiReader(append(sequence, tail)...))
	for range c.Header.LeaseCount {
		lease := &kitvapb.LeaseGrant{}
		if err := opts.UnmarshalFrom(in, lease); err != nil {
			return nil, fmt.Errorf("lease %d: %w", len(c.Leases), err)
		}
		c.Leases = append(c.Leases, lease)
	}
	for range c.Header.Keys {
		kv := &mvccpb.KeyValue{}
		if err := opts.UnmarshalFrom(in, kv); err != nil {
			return nil, fmt.Errorf("key %d: %w", len(c.KVs), err)
		}
		c.KVs = append(c.KVs, kv)
	}
	if _, err := in.ReadByte(); !errors.Is(err, io.EOF) {
		return nil, errors.New("it holds more than its header counts")
	}
	return c, nil
}

// checkCheckpoint finds a checkpoint's header object created at or above the floor of its lock that does not read
// whole: below the floor a header whose create was cut may land after its parts were collected.
func (s *Shared) checkCheckpoint(key string) {
	n, ok := CheckpointIndex(key)
	if !ok {
		return
	}
	prefix, _, _ := strings.CutLast(key, "checkpoint/")
	if floor := s.LockOf(prefix).Floor; n >= floor {
		if _, err := ReadCheckpoint(context.Background(), s, key); err != nil {
			s.breaks("%s created at or above %slock's floor %d does not read whole: %v", key, prefix, floor, err)
		}
	}
}
