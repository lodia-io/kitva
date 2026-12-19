package ledger

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

// SinceCheckpoint returns how many entries the log took since the last Cut and how many bytes their segments held
// before compression, and how many bytes the last checkpoint this node wrote or read holds in the journal and held before
// compression.
func (l *Ledger) SinceCheckpoint() (segments, size, stored, raw int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sinceCkptN, l.sinceCkptB, l.lastStored, l.lastRaw
}

// Cut returns the index of the last segment, where a checkpoint taken now stands, has the next append begin a stream,
// where a start from that checkpoint reads on, and starts the count of what the log takes anew, so that a checkpoint
// that fails is tried again after as many segments as one waits for. The committer calls it between two appends.
func (l *Ledger) Cut() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.goes, l.sinceCkptN, l.sinceCkptB = false, 0, 0
	return l.loaded.Load()
}

const (
	// format numbers how a checkpoint is written.
	format = 1
	// partBytes is where a part is cut: with one request more it stays under the 8 MiB that the journals' kit proves.
	partBytes = 6 << 20
	// encoderBlock is the most the encoder holds before it encodes a block.
	encoderBlock = 128 << 10
	// sends is how many times a create of a checkpoint's object is sent at most.
	sends = 4
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func partKey(header string, sum []byte) string { return header + "." + hex.EncodeToString(sum) }

func newEncoder() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithWindowSize(zstdWindow), zstd.WithEncoderConcurrency(1), zstd.WithLowerEncoderMem(true))
}

// Checkpoint writes the state as of at, an index Cut returned: the leases in the order of their ids and then the keys,
// as one sequence that is cut into parts of partBytes, two of them on their way while a third is filled, and last the
// header object, which names the parts and holds what follows the last of them. A key is let go once it is encoded, so
// a version replaced since the cut does not stay for the whole checkpoint. A checkpoint that fails before its header
// object was first sent deletes the parts it sent, since no header can name them. No index is tried twice, or a late
// delete could take a part of the second try: at the index of the last checkpoint this node wrote Checkpoint answers at
// once that it is there, and at that of one that failed with its failure.
func (l *Ledger) Checkpoint(ctx context.Context, at uint64, header *kitvapb.CheckpointHeader, leases []*kitvapb.LeaseGrant, kvs []*mvccpb.KeyValue) (err error) {
	l.mu.Lock()
	tried, failed := l.tried, l.failed
	for n := range l.starts {
		if n <= at {
			header.TermStarts = append(header.TermStarts, n)
		}
	}
	l.mu.Unlock()
	if at == tried {
		return failed
	}
	defer func() {
		l.mu.Lock()
		l.tried, l.failed = at, err
		l.mu.Unlock()
	}()
	slices.Sort(header.TermStarts)
	slices.SortFunc(leases, func(a, b *kitvapb.LeaseGrant) int { return cmp.Compare(a.Id, b.Id) })
	header.Term, header.Format = l.term.Load(), format
	header.LeaseCount, header.Keys = int64(len(leases)), int64(len(kvs))
	enc, err := newEncoder()
	if err != nil {
		return err
	}
	k := key(l.Prefix, "checkpoint", at)
	w := l.parts(ctx, k, enc)
	named := false
	defer func() {
		if err != nil && !named {
			w.abandon(ctx)
		}
	}()
	for _, lease := range leases {
		if err := w.add(lease); err != nil {
			return err
		}
	}
	for i, kv := range kvs {
		kvs[i] = nil
		if err := w.add(kv); err != nil {
			return err
		}
	}
	tail, err := w.finish()
	if err != nil {
		return err
	}
	header.Parts = w.written
	object := bytes.NewBuffer(make([]byte, 4, 4+tail.Len()+proto.Size(header)+binary.MaxVarintLen64))
	enc.Reset(object)
	if _, err := protodelim.MarshalTo(enc, header); err != nil {
		return err
	}
	if err := enc.Close(); err != nil {
		return err
	}
	object.Write(tail.Bytes())
	binary.BigEndian.PutUint32(object.Bytes(), crc32.Checksum(object.Bytes()[4:], castagnoli))
	named = true
	if _, err := l.create(ctx, k, object.Bytes()); err != nil {
		return err
	}
	l.knowWhole(at)
	l.mu.Lock()
	l.lastStored, l.lastRaw = w.stored+object.Len(), w.raw
	l.mu.Unlock()
	l.Log.InfoContext(ctx, "checkpoint written", "index", at, "revision", header.Revision, "leases", len(leases), "keys", len(kvs), "parts", len(header.Parts), "bytes", w.stored+object.Len())
	return nil
}

// knowWhole notes a checkpoint of this prefix that this node read whole or wrote.
func (l *Ledger) knowWhole(at uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.whole = append(l.whole, at)
	slices.Sort(l.whole)
	l.whole = slices.Compact(l.whole)
	l.whole = l.whole[max(0, len(l.whole)-2):]
}

// parts writes a checkpoint's sequence as parts, each one zstd frame. A part's buffer is filled again only once the first
// send of the part was answered with success: a call that was cut may still be reading it, and a part must hold what
// its name says.
type parts struct {
	l       *Ledger
	header  string
	ctx     context.Context
	g       *errgroup.Group
	enc     *zstd.Encoder
	buf     *bytes.Buffer
	free    chan *bytes.Buffer
	filled  int
	stored  int
	raw     int
	sent    []string
	written [][]byte
}

func (l *Ledger) parts(ctx context.Context, header string, enc *zstd.Encoder) *parts {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(2)
	w := &parts{l: l, header: header, ctx: gctx, g: g, enc: enc, free: make(chan *bytes.Buffer, 3)}
	w.next()
	return w
}

func (w *parts) next() {
	select {
	case w.buf = <-w.free:
		w.buf.Reset()
	default:
		w.buf = &bytes.Buffer{}
	}
	w.enc.Reset(w.buf)
	w.filled = 0
}

// add encodes m, after it cuts a part once the part's bytes and those the encoder still holds reach partBytes.
func (w *parts) add(m proto.Message) error {
	if w.buf.Len()+w.filled%encoderBlock >= w.l.PartBytes {
		if err := w.cut(); err != nil {
			return err
		}
	}
	n, err := protodelim.MarshalTo(w.enc, m)
	w.filled += n
	w.raw += n
	return err
}

func (w *parts) cut() error {
	if err := w.enc.Close(); err != nil {
		return err
	}
	part := w.buf
	sum := sha256.Sum256(part.Bytes())
	k := partKey(w.header, sum[:])
	w.written = append(w.written, sum[:])
	w.sent = append(w.sent, k)
	w.stored += part.Len()
	w.g.Go(func() error {
		first, err := w.l.create(w.ctx, k, part.Bytes())
		if first {
			w.free <- part
		}
		return err
	})
	if w.ctx.Err() != nil {
		return cmp.Or(w.g.Wait(), w.ctx.Err())
	}
	w.next()
	return nil
}

// finish ends the last frame, which the header object holds, and returns it once every part was answered.
func (w *parts) finish() (*bytes.Buffer, error) {
	if err := w.enc.Close(); err != nil {
		return nil, err
	}
	return w.buf, w.g.Wait()
}

// abandon deletes the parts sent once no create of one is on its way from here, with one call of half a minute, unless
// ctx ended: the parts of a node that stops go with the collections of the next two checkpoints.
func (w *parts) abandon(ctx context.Context) {
	_ = w.g.Wait()
	if len(w.sent) == 0 || ctx.Err() != nil {
		return
	}
	if _, err := within(ctx, halfMinute*w.l.Deadline, func(ctx context.Context) error {
		return w.l.Journal.Delete(ctx, w.sent...)
	}); err != nil && !Canceled(ctx, err) {
		w.l.Log.WarnContext(ctx, "the parts of a checkpoint that failed cannot be deleted", "checkpoint", w.header, "parts", len(w.sent), "err", err)
	}
}

// create writes an object of a checkpoint, whose key it holds alone, so a refusal is a send of its own that landed: it is
// sent four times at most, with half a minute and a second for each MiB, twice as long after a cut, and a warning for
// each failure. It says whether the first send was answered with success, after which nothing reads data any more.
func (l *Ledger) create(ctx context.Context, k string, data []byte) (first bool, err error) {
	limit, wait := halfMinute*l.Deadline+sending(len(data)), 20*time.Millisecond
	for send := 1; ; send, wait = send+1, 2*wait {
		cut, err := within(ctx, limit, func(ctx context.Context) error {
			_, err := l.Journal.Create(ctx, k, data)
			return err
		})
		switch {
		case err == nil || errors.Is(err, journal.ErrRefused):
			return send == 1 && err == nil, nil
		case Canceled(ctx, err):
			return false, err
		}
		l.Log.WarnContext(ctx, "an object of a checkpoint cannot be written", "key", k, "send", send, "err", err)
		if send == sends {
			return false, fmt.Errorf("ledger: %s: %w", k, err)
		}
		if cut {
			limit *= 2
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(wait):
		}
	}
}

var (
	// errDamaged is a checkpoint whose bytes do not match their sum or whose keys do not come to their number.
	errDamaged = errors.New("ledger: the checkpoint is damaged")
	// errFormat is a checkpoint of a format this node does not know, which a newer Kitva wrote.
	errFormat = errors.New("ledger: the checkpoint's format is not known")
	// errUnread is an object of a checkpoint that the journal answered with other errors than a cut for as long as a
	// start waits.
	errUnread = errors.New("ledger: the journal answers the object with errors")
)

// patience is how long a start waits for an object of a checkpoint that the journal answers with errors before it
// passes the checkpoint over, and a reader for an entry of the log answered wrong before it refuses it, ten seconds at the
// default Deadline.
func (l *Ledger) patience() time.Duration { return 5 * l.Deadline }

// object reads an object of a checkpoint. A read that is cut is sent again with twice as long and without end, since a
// slow link is no damage; one that the journal answers with other errors for patience gives up with errUnread.
func (l *Ledger) object(ctx context.Context, k string, patience time.Duration) ([]byte, error) {
	var failing time.Time
	return retry(ctx, l, k, halfMinute*l.Deadline, endless, nil, func(call context.Context) ([]byte, error) {
		data, _, err := l.Journal.Get(call, k)
		switch {
		case err == nil, errors.Is(err, journal.ErrNotFound), call.Err() != nil:
			failing = time.Time{}
		case failing.IsZero():
			failing = time.Now()
		case time.Since(failing) >= patience:
			return nil, fmt.Errorf("%w: %w", errUnread, err)
		}
		return data, err
	})
}

// checkpoint is what a start read of a checkpoint.
type checkpoint struct {
	header *kitvapb.CheckpointHeader
	leases []*kitvapb.LeaseGrant
	kvs    []*mvccpb.KeyValue
	// stored is the bytes of its objects, and raw those of its leases and keys before compression.
	stored, raw int
}

func newDecoder(data []byte) (*zstd.Decoder, error) {
	return zstd.NewReader(bytes.NewReader(data), zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
}

// readCheckpoint reads the checkpoint whose header object is at k: the header object and then its parts, four at a
// time, each checked whole before a byte of it is decoded and decoded in order as it arrives.
func (l *Ledger) readCheckpoint(ctx context.Context, k string, patience time.Duration) (*checkpoint, error) {
	data, err := l.object(ctx, k, patience)
	if err != nil {
		return nil, err
	}
	header, dec, in, err := openHeader(data)
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	c := &checkpoint{header: header, stored: len(data)}
	c.leases = make([]*kitvapb.LeaseGrant, 0, c.header.LeaseCount)
	c.kvs = make([]*mvccpb.KeyValue, 0, c.header.Keys)
	if err := l.readParts(ctx, k, c, patience); err != nil {
		return nil, err
	}
	if err := c.decode(in); err != nil {
		return nil, fmt.Errorf("%w: its header object: %w", errDamaged, err)
	}
	if int64(len(c.leases)) != c.header.LeaseCount || int64(len(c.kvs)) != c.header.Keys {
		return nil, fmt.Errorf("%w: %d leases and %d keys, where its header says %d and %d", errDamaged, len(c.leases), len(c.kvs), c.header.LeaseCount, c.header.Keys)
	}
	return c, nil
}

// openHeader checks a header object whole against its sum and decodes the header at its start, of a format this node
// knows, and returns the decoder of the object, which the caller closes, and in, which reads on after the header.
func openHeader(data []byte) (header *kitvapb.CheckpointHeader, dec *zstd.Decoder, in *bufio.Reader, err error) {
	if len(data) < 4 || binary.BigEndian.Uint32(data) != crc32.Checksum(data[4:], castagnoli) {
		return nil, nil, nil, fmt.Errorf("%w: its header object does not match its sum", errDamaged)
	}
	if dec, err = newDecoder(data[4:]); err != nil {
		return nil, nil, nil, err
	}
	header, in = &kitvapb.CheckpointHeader{}, bufio.NewReader(dec)
	if err := (protodelim.UnmarshalOptions{MaxSize: -1}).UnmarshalFrom(in, header); err != nil {
		dec.Close()
		return nil, nil, nil, fmt.Errorf("%w: its header: %w", errDamaged, err)
	}
	if header.Format != format {
		dec.Close()
		return nil, nil, nil, fmt.Errorf("%w: %d", errFormat, header.Format)
	}
	return header, dec, in, nil
}

// readParts reads the parts of the checkpoint at k into c.
func (l *Ledger) readParts(ctx context.Context, k string, c *checkpoint, patience time.Duration) error {
	type got struct {
		data []byte
		err  error
	}
	parts := c.header.Parts
	ready := make([]chan got, len(parts))
	var calls sync.WaitGroup
	defer calls.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	fetch := func(i int) {
		ready[i] = make(chan got, 1)
		calls.Go(func() {
			data, err := l.object(ctx, partKey(k, parts[i]), patience)
			ready[i] <- got{data, err}
		})
	}
	for i := range min(4, len(parts)) {
		fetch(i)
	}
	for i, part := range parts {
		r := <-ready[i]
		if i+4 < len(parts) {
			fetch(i + 4)
		}
		name := partKey(k, part)
		if r.err != nil {
			return fmt.Errorf("%s: %w", name, r.err)
		}
		if sum := sha256.Sum256(r.data); !bytes.Equal(sum[:], part) {
			return fmt.Errorf("%w: %s does not hold what its name says", errDamaged, name)
		}
		dec, err := newDecoder(r.data)
		if err != nil {
			return err
		}
		err = c.decode(bufio.NewReader(dec))
		dec.Close()
		if err != nil {
			return fmt.Errorf("%w: %s: %w", errDamaged, name, err)
		}
		c.stored += len(r.data)
	}
	return nil
}

// decode reads the sequence on from where it stands, to the end of in: leases until there are as many as the header
// counts, then keys.
func (c *checkpoint) decode(in *bufio.Reader) error {
	opts := protodelim.UnmarshalOptions{MaxSize: -1}
	for {
		var m proto.Message
		lease := int64(len(c.leases)) < c.header.LeaseCount
		if lease {
			m = &kitvapb.LeaseGrant{}
		} else {
			m = &mvccpb.KeyValue{}
		}
		switch err := opts.UnmarshalFrom(in, m); {
		case errors.Is(err, io.EOF):
			return nil
		case err != nil:
			return err
		}
		c.raw += protowire.SizeBytes(proto.Size(m))
		if lease {
			c.leases = append(c.leases, m.(*kitvapb.LeaseGrant))
		} else {
			c.kvs = append(c.kvs, m.(*mvccpb.KeyValue))
		}
	}
}

var (
	errStopped = errors.New("ledger: the lock is no longer kept")
)

// Collect asks for a collection and returns once it is over, with its error. A collection deletes what no start needs
// any more. Its floor is the older of the two newest checkpoints that this node read whole or wrote, never one a
// listing shows, which may be damaged or a header that landed late: every object under checkpoint/ whose index is below
// the floor goes, header or part, unless a pin names that index, and the log is trimmed up to the floor, lowered to the
// lowest pin, but for the terms' first segments. It deletes and trims only once the lock carries the floor, so it waits
// for a write of the lock unless the lock carries it already; a branch deletes the pin at its key in the source, which
// a branch whose name flattens alike shares, only after that. A collection ends once it is over or the ledger is fenced
// or stopped, whatever becomes of the ctx of any call that asked for it: ctx bounds only this call's wait, so once ctx
// ends Collect returns its error and the collection goes on.
func (l *Ledger) Collect(ctx context.Context) error {
	c := l.ask(ctx)
	select {
	case <-c.done:
		return c.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CollectSoon asks for a collection, as Collect does, and returns at once; the collection's error goes to the log.
func (l *Ledger) CollectSoon(ctx context.Context) { l.ask(ctx) }

// collection is one run of collectOnce, which every call that asks for a collection before it starts joins.
type collection struct {
	done chan struct{}
	err  error
}

// ask returns the collection that starts next. One collection runs at a time, and a call made while one runs joins
// the one that starts after it, which lists the checkpoints only then: so a collection covers every checkpoint
// written before a call it answers, and at most one runs and one waits however often calls come. The goroutine that
// runs them is started by the call that finds none running, with its ctx's values but not its end, which the calls
// that join later do not share.
func (l *Ledger) ask(ctx context.Context) *collection {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.next == nil {
		l.next = &collection{done: make(chan struct{})}
	}
	if !l.running {
		l.running = true
		go l.collections(context.WithoutCancel(ctx))
	}
	return l.next
}

func (l *Ledger) collections(ctx context.Context) {
	for {
		l.mu.Lock()
		c := l.next
		l.next, l.running = nil, c != nil
		l.mu.Unlock()
		if c == nil {
			return
		}
		switch c.err = l.collectOnce(ctx); {
		case errors.Is(c.err, errStopped):
			l.Log.InfoContext(ctx, "the collection stopped with its writer")
		case c.err != nil:
			l.Log.WarnContext(ctx, "the collection failed", "err", c.err)
		}
		close(c.done)
	}
}

func (l *Ledger) collectOnce(ctx context.Context) (err error) {
	l.mu.Lock()
	stopped := l.done
	l.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		if Canceled(ctx, err) {
			err = l.ended(stopped)
		}
	}()
	go func() {
		select {
		case <-l.lost:
		case <-stopped:
		case <-ctx.Done():
		}
		cancel()
	}()
	keys, err := l.listUncut(ctx, stopped, l.Prefix+"checkpoint/")
	if err != nil {
		return err
	}
	return l.collect(ctx, stopped, keys)
}

// ended returns ErrFenced once the ledger is fenced, else errStopped once stopped is closed.
func (l *Ledger) ended(stopped <-chan struct{}) error {
	select {
	case <-l.lost:
		return ErrFenced
	default:
	}
	select {
	case <-stopped:
		return errStopped
	default:
		return nil
	}
}

// uncut makes a collection's call, and for as long as it is cut makes it again with twice as long, most at most; a call
// that fails otherwise fails the collection. A journal may ignore ctx, and the goroutine that cancels it may not have
// run yet, so before each send it checks that the writer has not ended: a collection whose writer is fenced or stopped
// deletes and trims nothing more.
func (l *Ledger) uncut(ctx context.Context, stopped <-chan struct{}, what string, limit, most time.Duration, call func(context.Context) error) error {
	for ; ; limit = min(2*limit, most) {
		if err := l.ended(stopped); err != nil {
			return err
		}
		cut, err := within(ctx, limit, call)
		if !cut {
			return err
		}
		l.Log.WarnContext(ctx, "a collection's call was cut", "call", what, "after", limit, "err", err)
	}
}

func (l *Ledger) listUncut(ctx context.Context, stopped <-chan struct{}, dir string) (keys []string, err error) {
	err = l.uncut(ctx, stopped, "list "+dir, l.Deadline, minute*l.Deadline, func(ctx context.Context) (err error) {
		keys, err = list(ctx, l.Journal, dir)
		return err
	})
	return keys, err
}

func (l *Ledger) deleteUncut(ctx context.Context, stopped <-chan struct{}, keys ...string) error {
	return l.uncut(ctx, stopped, "delete "+keys[0], halfMinute*l.Deadline, endless, func(ctx context.Context) error {
		return l.Journal.Delete(ctx, keys...)
	})
}

// raise asks for floor in the lock and returns once a version of the lock that carries it is known to have been in the
// journal: one on its way since before the floor was asked for does not.
func (l *Ledger) raise(ctx context.Context, stopped <-chan struct{}, floor uint64) error {
	l.mu.Lock()
	l.want = max(l.want, floor)
	l.mu.Unlock()
	select {
	case l.raised <- struct{}{}:
	default:
	}
	return l.await(ctx, stopped, func() bool { return l.lock.Floor >= floor })
}

// await returns once the last known version of the lock is as asked, or ErrFenced or errStopped if the ledger is fenced
// or stopped before that is seen, or ctx's error if ctx ends while it waits.
func (l *Ledger) await(ctx context.Context, stopped <-chan struct{}, asked func() bool) error {
	for {
		if err := l.ended(stopped); err != nil {
			return err
		}
		l.mu.Lock()
		is, written := asked(), l.written
		l.mu.Unlock()
		if is {
			return nil
		}
		select {
		case <-written:
		case <-stopped:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// collect deletes the objects of keys below the older of the two newest checkpoints this node read whole or wrote, and
// trims the log from where collections finished up to it, lowered to the lowest pinned one, in ascending batches, and
// moves collected past each batch that was wholly trimmed, so a collection cut short goes on from there. No log is
// listed: the collector has restored or followed every index it trims, so it knows each term start among them. A
// branch deletes its pin once the floor is raised to the older of two checkpoints of its own, so its source's checkpoint
// stays until two of its own follow.
func (l *Ledger) collect(ctx context.Context, stopped <-chan struct{}, keys []string) error {
	l.mu.Lock()
	whole := slices.Clone(l.whole)
	l.mu.Unlock()
	if len(whole) < 2 {
		return nil
	}
	older := whole[0]
	floor := older
	if err := l.raise(ctx, stopped, floor); err != nil {
		return err
	}
	if l.root != nil {
		if err := l.deleteUncut(ctx, stopped, pinKey(l.root.Parent, l.Prefix)); err != nil {
			return err
		}
	}
	pinned := map[uint64]bool{}
	pins, err := l.listUncut(ctx, stopped, l.Prefix+"pins/")
	if err != nil {
		return err
	}
	for _, k := range pins {
		var data []byte
		err := l.uncut(ctx, stopped, "get "+k, l.Deadline, minute*l.Deadline, func(ctx context.Context) (err error) {
			data, _, err = l.Journal.Get(ctx, k)
			return err
		})
		if errors.Is(err, journal.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		pin := &kitvapb.Root{}
		if err := protojson.Unmarshal(data, pin); err != nil {
			return fmt.Errorf("ledger: %s: %w", k, err)
		}
		pinned[pin.Checkpoint] = true
		floor = min(floor, pin.Checkpoint)
	}
	var drop []string
	for _, k := range keys {
		if n, err := index(k); err == nil && n < older && !pinned[n] {
			drop = append(drop, k)
		}
	}
	if len(drop) > 0 {
		if err := l.deleteUncut(ctx, stopped, drop...); err != nil {
			return err
		}
	}
	l.mu.Lock()
	from := l.collected
	l.mu.Unlock()
	if floor <= from {
		return nil
	}
	l.Log.InfoContext(ctx, "collecting", "objects", len(drop), "log from", from, "log floor", floor)
	// Thousands of deletes in one request kept RustFS from answering a write of the lock for seconds.
	for lo := from; lo < floor; {
		hi := min(lo+100, floor)
		var trim []uint64
		l.mu.Lock()
		for n := lo + 1; n <= hi; n++ {
			if !l.starts[n] {
				trim = append(trim, n)
			}
		}
		l.mu.Unlock()
		if len(trim) > 0 {
			if err := l.uncut(ctx, stopped, "trim "+key(l.Prefix, "log", trim[0]), halfMinute*l.Deadline, endless, func(ctx context.Context) error {
				return l.Journal.Trim(ctx, l.Prefix, trim...)
			}); err != nil {
				return err
			}
		}
		l.mu.Lock()
		l.collected = hi
		l.mu.Unlock()
		lo = hi
	}
	return nil
}
