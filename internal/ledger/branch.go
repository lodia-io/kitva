package ledger

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

func pinKey(parent, child string) string {
	return parent + "pins/" + strings.ReplaceAll(strings.TrimSuffix(child, "/"), "/", "_")
}

// Fork makes child a branch of parent as the journal holds it now: parent's newest checkpoint that reads whole and the
// log after it, none of it copied. It reads the checkpoints from the newest down, as a start does, and passes over one
// that is damaged or gone; with none whole the branch starts where the source's log begins, which the check of the
// floor below refuses once the source has collected. Before it writes anything it refuses an empty child, and a child that holds a lock, which
// every prefix a node has served keeps since a lock is never deleted; a node that starts on child while Fork runs
// goes unseen. A pin in parent keeps those objects until the branch has two checkpoints of its own, or until
// another branch whose name flattens alike has two, since the two share the pin. A collection lists the pins only
// once the source's lock carries its floor, so Fork reads that lock after it pins: a floor above the pinned
// checkpoint, or no lock and so no floor, fails the fork, and the pin stays. Each of its calls gets half a minute and is
// sent once.
func Fork(ctx context.Context, j journal.Journal, parent, child string) (*kitvapb.Root, error) {
	if child == "" {
		return nil, errors.New("ledger: the branch's prefix is empty")
	}
	j = patient{j}
	root := &kitvapb.Root{Parent: parent}
	keys, err := list(ctx, j, parent+"checkpoint/")
	if err != nil {
		return nil, err
	}
	if root.Checkpoint, err = newestWhole(ctx, j, headers(keys)); err != nil {
		return nil, err
	}
	if root.Through, err = end(ctx, j, parent, root.Checkpoint); err != nil {
		return nil, err
	}
	if root.Through == 0 {
		return nil, errors.New("ledger: the source has no log")
	}
	data, err := protojson.Marshal(root)
	if err != nil {
		return nil, err
	}
	_, _, err = j.Get(ctx, child+"lock")
	switch {
	case err == nil:
		return nil, fmt.Errorf("ledger: the prefix %q is in use: it holds a lock", child)
	case !errors.Is(err, journal.ErrNotFound):
		return nil, fmt.Errorf("ledger: the branch's lock: %w", err)
	}
	if _, err := j.Create(ctx, pinKey(parent, child), data); err != nil {
		return nil, fmt.Errorf("ledger: pin: %w", err)
	}
	raw, _, err := j.Get(ctx, parent+"lock")
	if errors.Is(err, journal.ErrNotFound) {
		return nil, errors.New("ledger: the source has no lock, so nothing bounds what it collects")
	}
	if err != nil {
		return nil, fmt.Errorf("ledger: the source's lock: %w", err)
	}
	source := &kitvapb.Lock{}
	if err := protojson.Unmarshal(raw, source); err != nil {
		return nil, fmt.Errorf("ledger: the source's lock: %w", err)
	}
	if source.Floor > root.Checkpoint {
		return nil, fmt.Errorf("ledger: the source collected up to %d while checkpoint %d was being pinned", source.Floor, root.Checkpoint)
	}
	if _, err := j.Create(ctx, child+"root", data); err != nil {
		return nil, fmt.Errorf("ledger: root: %w", err)
	}
	return root, nil
}

// newestWhole returns the index of the newest of the checkpoints at keys whose header object and parts read whole, or 0
// when none does. A part is checked against its name and let go. A key whose name is no index is not a checkpoint's, a
// prefix placed under checkpoint/ may hold it, and is passed over; so is a checkpoint that is damaged or gone, as at a
// start, while a format this node does not know and any other error end the fork.
func newestWhole(ctx context.Context, j journal.Journal, keys []string) (uint64, error) {
	for _, k := range slices.Backward(keys) {
		at, err := index(k)
		if err != nil {
			continue
		}
		switch err := readWhole(ctx, j, k); {
		case err == nil:
			return at, nil
		case !errors.Is(err, errDamaged) && !errors.Is(err, journal.ErrNotFound):
			return 0, fmt.Errorf("ledger: %s: %w", k, err)
		}
	}
	return 0, nil
}

func readWhole(ctx context.Context, j journal.Journal, k string) error {
	data, _, err := j.Get(ctx, k)
	if err != nil {
		return err
	}
	header, dec, _, err := openHeader(data)
	if err != nil {
		return err
	}
	dec.Close()
	for _, part := range header.Parts {
		name := partKey(k, part)
		data, _, err := j.Get(ctx, name)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if sum := sha256.Sum256(data); !bytes.Equal(sum[:], part) {
			return fmt.Errorf("%w: %s does not hold what its name says", errDamaged, name)
		}
	}
	return nil
}

// patient is a journal that Fork reaches with half a minute for each call.
type patient struct{ journal.Journal }

func (p patient) Get(ctx context.Context, key string) ([]byte, string, error) {
	ctx, cancel := context.WithTimeout(ctx, halfMinute*deadline)
	defer cancel()
	return p.Journal.Get(ctx, key)
}

func (p patient) Create(ctx context.Context, key string, data []byte) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, halfMinute*deadline)
	defer cancel()
	return p.Journal.Create(ctx, key, data)
}

func (p patient) List(ctx context.Context, dir string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, halfMinute*deadline)
	defer cancel()
	return p.Journal.List(ctx, dir)
}

func (p patient) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, halfMinute*deadline)
	defer cancel()
	return p.Journal.Read(ctx, log, index)
}

// end returns the last index of log above c that is present with every index between c and it, or c: it reads
// c + 1, c + 2, c + 4, … until one is absent, then searches between the last present and that one. The log has no
// holes above the floor, and c, the newest checkpoint that reads whole or 0, may lie below it, where end may stop at a
// hole: the check of the floor after the pin then fails the fork, so no branch reads up to such an end.
func end(ctx context.Context, j journal.Journal, log string, c uint64) (uint64, error) {
	present, absent := c, uint64(0)
	for step := uint64(1); absent == 0; step *= 2 {
		_, err := j.Read(ctx, log, c+step)
		switch {
		case errors.Is(err, journal.ErrNotFound):
			absent = c + step
		case err != nil:
			return 0, err
		default:
			present = c + step
		}
	}
	for absent-present > 1 {
		mid := present + (absent-present)/2
		_, err := j.Read(ctx, log, mid)
		switch {
		case errors.Is(err, journal.ErrNotFound):
			absent = mid
		case err != nil:
			return 0, err
		default:
			present = mid
		}
	}
	return present, nil
}
