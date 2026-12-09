package ledger

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

func pinKey(parent, child string) string {
	return parent + "pins/" + strings.ReplaceAll(strings.TrimSuffix(child, "/"), "/", "_")
}

// Fork makes child a branch of parent as the journal holds it now: parent's newest checkpoint and the log after
// it, none of it copied. Before it writes anything it refuses an empty child, and a child that holds a lock, which
// every prefix a node has served keeps since a lock is never deleted; a node that starts on child while Fork runs
// goes unseen. A pin in parent keeps those objects until the branch has a checkpoint of its own, or until
// another branch whose name flattens alike has one, since the two share the pin. A collection lists the pins only
// once the source's lock carries its floor, so Fork reads that lock after it pins: a floor above the pinned
// checkpoint, or no lock and so no floor, fails the fork, and the pin stays.
func Fork(ctx context.Context, j journal.Journal, parent, child string) (*kitvapb.Root, error) {
	if child == "" {
		return nil, errors.New("ledger: the branch's prefix is empty")
	}
	root := &kitvapb.Root{Parent: parent}
	checkpoints, err := list(ctx, j, parent+"checkpoint/")
	if err != nil {
		return nil, err
	}
	if len(checkpoints) > 0 {
		root.Checkpoint, _ = index(checkpoints[len(checkpoints)-1])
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

// end returns the last index of log above c that is present with every index between c and it, or c: it reads
// c + 1, c + 2, c + 4, … until one is absent, then searches between the last present and that one. Above the
// newest checkpoint the log has no holes, since the floor is at or below it, and a collection that raises the floor
// above it meanwhile fails the fork at its check of the floor.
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
