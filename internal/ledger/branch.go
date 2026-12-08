package ledger

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/bucket"
	"go.kitva.io/kitva/internal/kitvapb"
)

func pinKey(parent, child string) string {
	return parent + "pins/" + strings.ReplaceAll(strings.TrimSuffix(child, "/"), "/", "_")
}

// Fork makes child a branch of parent as the bucket holds it now: parent's newest checkpoint and the log after
// it, none of it copied. A pin in parent keeps those objects until the branch has a checkpoint of its own, or until
// another branch whose name flattens alike has one, since the two share the pin. A collection lists the pins only
// once the source's lock carries its floor, so Fork reads that lock after it pins: a floor above the pinned
// checkpoint, or no lock and so no floor, fails the fork, and the pin stays.
func Fork(ctx context.Context, b bucket.Bucket, parent, child string) (*kitvapb.Root, error) {
	root := &kitvapb.Root{Parent: parent}
	checkpoints, err := b.List(ctx, parent+"checkpoint/", "")
	if err != nil {
		return nil, err
	}
	if len(checkpoints) > 0 {
		root.Checkpoint, _ = index(checkpoints[len(checkpoints)-1])
	}
	segments, err := b.List(ctx, parent+"log/", key(parent, "log", root.Checkpoint))
	if err != nil {
		return nil, err
	}
	root.Through = root.Checkpoint
	if len(segments) > 0 {
		root.Through, _ = index(segments[len(segments)-1])
	}
	if root.Through == 0 {
		return nil, errors.New("ledger: the source has no log")
	}
	data, err := protojson.Marshal(root)
	if err != nil {
		return nil, err
	}
	if _, err := b.PutIfAbsent(ctx, pinKey(parent, child), data); err != nil {
		return nil, fmt.Errorf("ledger: pin: %w", err)
	}
	raw, _, err := b.Get(ctx, parent+"lock")
	if errors.Is(err, bucket.ErrNotFound) {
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
	if _, err := b.PutIfAbsent(ctx, child+"root", data); err != nil {
		return nil, fmt.Errorf("ledger: root: %w", err)
	}
	return root, nil
}
