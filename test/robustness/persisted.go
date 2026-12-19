package robustness

import (
	"fmt"
	"slices"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/tests/v3/robustness/model"
	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/sim"
)

// PersistedRequests maps the entries of Kitva's log, in index order from the first, to the requests etcd's WAL would
// hold for them, and checks them against the model: replayed, each transaction must bring it to the revision the log
// gives the transaction, and nothing else may move it. A mismatch is Kitva's fault or the mapping's, and an entry that
// does not read on from the one before it is Kitva's.
//
// Kitva writes a lease's revocation as the transaction that deleted the lease's keys followed by the revocation,
// adjacent in one segment, and a client's transaction may stand next to a revocation that deleted nothing. The two
// are one revocation only if the transaction's events delete exactly the keys on that lease in the state replayed
// so far, since a delete event carries no lease.
//
// The replay cannot tell a revocation that also deleted a key off its lease from a client's transaction that deleted
// the lease's keys and that key, next to a revocation: the log is the same, so both map apart and replay cleanly.
// Linearization finds it on a later read of that key.
func PersistedRequests(entries [][]byte) ([]model.EtcdRequest, error) {
	var requests []model.EtcdRequest
	var revisions []int64
	onLease := map[string]int64{}
	want := int64(1)
	add := func(r model.EtcdRequest) {
		requests = append(requests, r)
		revisions = append(revisions, want)
	}
	var stream sim.Stream
	for n, data := range entries {
		segment, err := stream.Read(data)
		if err != nil {
			return nil, fmt.Errorf("entry %d: %w", n+1, err)
		}
		records := segment.Records
		for i := 0; i < len(records); i++ {
			switch k := records[i].Kind.(type) {
			case *kitvapb.Record_Txn:
				events := k.Txn.Events
				want = k.Txn.Revision
				if i+1 < len(records) && records[i+1].GetLeaseRevoke() != nil && revokes(events, records[i+1].GetLeaseRevoke().Id, onLease) {
					add(model.EtcdRequest{Type: model.LeaseRevoke, LeaseRevoke: &model.LeaseRevokeRequest{LeaseID: records[i+1].GetLeaseRevoke().Id}})
					track(onLease, events)
					i++
					continue
				}
				txn, err := txnRequest(events)
				if err != nil {
					return nil, fmt.Errorf("entry %d: %w", n+1, err)
				}
				add(txn)
				track(onLease, events)
			case *kitvapb.Record_LeaseGrant:
				add(model.EtcdRequest{Type: model.LeaseGrant, LeaseGrant: &model.LeaseGrantRequest{LeaseID: k.LeaseGrant.Id}})
			case *kitvapb.Record_LeaseRevoke:
				add(model.EtcdRequest{Type: model.LeaseRevoke, LeaseRevoke: &model.LeaseRevokeRequest{LeaseID: k.LeaseRevoke.Id}})
				for key, lease := range onLease {
					if lease == k.LeaseRevoke.Id {
						delete(onLease, key)
					}
				}
			case *kitvapb.Record_Compaction:
				add(model.EtcdRequest{Type: model.Compact, Compact: &model.CompactRequest{Revision: k.Compaction.Revision}})
			case *kitvapb.Record_TermStart:
			default:
				return nil, fmt.Errorf("entry %d, record %d: a record of no kind", n+1, i+1)
			}
		}
	}
	return requests, replay(requests, revisions)
}

func replay(requests []model.EtcdRequest, revisions []int64) error {
	state := model.DeterministicModel(keysOf(requests)).Init().(model.EtcdState)
	for i, r := range requests {
		state, _ = state.Step(r)
		if state.Revision != revisions[i] {
			return fmt.Errorf("after request %d of %d (%s) the model is at revision %d and the log is at %d", i+1, len(requests), r.Type, state.Revision, revisions[i])
		}
	}
	return nil
}

func keysOf(requests []model.EtcdRequest) []string {
	var keys []string
	for _, r := range requests {
		if r.Type != model.Txn {
			continue
		}
		for _, op := range r.Txn.OperationsOnSuccess {
			switch op.Type {
			case model.PutOperation:
				keys = append(keys, op.Put.Key)
			case model.DeleteOperation:
				keys = append(keys, op.Delete.Key)
			case model.RangeOperation:
			}
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func txnRequest(events []*mvccpb.Event) (model.EtcdRequest, error) {
	ops := make([]model.EtcdOperation, len(events))
	for i, ev := range events {
		switch ev.Type {
		case mvccpb.Event_PUT:
			ops[i] = model.EtcdOperation{Type: model.PutOperation, Put: model.PutOptions{Key: string(ev.Kv.Key), Value: model.ToValueOrHash(string(ev.Kv.Value)), LeaseID: ev.Kv.Lease}}
		case mvccpb.Event_DELETE:
			ops[i] = model.EtcdOperation{Type: model.DeleteOperation, Delete: model.DeleteOptions{Key: string(ev.Kv.Key)}}
		default:
			return model.EtcdRequest{}, fmt.Errorf("an event of type %s", ev.Type)
		}
	}
	return model.EtcdRequest{Type: model.Txn, Txn: &model.TxnRequest{OperationsOnSuccess: ops}}, nil
}

// revokes says whether events delete exactly the keys that are on lease.
func revokes(events []*mvccpb.Event, lease int64, onLease map[string]int64) bool {
	deleted := map[string]bool{}
	for _, ev := range events {
		if ev.Type != mvccpb.Event_DELETE {
			return false
		}
		deleted[string(ev.Kv.Key)] = true
	}
	held := 0
	for key, l := range onLease {
		if l == lease {
			held++
			if !deleted[key] {
				return false
			}
		}
	}
	return held > 0 && held == len(deleted)
}

func track(onLease map[string]int64, events []*mvccpb.Event) {
	for _, ev := range events {
		key := string(ev.Kv.Key)
		if ev.Type == mvccpb.Event_PUT && ev.Kv.Lease != 0 {
			onLease[key] = ev.Kv.Lease
		} else {
			delete(onLease, key)
		}
	}
}
