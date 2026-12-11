package robustness

import (
	"github.com/anishathalye/porcupine"
	"go.etcd.io/etcd/tests/v3/robustness/model"
	"go.etcd.io/etcd/tests/v3/robustness/report"
)

// dropUnpersistedTxns returns reports without each failed transaction that none of its unique operations persisted.
// etcd's patch keeps a failed transaction as persisted, with an infinite return time, as soon as any of its
// operations has a persisted count, unique or not, before it looks at uniqueness (tests/v3@v3.7.4
// robustness/validate/patch_history.go:136-180). A unique operation is a put whose key and value, or a delete whose
// key, one client request carries.
func dropUnpersistedTxns(reports []report.ClientReport, persisted []model.EtcdRequest) []report.ClientReport {
	client, stored := newTally(), newTally()
	for _, r := range reports {
		for _, op := range r.KeyValue {
			client.add(op.Input.(model.EtcdRequest))
		}
	}
	for _, request := range persisted {
		stored.add(request)
	}
	out := make([]report.ClientReport, len(reports))
	for i, r := range reports {
		out[i] = r
		var kept []porcupine.Operation
		for _, op := range r.KeyValue {
			request := op.Input.(model.EtcdRequest)
			failed := op.Output.(model.MaybeEtcdResponse).Error != ""
			if failed && request.Type == model.Txn && client.unique(request.Txn) && !client.persisted(request.Txn, stored) {
				continue
			}
			kept = append(kept, op)
		}
		out[i].KeyValue = kept
	}
	return out
}

// tally counts operations as etcd's countClientPuts, countPersistedPuts, countClientDeletes and countPersistedDeletes
// do (patch_history.go:341-412): a put by its key and value, a delete by its key, once for each time it occurs among
// the operations of a transaction.
type tally struct {
	puts    map[model.PutOptions]int64
	deletes map[model.DeleteOptions]int64
}

func newTally() tally {
	return tally{puts: map[model.PutOptions]int64{}, deletes: map[model.DeleteOptions]int64{}}
}

func (t tally) add(request model.EtcdRequest) {
	if request.Type != model.Txn {
		return
	}
	for _, op := range request.Txn.AllOperations() {
		switch op.Type {
		case model.PutOperation:
			t.puts[model.PutOptions{Key: op.Put.Key, Value: op.Put.Value}]++
		case model.DeleteOperation:
			t.deletes[op.Delete]++
		default:
		}
	}
}

// unique is etcd's isUniqueTxn (patch_history.go:196-232): each branch has a unique write or no write at all.
func (t tally) unique(txn *model.TxnRequest) bool {
	return t.uniqueOrNoWrites(txn.OperationsOnSuccess) && t.uniqueOrNoWrites(txn.OperationsOnFailure)
}

func (t tally) uniqueOrNoWrites(ops []model.EtcdOperation) bool {
	writes := false
	for _, op := range ops {
		switch op.Type {
		case model.PutOperation:
			writes = true
			if t.puts[model.PutOptions{Key: op.Put.Key, Value: op.Put.Value}] == 1 {
				return true
			}
		case model.DeleteOperation:
			writes = true
			if t.deletes[op.Delete] == 1 {
				return true
			}
		default:
		}
	}
	return !writes
}

// persisted says whether one of the transaction's operations that t counts once is in stored.
func (t tally) persisted(txn *model.TxnRequest, stored tally) bool {
	for _, op := range txn.AllOperations() {
		switch op.Type {
		case model.PutOperation:
			kv := model.PutOptions{Key: op.Put.Key, Value: op.Put.Value}
			if t.puts[kv] == 1 && stored.puts[kv] > 0 {
				return true
			}
		case model.DeleteOperation:
			if t.deletes[op.Delete] == 1 && stored.deletes[op.Delete] > 0 {
				return true
			}
		default:
		}
	}
	return false
}
