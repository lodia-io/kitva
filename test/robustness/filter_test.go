package robustness

import (
	"slices"
	"testing"

	"github.com/anishathalye/porcupine"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/tests/v3/robustness/model"
	"go.etcd.io/etcd/tests/v3/robustness/report"
)

func clientOp(request model.EtcdRequest, failed bool) porcupine.Operation {
	response := model.MaybeEtcdResponse{}
	if failed {
		response.Error = "context deadline exceeded"
	}
	return porcupine.Operation{Input: request, Output: response}
}

func reportOf(ops ...porcupine.Operation) []report.ClientReport {
	return []report.ClientReport{{ClientID: 1, KeyValue: ops}}
}

func branches(success, failure model.EtcdOperation) model.EtcdRequest {
	return model.EtcdRequest{Type: model.Txn, Txn: &model.TxnRequest{
		OperationsOnSuccess: []model.EtcdOperation{success},
		OperationsOnFailure: []model.EtcdOperation{failure},
	}}
}

func TestOnlyAFailedTransactionOfUniqueWritesThatNonePersistedIsDropped(t *testing.T) {
	for _, tt := range []struct {
		name      string
		ops       []porcupine.Operation
		persisted []model.EtcdRequest
		kept      []int
	}{
		{
			name:      "an unpersisted unique put and a delete of a persisted key",
			ops:       []porcupine.Operation{clientOp(txnReq(putOp("a", "1", 0), delOp("b")), true), clientOp(txnReq(delOp("b")), false)},
			persisted: []model.EtcdRequest{txnReq(delOp("b"))},
			kept:      []int{1},
		},
		{
			name:      "a unique put that persisted",
			ops:       []porcupine.Operation{clientOp(txnReq(putOp("a", "1", 0), delOp("b")), true), clientOp(txnReq(delOp("b")), false)},
			persisted: []model.EtcdRequest{txnReq(putOp("a", "1", 0)), txnReq(delOp("b"))},
			kept:      []int{0, 1},
		},
		{
			name:      "a unique delete that persisted",
			ops:       []porcupine.Operation{clientOp(txnReq(delOp("b")), true)},
			persisted: []model.EtcdRequest{txnReq(delOp("b"))},
			kept:      []int{0},
		},
		{
			name:      "another branch with only non-unique writes",
			ops:       []porcupine.Operation{clientOp(branches(putOp("a", "1", 0), putOp("c", "2", 0)), true), clientOp(txnReq(putOp("c", "2", 0)), false)},
			persisted: []model.EtcdRequest{txnReq(putOp("c", "2", 0))},
			kept:      []int{0, 1},
		},
		{
			name:      "a successful transaction",
			ops:       []porcupine.Operation{clientOp(txnReq(putOp("a", "1", 0)), false)},
			persisted: []model.EtcdRequest{txnReq(putOp("z", "9", 0))},
			kept:      []int{0},
		},
		{
			name:      "a failed request that is no transaction",
			ops:       []porcupine.Operation{clientOp(grantReq(), true)},
			persisted: []model.EtcdRequest{txnReq(putOp("z", "9", 0))},
			kept:      []int{0},
		},
		{
			name:      "a non-unique delete",
			ops:       []porcupine.Operation{clientOp(txnReq(delOp("b")), true), clientOp(txnReq(delOp("b")), false)},
			persisted: []model.EtcdRequest{txnReq(putOp("z", "9", 0))},
			kept:      []int{0, 1},
		},
		{
			name:      "an unpersisted unique delete",
			ops:       []porcupine.Operation{clientOp(txnReq(delOp("b")), true)},
			persisted: []model.EtcdRequest{txnReq(putOp("z", "9", 0))},
			kept:      nil,
		},
		{
			name:      "a write of the failure branch that persisted",
			ops:       []porcupine.Operation{clientOp(branches(putOp("a", "1", 0), putOp("c", "2", 0)), true)},
			persisted: []model.EtcdRequest{txnReq(putOp("c", "2", 0))},
			kept:      []int{0},
		},
		{
			name:      "a delete that another transaction has in its failure branch",
			ops:       []porcupine.Operation{clientOp(txnReq(delOp("b")), true), clientOp(branches(putOp("x", "1", 0), delOp("b")), false)},
			persisted: []model.EtcdRequest{txnReq(putOp("x", "1", 0))},
			kept:      []int{0, 1},
		},
		{
			name:      "a persisted non-unique put",
			ops:       []porcupine.Operation{clientOp(txnReq(putOp("a", "1", 0), putOp("c", "2", 0)), true), clientOp(txnReq(putOp("c", "2", 0)), false)},
			persisted: []model.EtcdRequest{txnReq(putOp("c", "2", 0))},
			kept:      []int{1},
		},
		{
			name:      "a unique delete that persisted beside an unpersisted put",
			ops:       []porcupine.Operation{clientOp(txnReq(putOp("a", "1", 0), delOp("b")), true)},
			persisted: []model.EtcdRequest{txnReq(delOp("b"))},
			kept:      []int{0},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			before := slices.Clone(tt.ops)
			reports := reportOf(tt.ops...)
			got := dropUnpersistedTxns(reports, tt.persisted)
			var want []porcupine.Operation
			for _, i := range tt.kept {
				want = append(want, before[i])
			}
			require.Equal(t, want, got[0].KeyValue)
			require.Equal(t, before, reports[0].KeyValue, "the reports as recorded are not changed")
		})
	}
}
