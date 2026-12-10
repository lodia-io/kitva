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

func TestAFailedTransactionWithAnUnpersistedUniquePutAndADeleteOfAPersistedKeyIsDropped(t *testing.T) {
	failed := clientOp(txnReq(putOp("a", "1", 0), delOp("b")), true)
	other := clientOp(txnReq(delOp("b")), false)
	reports := reportOf(failed, other)

	got := dropUnpersistedTxns(reports, []model.EtcdRequest{txnReq(delOp("b"))})
	require.Equal(t, []porcupine.Operation{other}, got[0].KeyValue)
	require.Len(t, reports[0].KeyValue, 2, "the reports as recorded are not changed")
}

func TestAFailedTransactionWhoseUniquePutPersistedIsKept(t *testing.T) {
	failed := clientOp(txnReq(putOp("a", "1", 0), delOp("b")), true)
	other := clientOp(txnReq(delOp("b")), false)

	got := dropUnpersistedTxns(reportOf(failed, other), []model.EtcdRequest{txnReq(putOp("a", "1", 0)), txnReq(delOp("b"))})
	require.Equal(t, []porcupine.Operation{failed, other}, got[0].KeyValue)
}

func TestAFailedTransactionWhoseUniqueDeletePersistedIsKept(t *testing.T) {
	failed := clientOp(txnReq(delOp("b")), true)

	got := dropUnpersistedTxns(reportOf(failed), []model.EtcdRequest{txnReq(delOp("b"))})
	require.Equal(t, []porcupine.Operation{failed}, got[0].KeyValue)
}

func TestAFailedTransactionWhoseOtherBranchOnlyHasNonUniqueWritesIsKept(t *testing.T) {
	failed := clientOp(model.EtcdRequest{Type: model.Txn, Txn: &model.TxnRequest{
		OperationsOnSuccess: []model.EtcdOperation{putOp("a", "1", 0)},
		OperationsOnFailure: []model.EtcdOperation{putOp("c", "2", 0)},
	}}, true)
	other := clientOp(txnReq(putOp("c", "2", 0)), false)

	got := dropUnpersistedTxns(reportOf(failed, other), []model.EtcdRequest{txnReq(putOp("c", "2", 0))})
	require.Equal(t, []porcupine.Operation{failed, other}, got[0].KeyValue)
}

func TestASuccessfulTransactionIsNeverDropped(t *testing.T) {
	succeeded := clientOp(txnReq(putOp("a", "1", 0)), false)

	got := dropUnpersistedTxns(reportOf(succeeded), []model.EtcdRequest{txnReq(putOp("z", "9", 0))})
	require.Equal(t, []porcupine.Operation{succeeded}, got[0].KeyValue)
}

func TestAFailedRequestThatIsNoTransactionIsKept(t *testing.T) {
	failed := clientOp(grantReq(), true)

	got := dropUnpersistedTxns(reportOf(failed), []model.EtcdRequest{txnReq(putOp("z", "9", 0))})
	require.Equal(t, []porcupine.Operation{failed}, got[0].KeyValue)
}

func TestAFailedTransactionWithANonUniqueDeleteIsKept(t *testing.T) {
	failed := clientOp(txnReq(delOp("b")), true)
	other := clientOp(txnReq(delOp("b")), false)
	got := dropUnpersistedTxns(reportOf(failed, other), []model.EtcdRequest{txnReq(putOp("z", "9", 0))})
	require.Equal(t, []porcupine.Operation{failed, other}, got[0].KeyValue)
}

func TestAFailedTransactionWithAnUnpersistedUniqueDeleteIsDropped(t *testing.T) {
	failed := clientOp(txnReq(delOp("b")), true)
	got := dropUnpersistedTxns(reportOf(failed), []model.EtcdRequest{txnReq(putOp("z", "9", 0))})
	require.Empty(t, got[0].KeyValue)
}

func TestAFailedTransactionWhoseFailureBranchWritePersistedIsKept(t *testing.T) {
	failed := clientOp(model.EtcdRequest{Type: model.Txn, Txn: &model.TxnRequest{
		OperationsOnSuccess: []model.EtcdOperation{putOp("a", "1", 0)},
		OperationsOnFailure: []model.EtcdOperation{putOp("c", "2", 0)},
	}}, true)
	got := dropUnpersistedTxns(reportOf(failed), []model.EtcdRequest{txnReq(putOp("c", "2", 0))})
	require.Equal(t, []porcupine.Operation{failed}, got[0].KeyValue)
}

func TestADeleteInAnotherTransactionsFailureBranchCountsAgainstUniqueness(t *testing.T) {
	failed := clientOp(txnReq(delOp("b")), true)
	other := clientOp(model.EtcdRequest{Type: model.Txn, Txn: &model.TxnRequest{
		OperationsOnSuccess: []model.EtcdOperation{putOp("x", "1", 0)},
		OperationsOnFailure: []model.EtcdOperation{delOp("b")},
	}}, false)
	got := dropUnpersistedTxns(reportOf(failed, other), []model.EtcdRequest{txnReq(putOp("x", "1", 0))})
	require.Equal(t, []porcupine.Operation{failed, other}, got[0].KeyValue)
}

func TestAPersistedNonUniquePutKeepsNoFailedTransaction(t *testing.T) {
	failed := clientOp(txnReq(putOp("a", "1", 0), putOp("c", "2", 0)), true)
	other := clientOp(txnReq(putOp("c", "2", 0)), false)
	got := dropUnpersistedTxns(reportOf(failed, other), []model.EtcdRequest{txnReq(putOp("c", "2", 0))})
	require.Equal(t, []porcupine.Operation{other}, got[0].KeyValue)
}

func TestAFailedTransactionWhoseUniqueDeletePersistedBesideAnUnpersistedPutIsKept(t *testing.T) {
	failed := clientOp(txnReq(putOp("a", "1", 0), delOp("b")), true)
	got := dropUnpersistedTxns(reportOf(failed), []model.EtcdRequest{txnReq(delOp("b"))})
	require.Equal(t, []porcupine.Operation{failed}, got[0].KeyValue)
}

func TestTheFilterLeavesTheReportsItIsGiven(t *testing.T) {
	failed := clientOp(txnReq(putOp("a", "1", 0), delOp("b")), true)
	other := clientOp(txnReq(delOp("b")), false)
	reports := reportOf(failed, other)
	before := slices.Clone(reports[0].KeyValue)
	dropUnpersistedTxns(reports, []model.EtcdRequest{txnReq(delOp("b"))})
	require.Equal(t, before, reports[0].KeyValue)
}
