package robustness

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/tests/v3/robustness/model"
	"go.kitva.io/kitva/internal/kitvapb"
	"google.golang.org/protobuf/proto"
)

func put(key, value string, lease int64) *mvccpb.Event {
	return &mvccpb.Event{Type: mvccpb.Event_PUT, Kv: &mvccpb.KeyValue{Key: []byte(key), Value: []byte(value), Lease: lease}}
}

func del(key string) *mvccpb.Event {
	return &mvccpb.Event{Type: mvccpb.Event_DELETE, Kv: &mvccpb.KeyValue{Key: []byte(key)}}
}

func txn(revision int64, events ...*mvccpb.Event) *kitvapb.Record {
	return &kitvapb.Record{Kind: &kitvapb.Record_Txn{Txn: &kitvapb.Txn{Revision: revision, Events: events}}}
}

func grant() *kitvapb.Record {
	return &kitvapb.Record{Kind: &kitvapb.Record_LeaseGrant{LeaseGrant: &kitvapb.LeaseGrant{Id: 7, Ttl: 60}}}
}

func revoke(id int64) *kitvapb.Record {
	return &kitvapb.Record{Kind: &kitvapb.Record_LeaseRevoke{LeaseRevoke: &kitvapb.LeaseRevoke{Id: id}}}
}

func compaction(revision int64) *kitvapb.Record {
	return &kitvapb.Record{Kind: &kitvapb.Record_Compaction{Compaction: &kitvapb.Compaction{Revision: revision}}}
}

func termStart() *kitvapb.Record {
	return &kitvapb.Record{Kind: &kitvapb.Record_TermStart{TermStart: &kitvapb.TermStart{}}}
}

func segments(t *testing.T, segs ...[]*kitvapb.Record) [][]byte {
	t.Helper()
	var out [][]byte
	for i, records := range segs {
		data, err := proto.Marshal(&kitvapb.Segment{Term: uint64(i + 1), Records: records})
		require.NoError(t, err)
		out = append(out, data)
	}
	return out
}

func putOp(key, value string, lease int64) model.EtcdOperation {
	return model.EtcdOperation{Type: model.PutOperation, Put: model.PutOptions{Key: key, Value: model.ToValueOrHash(value), LeaseID: lease}}
}

func delOp(key string) model.EtcdOperation {
	return model.EtcdOperation{Type: model.DeleteOperation, Delete: model.DeleteOptions{Key: key}}
}

func txnReq(ops ...model.EtcdOperation) model.EtcdRequest {
	return model.EtcdRequest{Type: model.Txn, Txn: &model.TxnRequest{OperationsOnSuccess: ops}}
}

func grantReq() model.EtcdRequest {
	return model.EtcdRequest{Type: model.LeaseGrant, LeaseGrant: &model.LeaseGrantRequest{LeaseID: 7}}
}

func revokeReq(id int64) model.EtcdRequest {
	return model.EtcdRequest{Type: model.LeaseRevoke, LeaseRevoke: &model.LeaseRevokeRequest{LeaseID: id}}
}

func compactReq(revision int64) model.EtcdRequest {
	return model.EtcdRequest{Type: model.Compact, Compact: &model.CompactRequest{Revision: revision}}
}

func TestTheRecordMapsToTheRequestsOfAWAL(t *testing.T) {
	log := segments(t,
		[]*kitvapb.Record{termStart()},
		[]*kitvapb.Record{txn(2, put("a", "1", 0)), grant(), txn(3, put("b", "2", 7), put("c", "3", 0))},
		[]*kitvapb.Record{txn(4, del("c")), compaction(3)},
	)
	got, err := PersistedRequests(log)
	require.NoError(t, err)
	require.Equal(t, []model.EtcdRequest{
		txnReq(putOp("a", "1", 0)),
		grantReq(),
		txnReq(putOp("b", "2", 7), putOp("c", "3", 0)),
		txnReq(delOp("c")),
		compactReq(3),
	}, got)
}

func TestARevocationThatDeletedKeysMapsToOneRevocation(t *testing.T) {
	log := segments(t,
		[]*kitvapb.Record{termStart()},
		[]*kitvapb.Record{grant(), txn(2, put("a", "1", 7), put("b", "2", 7)), txn(3, put("c", "3", 0))},
		[]*kitvapb.Record{txn(4, del("a"), del("b")), revoke(7)},
	)
	got, err := PersistedRequests(log)
	require.NoError(t, err)
	require.Equal(t, []model.EtcdRequest{
		grantReq(),
		txnReq(putOp("a", "1", 7), putOp("b", "2", 7)),
		txnReq(putOp("c", "3", 0)),
		revokeReq(7),
	}, got)
}

func TestATransactionNextToARevocationThatDeletedNothingStaysATransaction(t *testing.T) {
	log := segments(t,
		[]*kitvapb.Record{termStart()},
		[]*kitvapb.Record{grant(), txn(2, put("a", "1", 7)), txn(3, put("b", "2", 0))},
		[]*kitvapb.Record{txn(4, del("b")), revoke(8)},
		[]*kitvapb.Record{txn(5, del("a")), revoke(9)},
	)
	got, err := PersistedRequests(log)
	require.NoError(t, err)
	require.Equal(t, []model.EtcdRequest{
		grantReq(),
		txnReq(putOp("a", "1", 7)),
		txnReq(putOp("b", "2", 0)),
		txnReq(delOp("b")),
		revokeReq(8),
		txnReq(delOp("a")),
		revokeReq(9),
	}, got)
}

func TestATransactionThatDeletesSomeOfALeasesKeysIsNotItsRevocation(t *testing.T) {
	log := segments(t,
		[]*kitvapb.Record{grant(), txn(2, put("a", "1", 7), put("b", "2", 7))},
		[]*kitvapb.Record{txn(3, del("a")), revoke(7)},
	)
	_, err := PersistedRequests(log)
	require.ErrorContains(t, err, "the model is at revision 4 and the log is at 3", "the revocation deletes b in the model, which the log does not")
}

func TestATransactionThatDeletesALeasesKeysAndAnotherIsNotItsRevocation(t *testing.T) {
	log := segments(t,
		[]*kitvapb.Record{grant(), txn(2, put("a", "1", 7), put("b", "2", 7)), txn(3, put("c", "3", 0))},
		[]*kitvapb.Record{txn(4, del("a"), del("b"), del("c")), revoke(7)},
	)
	got, err := PersistedRequests(log)
	require.NoError(t, err)
	require.Equal(t, []model.EtcdRequest{
		grantReq(),
		txnReq(putOp("a", "1", 7), putOp("b", "2", 7)),
		txnReq(putOp("c", "3", 0)),
		txnReq(delOp("a"), delOp("b"), delOp("c")),
		revokeReq(7),
	}, got)
}

func TestATransactionThatAlsoPutsIsNotARevocation(t *testing.T) {
	log := segments(t,
		[]*kitvapb.Record{grant(), txn(2, put("a", "1", 7), put("b", "2", 7))},
		[]*kitvapb.Record{txn(3, del("a"), del("b"), put("c", "3", 0)), revoke(7)},
	)
	got, err := PersistedRequests(log)
	require.NoError(t, err)
	require.Equal(t, []model.EtcdRequest{
		grantReq(),
		txnReq(putOp("a", "1", 7), putOp("b", "2", 7)),
		txnReq(delOp("a"), delOp("b"), putOp("c", "3", 0)),
		revokeReq(7),
	}, got)
}

func TestARevocationThatDeletedNothingWhileItsLeaseStillHeldAKeyFailsTheReplay(t *testing.T) {
	log := segments(t,
		[]*kitvapb.Record{grant(), txn(2, put("a", "1", 7))},
		[]*kitvapb.Record{revoke(7), txn(3, put("b", "2", 0))},
	)
	_, err := PersistedRequests(log)
	require.ErrorContains(t, err, "after request 3 of 4 (leaseRevoke) the model is at revision 3 and the log is at 2")
}

func TestARevisionOutOfOrderFailsTheReplayWithBothRevisions(t *testing.T) {
	log := segments(t, []*kitvapb.Record{txn(2, put("a", "1", 0)), txn(4, put("b", "2", 0))})
	_, err := PersistedRequests(log)
	require.ErrorContains(t, err, "after request 2 of 2 (txn) the model is at revision 3 and the log is at 4")
}

func TestARecordWithoutAKindFailsTheMapping(t *testing.T) {
	log := segments(t, []*kitvapb.Record{{}})
	_, err := PersistedRequests(log)
	require.ErrorContains(t, err, "a record of no kind")
}

func TestTheRequestsOfTheRecordAreTheFirstEntryAtAnIndex(t *testing.T) {
	ctx := t.Context()
	s := NewStore(1)
	j := s.Switch(0)
	first := segments(t,
		[]*kitvapb.Record{termStart()},
		[]*kitvapb.Record{txn(2, put("a", "1", 0))},
		[]*kitvapb.Record{txn(3, put("b", "2", 0))},
	)
	for i, e := range first {
		require.NoError(t, j.Append(ctx, Prefix, uint64(i+1), e))
	}
	other := segments(t, []*kitvapb.Record{termStart()}, []*kitvapb.Record{txn(2, put("z", "9", 0)), txn(3, put("y", "8", 0))})
	require.NoError(t, j.Trim(ctx, Prefix, 2))
	require.NoError(t, j.Append(ctx, Prefix, 2, other[1]))

	entries, err := s.Record(Prefix)
	require.NoError(t, err)
	got, err := PersistedRequests(entries)
	require.NoError(t, err)
	require.Equal(t, []model.EtcdRequest{txnReq(putOp("a", "1", 0)), txnReq(putOp("b", "2", 0))}, got)
}

func TestTheProbesLogIsNotPartOfTheRequests(t *testing.T) {
	ctx := t.Context()
	s := NewStore(1)
	j := s.Switch(0)
	log := segments(t, []*kitvapb.Record{termStart()}, []*kitvapb.Record{txn(2, put("a", "1", 0))})
	require.NoError(t, j.Append(ctx, Prefix+"probe/1/", 1, []byte("not a segment")))
	require.NoError(t, j.Append(ctx, Prefix, 1, log[0]))
	require.NoError(t, j.Append(ctx, Prefix, 2, log[1]))

	entries, err := s.Record(Prefix)
	require.NoError(t, err)
	got, err := PersistedRequests(entries)
	require.NoError(t, err)
	require.Equal(t, []model.EtcdRequest{txnReq(putOp("a", "1", 0))}, got)
}
