package server

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func chunksOf(t *testing.T, c *clientv3.Client, key string, opts ...clientv3.OpOption) []*pb.RangeResponse {
	t.Helper()
	stream, err := c.GetStream(short(t), key, opts...)
	if err != nil {
		t.Fatal(err)
	}
	var out []*pb.RangeResponse
	for resp := range stream {
		if resp.Err() != nil {
			t.Fatal(resp.Err())
		}
		out = append(out, resp.RangeResponse)
	}
	return out
}

func refusal(t *testing.T, c *clientv3.Client, r *pb.RangeRequest) string {
	t.Helper()
	stream, err := pb.NewKVClient(c.ActiveConnection()).RangeStream(short(t), r)
	if err == nil {
		_, err = stream.Recv()
	}
	if err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("%v was answered", r)
	}
	s := status.Convert(err)
	return fmt.Sprintf("%v %s", s.Code(), s.Message())
}

func streamedAnswer(t *testing.T, c *clientv3.Client, r *pb.RangeRequest) string {
	t.Helper()
	stream, err := pb.NewKVClient(c.ActiveConnection()).RangeStream(short(t), r)
	if err != nil {
		return answer(nil, err)
	}
	merged := &pb.RangeResponse{}
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return answer((*clientv3.GetResponse)(merged), nil)
		}
		if err != nil {
			return answer(nil, err)
		}
		proto.Merge(merged, resp.RangeResponse)
	}
}

func TestALargeRangeStreamsInChunksUpToTheBound(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c := n.client
	big := strings.Repeat("b", maxRequestBytes-64<<10)
	create(t, c, "/r/0", big, 0)
	for i := range 40 {
		create(t, c, fmt.Sprintf("/r/1-%02d", i), strings.Repeat("v", 100<<10), 0)
	}
	create(t, c, "/r/2", big, 0)
	for i := range 5 {
		create(t, c, fmt.Sprintf("/r/3-%02d", i), strings.Repeat("v", 100<<10), 0)
	}

	chunks := chunksOf(t, c, "/r/", clientv3.WithPrefix())
	if len(chunks) < 4 {
		t.Fatalf("%d chunks", len(chunks))
	}
	last := chunks[len(chunks)-1]
	want, err := c.Get(short(t), "/r/", clientv3.WithPrefix(), clientv3.WithRev(last.Header.GetRevision()))
	if err != nil {
		t.Fatal(err)
	}
	merged := &pb.RangeResponse{}
	for i, chunk := range chunks {
		size := proto.Size(&pb.RangeResponse{Kvs: chunk.Kvs})
		switch {
		case len(chunk.Kvs) == 0:
			t.Errorf("chunk %d is empty", i)
		case len(chunk.Kvs) > 1 && size > maxRequestBytes:
			t.Errorf("chunk %d holds %d keys in %d bytes", i, len(chunk.Kvs), size)
		case chunk != last && size+proto.Size(&pb.RangeResponse{Kvs: chunks[i+1].Kvs[:min(1, len(chunks[i+1].Kvs))]}) <= maxRequestBytes:
			t.Errorf("chunk %d ends at %d bytes, before the next key", i, size)
		}
		if chunk != last && (chunk.Header != nil || chunk.More || chunk.Count != 0) {
			t.Errorf("chunk %d before the last has header %v, more %v, count %d", i, chunk.Header, chunk.More, chunk.Count)
		}
		proto.Merge(merged, chunk)
	}
	if last.Header == nil || last.Count != 47 {
		t.Errorf("the last chunk has header %v and count %d", last.Header, last.Count)
	}
	if !proto.Equal(merged, (*pb.RangeResponse)(want)) {
		t.Errorf("the chunks merged hold %d keys, count %d, header %v; Range holds %d keys, count %d, header %v",
			len(merged.Kvs), merged.Count, merged.Header, len(want.Kvs), want.Count, want.Header)
	}
}

func TestAnEmptyRangeOrACountStreamsOneChunkWithTheHeader(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c := n.client
	rev := create(t, c, "/e/a", "v", 0)

	empty := chunksOf(t, c, "/none/", clientv3.WithPrefix())
	if len(empty) != 1 || empty[0].Header.GetRevision() != rev || len(empty[0].Kvs) != 0 || empty[0].Count != 0 || empty[0].More {
		t.Errorf("an empty range: %v", empty)
	}
	count := chunksOf(t, c, "/e/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if len(count) != 1 || count[0].Header.GetRevision() != rev || len(count[0].Kvs) != 0 || count[0].Count != 1 {
		t.Errorf("a count: %v", count)
	}
}

func TestAStreamReadSlowlyIsTheStateAtItsStart(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	c := n.client
	for i := range 60 {
		create(t, c, fmt.Sprintf("/slow/%02d", i), fmt.Sprintf("%02d", i)+strings.Repeat("v", 150<<10), 0)
	}
	want, err := c.Get(short(t), "/slow/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}

	conn, err := grpc.NewClient(c.Endpoints()[0], grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStaticStreamWindowSize(64<<10), grpc.WithStaticConnWindowSize(64<<10))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	stream, err := pb.NewKVClient(conn).RangeStream(short(t), &pb.RangeRequest{Key: []byte("/slow/"), RangeEnd: []byte(clientv3.GetPrefixRangeEnd("/slow/"))})
	if err != nil {
		t.Fatal(err)
	}
	first, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	got := proto.Clone(first.RangeResponse).(*pb.RangeResponse)

	if _, err := c.Delete(short(t), "/slow/", clientv3.WithPrefix()); err != nil {
		t.Fatal(err)
	}
	newest := create(t, c, "/slow/new", "v", 0)
	if _, err := c.Compact(short(t), newest); err != nil {
		t.Fatal(err)
	}

	chunks := 1
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("after %d chunks: %v", chunks, err)
		}
		proto.Merge(got, resp.RangeResponse)
		chunks++
	}
	if !proto.Equal(got, (*pb.RangeResponse)(want)) {
		t.Errorf("the stream holds %d keys, count %d, header %v; the state at its start %d keys, count %d, header %v",
			len(got.Kvs), got.Count, got.Header, len(want.Kvs), want.Count, want.Header)
	}
	if chunks < 6 {
		t.Errorf("the stream came in %d chunks", chunks)
	}
}

func TestARangeStreamRefusesWhatEtcdRefuses(t *testing.T) {
	etcd := startEtcd(t)
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	key := []byte("/a")
	for _, r := range []*pb.RangeRequest{
		{},
		{Key: key, SortOrder: 7},
		{Key: key, SortTarget: 9},
		{Key: key, SortOrder: pb.RangeRequest_DESCEND},
		{Key: key, SortOrder: pb.RangeRequest_ASCEND, SortTarget: pb.RangeRequest_MOD},
		{Key: key, MinModRevision: 1},
		{Key: key, MaxModRevision: 1},
		{Key: key, MinCreateRevision: 1},
		{Key: key, MaxCreateRevision: 1},
	} {
		if want, got := refusal(t, etcd, r), refusal(t, n.client, r); got != want {
			t.Errorf("%v: etcd answers %q, kitva %q", r, want, got)
		}
	}
}

func TestARangeStreamRefusesATargetOtherThanTheKeyWithNoOrderAsACustomSort(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	key, end := []byte("/a/"), []byte(clientv3.GetPrefixRangeEnd("/a/"))
	for _, r := range []*pb.RangeRequest{
		{Key: key, RangeEnd: end, SortTarget: pb.RangeRequest_VERSION},
		{Key: key, RangeEnd: end, SortTarget: pb.RangeRequest_CREATE},
		{Key: key, RangeEnd: end, SortTarget: pb.RangeRequest_MOD},
		{Key: key, RangeEnd: end, SortTarget: pb.RangeRequest_VALUE, KeysOnly: true},
	} {
		if got := refusal(t, n.client, r); got != "Unimplemented RangeStream does not support custom sort orders" {
			t.Errorf("%v: %s", r, got)
		}
	}
}

func TestARangeStreamServesKeyOrderAscendingAsEtcdDoes(t *testing.T) {
	etcd := startEtcd(t)
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	for _, c := range []*clientv3.Client{etcd, n.client} {
		for i := 4; i >= 0; i-- {
			create(t, c, fmt.Sprintf("/a/%d", i), fmt.Sprint(i), 0)
		}
	}
	key, end := []byte("/a/"), []byte(clientv3.GetPrefixRangeEnd("/a/"))
	for _, r := range []*pb.RangeRequest{
		{Key: key, RangeEnd: end, SortOrder: pb.RangeRequest_ASCEND, SortTarget: pb.RangeRequest_KEY},
		{Key: key, RangeEnd: end, SortOrder: pb.RangeRequest_ASCEND, SortTarget: pb.RangeRequest_KEY, Limit: 2},
	} {
		if want, got := streamedAnswer(t, etcd, r), streamedAnswer(t, n.client, r); got != want {
			t.Errorf("%v:\n  etcd:  %s\n  kitva: %s", r, want, got)
		}
	}
}

func TestARangeStreamOnANodeWhoseLockRanOutAnswersNoLeader(t *testing.T) {
	n := startNode(t, testBucket(t), "t/", nil)
	n.waitServing(t)
	create(t, n.client, "/a", "v", 0)
	n.gate.freeze()
	defer n.gate.thaw()
	deadline := time.Now().Add(10 * testTTL)
	for n.Ledger.Valid() {
		if time.Now().After(deadline) {
			t.Fatal("the lock does not run out")
		}
		time.Sleep(testTTL / 20)
	}
	want := status.Convert(rpctypes.ErrGRPCNoLeader)
	if got := refusal(t, n.client, &pb.RangeRequest{Key: []byte("/a")}); got != fmt.Sprintf("%v %s", want.Code(), want.Message()) {
		t.Errorf("RangeStream answers %s", got)
	}
}
