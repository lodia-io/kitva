package server

import (
	"context"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type regIn struct {
	cas      bool
	old, new int
}

type regOut struct {
	unknown bool
	ok      bool
	value   int
}

var register = porcupine.NondeterministicModel{
	Init: func() []any { return []any{0} },
	Step: func(st, input, output any) []any {
		state, in, out := st.(int), input.(regIn), output.(regOut)
		switch {
		case !in.cas && out.value == state:
			return []any{state}
		case !in.cas:
			return nil
		case out.unknown && state == in.old:
			return []any{state, in.new}
		case out.unknown:
			return []any{state}
		case out.ok && state == in.old:
			return []any{in.new}
		case !out.ok && state != in.old:
			return []any{state}
		}
		return nil
	},
}

func TestLinearizableAcrossTakeovers(t *testing.T) {
	ttl, renew := testTTL, testRenew
	testTTL, testRenew = time.Duration(testScale)*300*time.Millisecond, time.Duration(testScale)*50*time.Millisecond
	defer func() { testTTL, testRenew = ttl, renew }()

	mem := testBucket(t)
	first := startNode(t, mem, "t/", nil)
	first.waitServing(t)
	if _, err := first.client.Put(short(t), "/reg", "0"); err != nil {
		t.Fatal(err)
	}
	var current atomic.Pointer[testNode]
	current.Store(first)

	var mu sync.Mutex
	var history []porcupine.Operation
	began := time.Now()
	stop := make(chan struct{})
	var clients sync.WaitGroup
	for id := range 6 {
		clients.Go(func() {
			r := rand.New(rand.NewPCG(uint64(id), 1))
			for {
				select {
				case <-stop:
					return
				default:
				}
				c := current.Load().client
				in := regIn{cas: r.IntN(2) == 0, old: r.IntN(4), new: r.IntN(4)}
				out := regOut{}
				ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
				call := time.Since(began).Nanoseconds()
				if in.cas {
					got, err := c.Txn(ctx).If(clientv3.Compare(clientv3.Value("/reg"), "=", strconv.Itoa(in.old))).
						Then(clientv3.OpPut("/reg", strconv.Itoa(in.new))).Commit()
					out.unknown = err != nil
					out.ok = err == nil && got.Succeeded
				} else {
					got, err := c.Get(ctx, "/reg")
					out.unknown = err != nil
					if err == nil {
						out.value, _ = strconv.Atoi(string(got.Kvs[0].Value))
					}
				}
				ret := time.Since(began).Nanoseconds()
				cancel()
				if out.unknown {
					ret = int64(time.Hour)
					time.Sleep(time.Duration(testScale) * 10 * time.Millisecond)
					if !in.cas {
						continue
					}
				}
				mu.Lock()
				history = append(history, porcupine.Operation{ClientId: id, Input: in, Call: call, Output: out, Return: ret})
				mu.Unlock()
			}
		})
	}

	for round, how := range []string{"kill", "freeze", "stop", "freeze", "kill"} {
		time.Sleep(150 * time.Millisecond)
		old := current.Load()
		next := startNode(t, mem, "t/", nil)
		time.Sleep(testTTL / 2)
		switch how {
		case "kill":
			old.Kill()
		case "freeze":
			old.gate.freeze()
		case "stop":
			old.stop()
		}
		next.waitServing(t)
		time.Sleep(time.Duration(round%2) * testTTL / 3)
		current.Store(next)
		if how == "freeze" {
			old.gate.thaw()
		}
	}
	time.Sleep(150 * time.Millisecond)
	close(stop)
	clients.Wait()

	known := 0
	for _, op := range history {
		if !op.Output.(regOut).unknown {
			known++
		}
	}
	if known < 200 {
		t.Fatalf("only %d of %d operations were answered", known, len(history))
	}
	result := porcupine.CheckOperationsTimeout(register.ToModel(), history, 60*time.Second)
	if result != porcupine.Ok {
		t.Fatalf("the history of %d operations (%d answered) is %s", len(history), known, result)
	}
	t.Logf("%d operations, %d answered, over five takeovers: linearizable", len(history), known)
}
