package bucket

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Bounds are the upper bounds, in seconds, of the buckets Counted sorts a request's time into.
var Bounds = []float64{0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5}

// Counted counts the requests a bucket was asked, by kind, how long each took, and how each that failed failed.
type Counted struct {
	Bucket
	Gets, Creates, Replaces, Lists, Deletes atomic.Int64

	mu     sync.Mutex
	times  map[string][]int64
	failed map[[2]string]int64
}

func (c *Counted) observe(op string, start time.Time, err error) {
	took := time.Since(start).Seconds()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.times == nil {
		c.times, c.failed = map[string][]int64{}, map[[2]string]int64{}
	}
	counts := c.times[op]
	if counts == nil {
		counts = make([]int64, len(Bounds)+1)
		c.times[op] = counts
	}
	i := 0
	for i < len(Bounds) && took > Bounds[i] {
		i++
	}
	counts[i]++
	if err != nil {
		c.failed[[2]string{op, Status(err)}]++
	}
}

// Times returns, by kind, how many requests fell into each of Bounds and past the last.
func (c *Counted) Times() map[string][]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string][]int64{}
	for op, counts := range c.times {
		out[op] = append([]int64(nil), counts...)
	}
	return out
}

// Failed returns the failed requests by kind and status.
func (c *Counted) Failed() map[[2]string]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[[2]string]int64{}
	for k, n := range c.failed {
		out[k] = n
	}
	return out
}

func (c *Counted) Get(ctx context.Context, key string) ([]byte, string, error) {
	c.Gets.Add(1)
	start := time.Now()
	data, tag, err := c.Bucket.Get(ctx, key)
	c.observe("get", start, err)
	return data, tag, err
}

func (c *Counted) PutIfAbsent(ctx context.Context, key string, data []byte) (string, error) {
	c.Creates.Add(1)
	start := time.Now()
	tag, err := c.Bucket.PutIfAbsent(ctx, key, data)
	c.observe("create", start, err)
	return tag, err
}

func (c *Counted) PutIfMatch(ctx context.Context, key string, data []byte, tag string) (string, error) {
	c.Replaces.Add(1)
	start := time.Now()
	newTag, err := c.Bucket.PutIfMatch(ctx, key, data, tag)
	c.observe("replace", start, err)
	return newTag, err
}

func (c *Counted) List(ctx context.Context, prefix, after string) ([]string, error) {
	c.Lists.Add(1)
	start := time.Now()
	keys, err := c.Bucket.List(ctx, prefix, after)
	c.observe("list", start, err)
	return keys, err
}

func (c *Counted) Delete(ctx context.Context, keys ...string) error {
	c.Deletes.Add(1)
	start := time.Now()
	err := c.Bucket.Delete(ctx, keys...)
	c.observe("delete", start, err)
	return err
}
