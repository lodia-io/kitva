// Package journals names a journal by a URL and opens it, and counts the requests it is asked.
package journals

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	smithyhttp "github.com/aws/smithy-go/transport/http"

	"go.kitva.io/kitva/journal"
)

// Bounds are the upper bounds, in seconds, of the buckets Counted sorts a request's time into.
var Bounds = []float64{0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5}

// Counted counts the requests a journal was asked, by kind, how long each took, and how each that failed failed.
// A Get or a Read that finds nothing has not failed: not found is an answer, and a standby's poll reads the next
// index, which is absent, every time.
type Counted struct {
	journal.Journal
	Gets, Creates, Replaces, Lists, Deletes, Appends, Reads, Trims atomic.Int64

	mu     sync.Mutex
	times  map[string][]int64
	failed map[[2]string]int64
}

// Status names how a request failed: its HTTP status, or what kept it from having one.
func Status(err error) string {
	switch {
	case errors.Is(err, journal.ErrRefused):
		return "412"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() != 0 {
		return strconv.Itoa(re.HTTPStatusCode())
	}
	return "transport"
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
	if err != nil && !errors.Is(err, journal.ErrNotFound) {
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
	maps.Copy(out, c.failed)
	return out
}

func (c *Counted) Get(ctx context.Context, key string) ([]byte, string, error) {
	c.Gets.Add(1)
	start := time.Now()
	data, tag, err := c.Journal.Get(ctx, key)
	c.observe("get", start, err)
	return data, tag, err
}

func (c *Counted) Create(ctx context.Context, key string, data []byte) (string, error) {
	c.Creates.Add(1)
	start := time.Now()
	tag, err := c.Journal.Create(ctx, key, data)
	c.observe("create", start, err)
	return tag, err
}

func (c *Counted) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	c.Replaces.Add(1)
	start := time.Now()
	newTag, err := c.Journal.Replace(ctx, key, data, tag)
	c.observe("replace", start, err)
	return newTag, err
}

func (c *Counted) List(ctx context.Context, dir string) ([]string, error) {
	c.Lists.Add(1)
	start := time.Now()
	keys, err := c.Journal.List(ctx, dir)
	c.observe("list", start, err)
	return keys, err
}

func (c *Counted) Delete(ctx context.Context, keys ...string) error {
	c.Deletes.Add(1)
	start := time.Now()
	err := c.Journal.Delete(ctx, keys...)
	c.observe("delete", start, err)
	return err
}

func (c *Counted) Append(ctx context.Context, log string, index uint64, data []byte) error {
	c.Appends.Add(1)
	start := time.Now()
	err := c.Journal.Append(ctx, log, index, data)
	c.observe("append", start, err)
	return err
}

func (c *Counted) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	c.Reads.Add(1)
	start := time.Now()
	data, err := c.Journal.Read(ctx, log, index)
	c.observe("read", start, err)
	return data, err
}

func (c *Counted) Trim(ctx context.Context, log string, indexes ...uint64) error {
	c.Trims.Add(1)
	start := time.Now()
	err := c.Journal.Trim(ctx, log, indexes...)
	c.observe("trim", start, err)
	return err
}
