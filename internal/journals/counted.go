// Package journals names a journal by a URL and opens it, and counts the requests it is asked.
package journals

import (
	"context"
	"errors"
	"strconv"
	"time"

	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/prometheus/client_golang/prometheus"

	"go.kitva.io/kitva/journal"
)

// bounds are the upper bounds, in seconds, of the buckets of kitva_journal_seconds.
var bounds = []float64{0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5}

var ops = []string{"get", "create", "replace", "list", "delete", "append", "read", "trim"}

// Counted counts the requests a journal was asked, by kind, how long each took, and how each that failed failed.
// A Get or a Read that finds nothing has not failed: not found is an answer, and a standby's poll reads the next
// index, which is absent, every time.
type Counted struct {
	journal.Journal
	requests *prometheus.CounterVec
	seconds  *prometheus.HistogramVec
	failed   *prometheus.CounterVec
}

// NewCounted returns a Counted with no journal yet, whose every kind of request is already at zero.
func NewCounted() *Counted {
	c := &Counted{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kitva_journal_requests_total",
			Help: "Requests the journal was asked, by kind.",
		}, []string{"op"}),
		seconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "kitva_journal_seconds",
			Help:    "How long the journal took to answer, by kind.",
			Buckets: bounds,
		}, []string{"op"}),
		failed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kitva_journal_failed_total",
			Help: "Requests the journal failed, by kind and by status.",
		}, []string{"op", "status"}),
	}
	for _, op := range ops {
		c.requests.WithLabelValues(op)
		c.seconds.WithLabelValues(op)
	}
	return c
}

func (c *Counted) Register(r prometheus.Registerer) {
	r.MustRegister(c.requests, c.seconds, c.failed)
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
	c.seconds.WithLabelValues(op).Observe(time.Since(start).Seconds())
	if err != nil && !errors.Is(err, journal.ErrNotFound) {
		c.failed.WithLabelValues(op, Status(err)).Inc()
	}
}

func (c *Counted) Get(ctx context.Context, key string) ([]byte, string, error) {
	c.requests.WithLabelValues("get").Inc()
	start := time.Now()
	data, tag, err := c.Journal.Get(ctx, key)
	c.observe("get", start, err)
	return data, tag, err
}

func (c *Counted) Create(ctx context.Context, key string, data []byte) (string, error) {
	c.requests.WithLabelValues("create").Inc()
	start := time.Now()
	tag, err := c.Journal.Create(ctx, key, data)
	c.observe("create", start, err)
	return tag, err
}

func (c *Counted) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	c.requests.WithLabelValues("replace").Inc()
	start := time.Now()
	newTag, err := c.Journal.Replace(ctx, key, data, tag)
	c.observe("replace", start, err)
	return newTag, err
}

func (c *Counted) List(ctx context.Context, dir string) ([]string, error) {
	c.requests.WithLabelValues("list").Inc()
	start := time.Now()
	keys, err := c.Journal.List(ctx, dir)
	c.observe("list", start, err)
	return keys, err
}

func (c *Counted) Delete(ctx context.Context, keys ...string) error {
	c.requests.WithLabelValues("delete").Inc()
	start := time.Now()
	err := c.Journal.Delete(ctx, keys...)
	c.observe("delete", start, err)
	return err
}

func (c *Counted) Append(ctx context.Context, log string, index uint64, data []byte) error {
	c.requests.WithLabelValues("append").Inc()
	start := time.Now()
	err := c.Journal.Append(ctx, log, index, data)
	c.observe("append", start, err)
	return err
}

func (c *Counted) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	c.requests.WithLabelValues("read").Inc()
	start := time.Now()
	data, err := c.Journal.Read(ctx, log, index)
	c.observe("read", start, err)
	return data, err
}

func (c *Counted) Trim(ctx context.Context, log string, indexes ...uint64) error {
	c.requests.WithLabelValues("trim").Inc()
	start := time.Now()
	err := c.Journal.Trim(ctx, log, indexes...)
	c.observe("trim", start, err)
	return err
}
