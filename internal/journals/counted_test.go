package journals

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/journal"
)

func counts(t *testing.T, reg *prometheus.Registry, name string) map[string]*dto.Metric {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*dto.Metric{}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			var key []string
			for _, l := range m.GetLabel() {
				key = append(key, l.GetName()+"="+l.GetValue())
			}
			out[strings.Join(key, ",")] = m
		}
	}
	return out
}

func TestAbsentGetsAndReadsAreCountedAsRequestsAndNotAsFailures(t *testing.T) {
	ctx := context.Background()
	reg := prometheus.NewRegistry()
	c := NewCounted()
	c.Register(reg)
	c.Journal = mem.New()
	for range 3 {
		if _, _, err := c.Get(ctx, "k"); !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("get: %v", err)
		}
		if _, err := c.Read(ctx, "l/", 1); !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("read: %v", err)
		}
	}
	requests := counts(t, reg, "kitva_journal_requests_total")
	for _, op := range []string{"get", "create", "replace", "list", "delete", "append", "read", "trim"} {
		want := 0.0
		if op == "get" || op == "read" {
			want = 3
		}
		m := requests["op="+op]
		if m == nil || m.GetCounter().GetValue() != want {
			t.Errorf("%s: %v requests, want %v", op, m, want)
		}
	}
	if got := counts(t, reg, "kitva_journal_failed_total"); len(got) != 0 {
		t.Errorf("failed: %v, want none", got)
	}
	for op, m := range counts(t, reg, "kitva_journal_seconds") {
		h := m.GetHistogram()
		want := uint64(0)
		if op == "op=get" || op == "op=read" {
			want = 3
		}
		if h.GetSampleCount() != want {
			t.Errorf("%s: %d requests timed, want %d", op, h.GetSampleCount(), want)
		}
		var got []float64
		for _, b := range h.GetBucket() {
			got = append(got, b.GetUpperBound())
		}
		if !slices.Equal(got, bounds) {
			t.Errorf("%s: buckets %v, want %v", op, got, bounds)
		}
	}
}

type slow struct {
	journal.Journal
	took time.Duration
}

func (s slow) Get(ctx context.Context, key string) ([]byte, string, error) {
	time.Sleep(s.took)
	return s.Journal.Get(ctx, key)
}

func TestARequestIsTimedInSecondsIntoTheBucketsFromTheFirstBoundAboveItsTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewRegistry()
		c := NewCounted()
		c.Register(reg)
		c.Journal = slow{Journal: mem.New(), took: 30 * time.Millisecond}
		_, _, _ = c.Get(t.Context(), "k")
		h := counts(t, reg, "kitva_journal_seconds")["op=get"].GetHistogram()
		if h.GetSampleCount() != 1 || h.GetSampleSum() != 0.03 {
			t.Errorf("a get of 30 ms: %d requests in %v seconds", h.GetSampleCount(), h.GetSampleSum())
		}
		var got []string
		for _, b := range h.GetBucket() {
			got = append(got, fmt.Sprintf("%v:%d", b.GetUpperBound(), b.GetCumulativeCount()))
		}
		want := []string{"0.005:0", "0.01:0", "0.02:0", "0.05:1", "0.1:1", "0.2:1", "0.5:1", "1:1", "2:1", "5:1"}
		if !slices.Equal(got, want) {
			t.Errorf("buckets %v, want %v", got, want)
		}
	})
}

type failing struct {
	journal.Journal
	err error
}

func (f failing) Get(context.Context, string) ([]byte, string, error)  { return nil, "", f.err }
func (f failing) Read(context.Context, string, uint64) ([]byte, error) { return nil, f.err }

func TestRefusalsAndAnswersNotKnownAreStillCountedAsFailures(t *testing.T) {
	ctx := context.Background()
	reg := prometheus.NewRegistry()
	c := NewCounted()
	c.Register(reg)
	c.Journal = mem.New()
	if _, err := c.Create(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Create(ctx, "k", []byte("w")); !errors.Is(err, journal.ErrRefused) {
		t.Fatalf("a second create: %v", err)
	}
	if err := c.Append(ctx, "l/", 1, []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := c.Append(ctx, "l/", 1, []byte("w")); !errors.Is(err, journal.ErrRefused) {
		t.Fatalf("a second append: %v", err)
	}
	c.Journal = failing{Journal: c.Journal, err: errors.New("the store answered 503")}
	if _, _, err := c.Get(ctx, "k"); err == nil {
		t.Fatal("get answered nil")
	}
	if _, err := c.Read(ctx, "l/", 1); err == nil {
		t.Fatal("read answered nil")
	}
	want := map[string]float64{"op=create,status=412": 1, "op=append,status=412": 1, "op=get,status=transport": 1, "op=read,status=transport": 1}
	got := map[string]float64{}
	for k, m := range counts(t, reg, "kitva_journal_failed_total") {
		got[k] = m.GetCounter().GetValue()
	}
	if !maps.Equal(got, want) {
		t.Errorf("failed: %v, want %v", got, want)
	}
}
