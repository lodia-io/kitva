package server

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/kitvapb"
)

type spanAt struct {
	d   time.Duration
	key string
}

type lockWrite struct {
	start, end time.Time
}

var lockTimes struct {
	sync.Mutex
	last  map[string]lockWrite
	calls []time.Duration
	cover []spanAt
	spans []time.Duration
}

func timeLock(key string, data []byte, start time.Time, err error) {
	if !strings.HasSuffix(key, "/lock") || os.Getenv("KITVA_TEST_LOCKTIMES") == "" {
		return
	}
	end := time.Now()
	lock := &kitvapb.Lock{}
	_ = protojson.Unmarshal(data, lock)
	id := key + " " + lock.Holder
	lockTimes.Lock()
	defer lockTimes.Unlock()
	if lockTimes.last == nil {
		lockTimes.last = map[string]lockWrite{}
	}
	lockTimes.calls = append(lockTimes.calls, end.Sub(start))
	if err != nil {
		return
	}
	if prev, ok := lockTimes.last[id]; ok {
		span := end.Sub(prev.start)
		lockTimes.spans = append(lockTimes.spans, span)
		lockTimes.cover = append(lockTimes.cover, spanAt{span, key})
	}
	if lock.Released {
		delete(lockTimes.last, id)
	} else {
		lockTimes.last[id] = lockWrite{start, end}
	}
}

var lockOut *os.File

func quantiles(name string, d []time.Duration) {
	if len(d) == 0 {
		return
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	q := func(p float64) time.Duration { return d[int(p*float64(len(d)-1))].Round(time.Millisecond) }
	fmt.Fprintf(lockOut, "locktimes %s: n=%d p50=%v p90=%v p99=%v p99.9=%v max=%v\n", name, len(d), q(.5), q(.9), q(.99), q(.999), d[len(d)-1].Round(time.Millisecond))
}

func TestMain(m *testing.M) {
	code := m.Run()
	if name := os.Getenv("KITVA_TEST_LOCKTIMES"); name != "" {
		f, err := os.Create(name)
		if err != nil {
			panic(err)
		}
		lockOut = f
		lockTimes.Lock()
		quantiles("call", lockTimes.calls)
		quantiles("span", lockTimes.spans)
		sort.Slice(lockTimes.cover, func(i, j int) bool { return lockTimes.cover[i].d > lockTimes.cover[j].d })
		for _, c := range lockTimes.cover[:min(15, len(lockTimes.cover))] {
			fmt.Fprintf(lockOut, "locktimes top span %v %s\n", c.d.Round(time.Millisecond), c.key)
		}
		lockTimes.Unlock()
		_ = f.Close()
	}
	os.Exit(code)
}
