package server

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

func TestTheHistorysLeastSizeIsAnEighthOfTheMemoryAndAtMost256MiB(t *testing.T) {
	for _, c := range []struct{ memory, want int64 }{
		{512 << 20, 64 << 20},
		{0, 256 << 20},
		{4 << 30, 256 << 20},
	} {
		if got := New(Config{Memory: c.memory}).least(); got != c.want {
			t.Errorf("with a limit of %d bytes the history's least size is %d, want %d", c.memory, got, c.want)
		}
	}
}

func (l *logLines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func weightsOf(n *testNode) (compacted, live, history int64) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	live, history = n.kv.Weights()
	return n.kv.CompactRev(), live, history
}

func TestTheWriterCompactsTheOldestHalfOfAHistoryPastItsBoundAndAStandbyFollows(t *testing.T) {
	paced(t)
	mem := testBucket(t)
	logged := &logLines{}
	a := startNode(t, mem, "t/", func(cfg *Config) {
		cfg.Memory = 8 << 20
		cfg.Log = slog.New(slog.NewTextHandler(logged, nil))
	})
	a.waitServing(t)
	b := startNode(t, mem, "t/", nil)

	const lived = 40
	for i := range lived {
		if _, err := a.client.Put(short(t), fmt.Sprintf("/l/%02d", i), strings.Repeat("l", 64<<10)); err != nil {
			t.Fatal(err)
		}
	}
	value := strings.Repeat("k", 16<<10)
	cycle := int64(len("k")+len(value)+256) + int64(len("k")+256)
	live := lived * int64(len("/l/00")+64<<10+256)
	bound := max(int64(1<<20), live/2)
	crossing := bound/cycle + 1
	half := (crossing + 1) / 2
	want := int64(2+lived) + 2*(half-1) + 1

	const after = 5
	for range crossing + after {
		if _, err := a.client.Put(short(t), "k", value); err != nil {
			t.Fatal(err)
		}
		if _, err := a.client.Delete(short(t), "k"); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the writer's own compaction", func() bool {
		compacted, _, _ := weightsOf(a)
		return compacted != 0
	})
	line := fmt.Sprintf(`msg="the history outweighs its bound and is compacted" weight=%d revision=%d`, crossing*cycle, want)
	if got := logged.String(); strings.Count(got, "the history outweighs") != 1 || !strings.Contains(got, line) {
		t.Fatalf("the writer logged\n%s\nwant one line with %s", got, line)
	}
	wantHistory := (crossing + after - half) * cycle
	if compacted, l, h := weightsOf(a); compacted != want || l != live || h != wantHistory {
		t.Fatalf("the writer compacted at %d and holds %d living and %d of history, want %d, %d and %d", compacted, l, h, want, live, wantHistory)
	}

	eventually(t, "the standby following the writer", func() bool { return b.Ledger.Loaded() >= a.Ledger.Loaded() })
	if compacted, l, h := weightsOf(b); compacted != want || l != live || h != wantHistory {
		t.Fatalf("the standby compacted at %d and holds %d living and %d of history, want %d, %d and %d", compacted, l, h, want, live, wantHistory)
	}

	for _, rev := range []int64{want, 2} {
		_, err := a.client.Compact(short(t), rev)
		mustBeCompacted(t, fmt.Sprintf("Compact(%d) at or below the writer's own at %d", rev, want), err)
	}
	if _, err := a.client.Compact(short(t), want+1); err != nil {
		t.Fatalf("Compact(%d) above the writer's own: %v", want+1, err)
	}
}
