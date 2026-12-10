package robustness

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func exitedChannels(c *Cluster) []<-chan struct{} {
	out := make([]<-chan struct{}, len(c.Procs))
	for i, p := range c.Procs {
		out[i] = p.Exited()
	}
	return out
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func injected(t *testing.T, f Failpoint, c *Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, f.Inject(ctx, zap.NewNop(), c))
}

func TestKillStartsTheWriterAgainAndAnotherServes(t *testing.T) {
	c := startedCluster(t, 3)
	writer, err := c.Writer(t.Context())
	require.NoError(t, err)
	before := writer.Exited()

	injected(t, kill{}, c)
	require.True(t, isClosed(before), "the writer was killed")
	require.False(t, isClosed(writer.Exited()), "the writer runs again")
}

func TestStopInOrderStartsTheWriterAgainAndAnotherServes(t *testing.T) {
	c := startedCluster(t, 3)
	writer, err := c.Writer(t.Context())
	require.NoError(t, err)
	before := writer.Exited()

	injected(t, stopInOrder{}, c)
	require.True(t, isClosed(before), "the writer was stopped")
	require.False(t, isClosed(writer.Exited()), "the writer runs again")
}

func TestKillAllKillsEveryProcessAndStartsThemAgain(t *testing.T) {
	c := startedCluster(t, 3)
	before := exitedChannels(c)

	injected(t, killAll{}, c)
	for i, p := range c.Procs {
		require.True(t, isClosed(before[i]), "process %d was killed", p.Index)
		require.False(t, isClosed(p.Exited()), "process %d runs again", p.Index)
	}
}

func callsTheJournalAgain(t *testing.T, c *Cluster, p *Process) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, c.reached(ctx, p, c.Store.Len()), "process %d never called the journal again", p.Index)
}

func TestPauseTheWriterResumesItAndItCallsTheJournalAgain(t *testing.T) {
	c := startedCluster(t, 3)
	writer, err := c.Writer(t.Context())
	require.NoError(t, err)

	injected(t, pauseTheWriter{}, c)
	callsTheJournalAgain(t, c, writer)
}

func TestStrandAStandbyResumesTheOtherStandbyAndItCallsTheJournalAgain(t *testing.T) {
	c := startedCluster(t, 3)
	cli := clientOf(t, c)
	writer, err := c.Writer(t.Context())
	require.NoError(t, err)
	other := c.Standbys(writer)[1]
	ctx, cancel := context.WithCancel(t.Context())
	var puts sync.WaitGroup
	puts.Go(func() {
		for ctx.Err() == nil {
			_, _ = cli.Put(ctx, "a", "1")
		}
	})

	injected(t, strandAStandby{}, c)
	cancel()
	puts.Wait()
	callsTheJournalAgain(t, c, other)
}

func TestLoseTheWritersAnswersFailsWhenNoAppendMeetsIt(t *testing.T) {
	c := startedCluster(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 2*flakyFor)
	defer cancel()
	err := flaky{name: "LoseTheWritersAnswers", mode: Lose}.Inject(ctx, zap.NewNop(), c)
	require.ErrorContains(t, err, ": 0 appends and ")
}

func TestLoseTheWritersAnswersOnALoneWriterIsShorterThanItsLock(t *testing.T) {
	c := startedCluster(t, 1)
	cli := clientOf(t, c)
	ctx, cancel := context.WithCancel(t.Context())
	var puts sync.WaitGroup
	puts.Go(func() {
		for ctx.Err() == nil {
			_, _ = cli.Put(ctx, "a", "1")
		}
	})
	start := time.Now()
	injected(t, flaky{name: "LoseTheWritersAnswers", mode: Lose}, c)
	took := time.Since(start)
	cancel()
	puts.Wait()
	require.Less(t, took, LockTTL)
}

func lateInARenewalPeriod(t *testing.T, c *Cluster, proc int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mark := c.Store.Len()
	require.NoError(t, c.Store.Wait(ctx, "a renewal of the lock", func() bool {
		return c.Store.Count(mark, func(e Event) bool {
			return e.Done && e.Call.Proc == proc && e.Call.Op == "replace" && e.Call.Keys[0] == Prefix+"lock" && e.Err == ""
		}) > 0
	}))
	time.Sleep(LockRenew - 100*time.Millisecond)
}

func answersReady(ctx context.Context, p *Process) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+p.admin+"/readyz", nil)
	if err != nil {
		return false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

var flakyFailpoints = []flaky{{name: "LoseTheWritersAnswers", mode: Lose}, {name: "RefuseTheWritersCalls", mode: Fail}}

func TestALoneWriterKeepsItsLockThroughAFaultThatFailsItsJournalCalls(t *testing.T) {
	for _, f := range flakyFailpoints {
		t.Run(f.name, func(t *testing.T) {
			c := startedCluster(t, 1)
			cli := clientOf(t, c)
			ctx, cancel := context.WithCancel(t.Context())
			var served, unready atomic.Int64
			var loops sync.WaitGroup
			loops.Go(func() {
				for ctx.Err() == nil {
					_, _ = cli.Put(ctx, "a", "1")
				}
			})
			loops.Go(func() {
				for ctx.Err() == nil {
					if answersReady(ctx, c.Procs[0]) {
						served.Add(1)
					} else if ctx.Err() == nil {
						unready.Add(1)
					}
					time.Sleep(5 * time.Millisecond)
				}
			})
			lateInARenewalPeriod(t, c, 0)
			injected(t, f, c)
			cancel()
			loops.Wait()
			require.Positive(t, served.Load())
			require.Zero(t, unready.Load(), "the lone writer stopped answering /readyz while its calls met the fault")
		})
	}
}

func TestAStandbyTakesTheLockOfAWriterWhoseCallsFailForTwoSeconds(t *testing.T) {
	for _, f := range flakyFailpoints {
		t.Run(f.name, func(t *testing.T) {
			c := startedCluster(t, 3)
			cli := clientOf(t, c)
			writer, term, err := c.writerAndTerm(t.Context())
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			var puts sync.WaitGroup
			puts.Go(func() {
				for ctx.Err() == nil {
					_, _ = cli.Put(ctx, "a", "1")
				}
			})
			lateInARenewalPeriod(t, c, writer.Index)
			start := time.Now()
			injected(t, f, c)
			took := time.Since(start)
			after, err := c.term()
			cancel()
			puts.Wait()
			require.NoError(t, err)
			require.GreaterOrEqual(t, took, 2*time.Second)
			require.Greater(t, after, term, "no standby took the lock while the writer's calls met the fault")
		})
	}
}
