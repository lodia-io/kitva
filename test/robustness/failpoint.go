package robustness

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	failpointTimeout = time.Minute
	// flakyAloneFor is how long a flaky fault lasts with no standby: shorter than the lock's validity less the time
	// between two reads of it, it leaves the writer its lock.
	flakyAloneFor = LockRenew
	pausedFor     = 2 * LockTTL
)

// Failpoint is a fault Kitva's own tests inject. Each waits on what it needs in the journal, and fails if the fault
// did not happen, so that a run which injected nothing cannot pass.
type Failpoint interface {
	Name() string
	Available(processes int) bool
	Inject(ctx context.Context, lg *zap.Logger, c *Cluster) error
}

var Failpoints = []Failpoint{
	kill{}, killAll{}, stopInOrder{}, pauseTheWriter{}, stallTheWritersJournal{},
	flaky{name: "LoseTheWritersAnswers", mode: Lose}, flaky{name: "RefuseTheWritersCalls", mode: Fail},
	strandAStandby{}, loseTheNewWritersStart{},
}

func inject(ctx context.Context, lg *zap.Logger, c *Cluster, f Failpoint) error {
	ctx, cancel := context.WithTimeout(ctx, failpointTimeout)
	defer cancel()
	if err := c.Front.WaitReady(ctx); err != nil {
		return fmt.Errorf("before %s: %w", f.Name(), err)
	}
	lg.Info("Triggering failpoint", zap.String("failpoint", f.Name()))
	if err := f.Inject(ctx, lg, c); err != nil {
		return fmt.Errorf("%s: %w", f.Name(), err)
	}
	if err := c.Front.WaitReady(ctx); err != nil {
		return fmt.Errorf("after %s: %w", f.Name(), err)
	}
	lg.Info("Finished triggering failpoint", zap.String("failpoint", f.Name()))
	return nil
}

func (c *Cluster) Lock() (*kitvapb.Lock, error) {
	data, _, err := c.Store.Journal().Get(context.Background(), Prefix+"lock")
	if err != nil {
		return nil, err
	}
	lock := &kitvapb.Lock{}
	return lock, protojson.Unmarshal(data, lock)
}

func (c *Cluster) term() (uint64, error) {
	lock, err := c.Lock()
	if err != nil {
		return 0, err
	}
	return lock.Term, nil
}

// servedAbove waits for a process other than not to answer /readyz with 200 under a lock of a term above term.
func (c *Cluster) servedAbove(ctx context.Context, term uint64, not *Process) (*Process, error) {
	var found *Process
	err := Wait(ctx, fmt.Sprintf("a writer of a term above %d", term), func() bool {
		lock, err := c.Lock()
		if err != nil || lock.Term <= term {
			return false
		}
		for _, p := range c.Procs {
			if p != not && c.Front.Ready(p.Index) {
				found = p
				return true
			}
		}
		return false
	})
	return found, err
}

// reached waits for p to call the journal after mark: a process started again that is not the writer serves nothing,
// so its calls are the only sign it runs.
func (c *Cluster) reached(ctx context.Context, p *Process, mark int) error {
	return Wait(ctx, fmt.Sprintf("process %d to call the journal after its start", p.Index), func() bool {
		return c.Store.Count(mark, func(e Event) bool { return e.Call.Proc == p.Index }) > 0
	})
}

func (c *Cluster) resume(ctx context.Context, p *Process) error {
	mark := c.Store.Len()
	p.Resume()
	return c.reached(ctx, p, mark)
}

func (c *Cluster) writerAndTerm(ctx context.Context) (*Process, uint64, error) {
	w, err := c.Writer(ctx)
	if err != nil {
		return nil, 0, err
	}
	term, err := c.term()
	return w, term, err
}

// restartWriter starts w, which was stopped under the lock of term, once another process serves above term if there
// is one, and returns the process that serves above term.
func (c *Cluster) restartWriter(ctx context.Context, w *Process, term uint64) (*Process, error) {
	var not *Process
	if len(c.Procs) > 1 {
		not = w
		if _, err := c.servedAbove(ctx, term, not); err != nil {
			return nil, err
		}
	}
	mark := c.Store.Len()
	if err := w.Start(); err != nil {
		return nil, err
	}
	next, err := c.servedAbove(ctx, term, not)
	if err != nil {
		return nil, err
	}
	return next, c.reached(ctx, w, mark)
}

func sleepUntil(ctx context.Context, t time.Time) error {
	if wait := time.Until(t); wait > 0 {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(wait):
		}
	}
	return nil
}

func answered(proc int, mode Mode, op, on string) func(Event) bool {
	return func(e Event) bool {
		c := e.Call
		return e.Done && c.Proc == proc && e.Mode == mode && e.Err != "" && c.Op == op && (c.Log == on || len(c.Keys) > 0 && c.Keys[0] == on)
	}
}

type kill struct{}

func (kill) Name() string       { return "Kill" }
func (kill) Available(int) bool { return true }
func (kill) Inject(ctx context.Context, lg *zap.Logger, c *Cluster) error {
	w, term, err := c.writerAndTerm(ctx)
	if err != nil {
		return err
	}
	w.Kill()
	next, err := c.restartWriter(ctx, w, term)
	if err != nil {
		return err
	}
	lg.Info("Killed the writer", zap.Int("writer", w.Index), zap.Uint64("term", term), zap.Int("next", next.Index))
	return nil
}

type killAll struct{}

func (killAll) Name() string       { return "KillAll" }
func (killAll) Available(int) bool { return true }
func (killAll) Inject(ctx context.Context, lg *zap.Logger, c *Cluster) error {
	term, err := c.term()
	if err != nil {
		return err
	}
	for _, p := range c.Procs {
		p.Kill()
	}
	for _, p := range c.Procs {
		select {
		case <-p.Exited():
		default:
			return fmt.Errorf("process %d still ran after the kill", p.Index)
		}
	}
	mark := c.Store.Len()
	for _, p := range c.Procs {
		if err := p.Start(); err != nil {
			return err
		}
	}
	next, err := c.servedAbove(ctx, term, nil)
	if err != nil {
		return err
	}
	for _, p := range c.Procs {
		if err := c.reached(ctx, p, mark); err != nil {
			return err
		}
	}
	lg.Info("Killed every process", zap.Uint64("term", term), zap.Int("next", next.Index))
	return nil
}

type stopInOrder struct{}

func (stopInOrder) Name() string       { return "StopInOrder" }
func (stopInOrder) Available(int) bool { return true }
func (stopInOrder) Inject(ctx context.Context, lg *zap.Logger, c *Cluster) error {
	w, term, err := c.writerAndTerm(ctx)
	if err != nil {
		return err
	}
	if err := w.Stop(); err != nil {
		return err
	}
	lock, err := c.Lock()
	if err != nil {
		return err
	}
	if !lock.Released && lock.Term == term {
		return fmt.Errorf("the writer exited on SIGTERM and left its lock of term %d held", term)
	}
	next, err := c.restartWriter(ctx, w, term)
	if err != nil {
		return err
	}
	lg.Info("Stopped the writer in order", zap.Int("writer", w.Index), zap.Uint64("term", term), zap.Bool("released", lock.Released), zap.Int("next", next.Index))
	return nil
}

type pauseTheWriter struct{}

func (pauseTheWriter) Name() string         { return "PauseTheWriter" }
func (pauseTheWriter) Available(n int) bool { return n > 1 }
func (pauseTheWriter) Inject(ctx context.Context, lg *zap.Logger, c *Cluster) error {
	w, term, err := c.writerAndTerm(ctx)
	if err != nil {
		return err
	}
	paused := time.Now()
	w.Pause()
	next, err := c.servedAbove(ctx, term, w)
	if err != nil {
		return err
	}
	if err := sleepUntil(ctx, paused.Add(pausedFor)); err != nil {
		return err
	}
	lg.Info("Paused the writer", zap.Int("writer", w.Index), zap.Uint64("term", term), zap.Duration("for", time.Since(paused)), zap.Int("next", next.Index))
	return c.resume(ctx, w)
}

type stallTheWritersJournal struct{}

func (stallTheWritersJournal) Name() string         { return "StallTheWritersJournal" }
func (stallTheWritersJournal) Available(n int) bool { return n > 1 }
func (stallTheWritersJournal) Inject(ctx context.Context, lg *zap.Logger, c *Cluster) error {
	w, term, err := c.writerAndTerm(ctx)
	if err != nil {
		return err
	}
	sw := c.Store.Switch(w.Index)
	stalled := time.Now()
	sw.Always(Hold)
	defer sw.Release()
	defer sw.Set(nil)
	next, err := c.servedAbove(ctx, term, w)
	if err != nil {
		return err
	}
	if err := sleepUntil(ctx, stalled.Add(pausedFor)); err != nil {
		return err
	}
	held := c.Store.Count(0, func(e Event) bool { return !e.Done && e.Call.Proc == w.Index && e.Mode == Hold })
	if held == 0 {
		return errors.New("no call of the writer was held")
	}
	sw.Set(nil)
	sw.Release()
	landed := 0
	err = Wait(ctx, "the held calls to land", func() bool {
		landed = c.Store.Count(0, func(e Event) bool { return e.Done && e.Call.Proc == w.Index && e.Mode == Hold })
		return landed >= held
	})
	if err != nil {
		return err
	}
	lg.Info("Stalled the writer's journal", zap.Int("writer", w.Index), zap.Uint64("term", term), zap.Duration("for", time.Since(stalled)), zap.Int("held calls", held), zap.Int("landed", landed), zap.Int("next", next.Index))
	return nil
}

// flaky fails the writer's calls until a standby, whose challenge the writer does not answer meanwhile, has taken the
// lock, and for flakyAloneFor where there is none.
type flaky struct {
	name string
	mode Mode
}

func (f flaky) Name() string     { return f.name }
func (flaky) Available(int) bool { return true }
func (f flaky) Inject(ctx context.Context, lg *zap.Logger, c *Cluster) error {
	w, term, err := c.writerAndTerm(ctx)
	if err != nil {
		return err
	}
	sw := c.Store.Switch(w.Index)
	mark := c.Store.Len()
	start := time.Now()
	sw.Always(f.mode)
	defer sw.Set(nil)
	if len(c.Procs) > 1 {
		if _, err := c.servedAbove(ctx, term, w); err != nil {
			return err
		}
	}
	appends, locks := 0, 0
	err = Wait(ctx, "the writer's appends and its reads of the lock to meet the fault", func() bool {
		appends = c.Store.Count(mark, answered(w.Index, f.mode, "append", Prefix))
		locks = c.Store.Count(mark, answered(w.Index, f.mode, "get", Prefix+"lock"))
		return time.Since(start) > flakyAloneFor && appends > 0 && locks > 0
	})
	if err != nil {
		return fmt.Errorf("%w: %d appends and %d reads of the lock met it", err, appends, locks)
	}
	lg.Info("The writer's calls met a fault", zap.Int("writer", w.Index), zap.String("mode", f.mode.String()), zap.Duration("for", time.Since(start)), zap.Int("appends", appends), zap.Int("reads of the lock", locks))
	return nil
}

type strandAStandby struct{}

func (strandAStandby) Name() string         { return "StrandAStandby" }
func (strandAStandby) Available(n int) bool { return n > 2 }
func (strandAStandby) Inject(ctx context.Context, lg *zap.Logger, c *Cluster) error {
	w, err := c.Writer(ctx)
	if err != nil {
		return err
	}
	standbys := c.Standbys(w)
	stranded, other := standbys[0], standbys[1]
	sw := c.Store.Switch(stranded.Index)
	sw.Always(Hold)
	defer sw.Release()
	defer sw.Set(nil)

	err = Wait(ctx, "the standby to be held", func() bool {
		inflight := c.Store.Count(0, func(e Event) bool {
			return e.Call.Proc == stranded.Index && e.Mode != Hold && !e.Done
		}) - c.Store.Count(0, func(e Event) bool {
			return e.Call.Proc == stranded.Index && e.Mode != Hold && e.Done
		})
		return inflight == 0 && c.Store.Count(0, func(e Event) bool { return e.Call.Proc == stranded.Index && e.Mode == Hold }) > 0
	})
	if err != nil {
		return err
	}
	pass := c.passStart(stranded.Index)

	checkpoints, floor := 0, uint64(0)
	for checkpoints < 2 || floor <= pass {
		end := c.Store.Entries(Prefix)
		if err := Wait(ctx, "the log to grow", func() bool { return c.Store.Entries(Prefix) > end }); err != nil {
			return err
		}
		if err := w.Checkpoint(ctx); err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			continue
		}
		checkpoints++
		lock, err := c.Lock()
		if err != nil {
			return err
		}
		floor = lock.Floor
	}

	other.Pause()
	w.Kill()
	mark := c.Store.Len()
	sw.Set(nil)
	sw.Release()
	if err := Wait(ctx, "the released standby to serve", func() bool { return c.Front.Ready(stranded.Index) }); err != nil {
		return err
	}
	events := c.Store.Events()[mark:]
	restored := slices.IndexFunc(events, func(e Event) bool {
		_, header := checkpointHeader(e)
		return e.Done && e.Call.Proc == stranded.Index && header && e.Err == ""
	})
	began := slices.IndexFunc(events, func(e Event) bool {
		return e.Call.Proc == stranded.Index && e.Call.Op == "append" && e.Call.Log == Prefix
	})
	took := max(began, 0) - 1
	for took >= 0 && !replacedTheLock(events[took], stranded.Index) {
		took--
	}
	if restored < 0 || took < 0 || events[restored].Seq > events[took].Seq {
		return fmt.Errorf("the released standby took the lock without first restoring from a checkpoint: it started a pass at or below %d and the lock's floor was %d", pass, floor)
	}
	lg.Info("Stranded a standby", zap.Int("standby", stranded.Index), zap.Uint64("pass start", pass), zap.Uint64("floor", floor), zap.Int("checkpoints forced", checkpoints), zap.Uint64("checkpoint read at call", events[restored].Seq), zap.Uint64("lock replaced at call", events[took].Seq))
	if err := w.Start(); err != nil {
		return err
	}
	return c.resume(ctx, other)
}

func replacedTheLock(e Event, proc int) bool {
	return e.Done && e.Call.Proc == proc && e.Call.Op == "replace" && e.Err == "" && e.Call.Keys[0] == Prefix+"lock"
}

// passStart is the highest index of the log the process read, or of the checkpoint it restored.
func (c *Cluster) passStart(proc int) uint64 {
	var pass uint64
	for _, e := range c.Store.Events() {
		if !e.Done || e.Call.Proc != proc || e.Err != "" {
			continue
		}
		switch {
		case e.Call.Op == "read" && e.Call.Log == Prefix:
			pass = max(pass, e.Call.Indexes[0])
		default:
			if n, ok := checkpointHeader(e); ok {
				pass = max(pass, n)
			}
		}
	}
	return pass
}

// checkpointHeader returns the index of the checkpoint whose header object e reads, and false for any other call: a
// read of a part, whose name's last segment holds a dot, among them.
func checkpointHeader(e Event) (uint64, bool) {
	if e.Call.Op != "get" {
		return 0, false
	}
	name, ok := strings.CutPrefix(e.Call.Keys[0], Prefix+"checkpoint/")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(name, 10, 64)
	return n, err == nil
}

type loseTheNewWritersStart struct{}

func (loseTheNewWritersStart) Name() string         { return "LoseTheNewWritersStart" }
func (loseTheNewWritersStart) Available(n int) bool { return n > 1 }
func (loseTheNewWritersStart) Inject(ctx context.Context, lg *zap.Logger, c *Cluster) error {
	w, term, err := c.writerAndTerm(ctx)
	if err != nil {
		return err
	}
	mark := c.Store.Len()
	for _, p := range c.Standbys(w) {
		var phase int
		c.Store.Switch(p.Index).Set(func(call Call) Mode {
			switch {
			case phase == 0 && call.Op == "append" && call.Log == Prefix:
				phase = 1
				return Lose
			case phase == 1 && call.Op == "replace" && call.Keys[0] == Prefix+"lock":
				phase = 2
				return Lose
			}
			return Pass
		})
	}
	defer func() {
		for _, p := range c.Standbys(w) {
			c.Store.Switch(p.Index).Set(nil)
		}
	}()
	w.Kill()
	next, err := c.servedAbove(ctx, term, w)
	if err != nil {
		return err
	}
	start := c.Store.Count(mark, answered(next.Index, Lose, "append", Prefix))
	confirmation := c.Store.Count(mark, answered(next.Index, Lose, "replace", Prefix+"lock"))
	if start == 0 || confirmation == 0 {
		return fmt.Errorf("the new writer lost %d answers to its first append and %d to the write of the lock that confirms it", start, confirmation)
	}
	lg.Info("Lost the new writer's start", zap.Int("writer", w.Index), zap.Uint64("term", term), zap.Int("next", next.Index))
	return w.Start()
}
