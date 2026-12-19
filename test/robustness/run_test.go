package robustness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/tests/v3/robustness/client"
	"go.etcd.io/etcd/tests/v3/robustness/model"
	"go.etcd.io/etcd/tests/v3/robustness/traffic"
	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/internal/sim"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
)

const childRun = "KITVA_ROBUSTNESS_CHILD"

func profileNamed(t *testing.T, name string) Profile {
	t.Helper()
	for _, p := range Profiles(t) {
		if p.Name == name {
			return p
		}
	}
	t.Fatalf("no profile %q", name)
	return Profile{}
}

func failedRun(t *testing.T, test string, env ...string) string {
	t.Helper()
	out, _ := failedRunWithReport(t, test, env...)
	return out
}

func failedRunWithReport(t *testing.T, test string, env ...string) (out, report string) {
	t.Helper()
	results := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+test+"$", "-test.count=1")
	cmd.Env = append(append(os.Environ(), "RESULTS_DIR="+results), env...)
	combined, err := cmd.CombinedOutput()
	require.Error(t, err, string(combined))
	reports, err := filepath.Glob(filepath.Join(results, test, "*", "traffic.json"))
	require.NoError(t, err)
	require.Len(t, reports, 1, "the failed run's report is not under RESULTS_DIR")
	return string(combined), filepath.Dir(reports[0])
}

func TestARunWithoutAFailpoint(t *testing.T) {
	name := os.Getenv("KITVA_ROBUSTNESS_PROFILE")
	if name == "" {
		name = "KubernetesLowTraffic"
	}
	Run(t.Context(), t, zaptest.NewLogger(t), Scenario{Profile: profileNamed(t, name), Processes: 1}, kitvaBinary(t))
}

func TestARunFailsWhenAProcessLogsACrash(t *testing.T) {
	line := `time=2026-12-10T20:44:31.000+01:00 level=ERROR msg=stopped err="boom"`
	wrapper := filepath.Join(t.TempDir(), "kitva")
	script := "#!/bin/sh\nprintf '%s\\n' \"$KITVA_CRASH_LINE\" >&2\nexec \"$KITVA_REAL_BINARY\" \"$@\"\n"
	require.NoError(t, os.WriteFile(wrapper, []byte(script), 0o700))
	out := failedRun(t, "TestARunWithoutAFailpoint", "KITVA_BINARY="+wrapper, "KITVA_CRASH_LINE="+line, "KITVA_REAL_BINARY="+kitvaBinary(t))
	require.Contains(t, out, "a process crashed or stopped with an error")
	require.Contains(t, out, line)
}

func TestARunSavesTheJournalAndTheLogsOfItsStoppedProcessesBeforeItValidates(t *testing.T) {
	results := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestARunWithoutAFailpoint$", "-test.count=1", "-test.v")
	cmd.Env = append(os.Environ(), "RESULTS_DIR="+results, "PERSIST_RESULTS=1")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	m := regexp.MustCompile(`(\S+)\tINFO\tValidating linearizable operations`).FindStringSubmatch(string(out))
	require.NotNil(t, m, string(out))
	validating, err := time.Parse("2006-01-02T15:04:05.000Z0700", m[1])
	require.NoError(t, err)
	reports, err := filepath.Glob(filepath.Join(results, "TestARunWithoutAFailpoint", "*"))
	require.NoError(t, err)
	require.Len(t, reports, 1)
	for _, f := range []string{"journal/calls.txt", "logs/kitva-0.log"} {
		info, err := os.Stat(filepath.Join(reports[0], f))
		require.NoError(t, err)
		require.True(t, info.ModTime().Before(validating.Add(time.Millisecond)), "%s written at %v, after the validation began at %v", f, info.ModTime(), validating)
	}
	log, err := os.ReadFile(filepath.Join(reports[0], "logs", "kitva-0.log"))
	require.NoError(t, err)
	require.Contains(t, string(log), "\n--- exit: ")
}

type withholdTheAnswers struct{}

func (withholdTheAnswers) Name() string       { return "WithholdTheAnswers" }
func (withholdTheAnswers) Available(int) bool { return true }
func (withholdTheAnswers) Inject(_ context.Context, _ *zap.Logger, c *Cluster) error {
	c.Front.Withhold()
	return nil
}

type boundedPuts struct{ traffic.Traffic }

func (boundedPuts) RunKeyValueLoop(ctx context.Context, c *client.RecordingClient, p traffic.RunTrafficLoopParam) {
	for i := 0; ; i++ {
		select {
		case <-ctx.Done():
			return
		case <-p.Finish:
			return
		case <-time.After(10 * time.Millisecond):
		}
		putCtx, cancel := context.WithTimeout(ctx, traffic.RequestTimeout)
		_, _ = c.Put(putCtx, "key", fmt.Sprintf("%d-%d", c.ID, i))
		cancel()
	}
}

func profileWithoutItsOwnWatches(t *testing.T) Profile {
	t.Helper()
	p := profileNamed(t, "KubernetesLowTraffic")
	p.Profile.Watch, p.Profile.Compaction = nil, nil
	p.Traffic = boundedPuts{p.Traffic}
	return p
}

func TestARunFailsAndKeepsItsReportWhenTheWatchDoesNotReachTheTrafficsLastRevision(t *testing.T) {
	if os.Getenv(childRun) != "" {
		catchUpTimeout = 2 * time.Second
		Run(t.Context(), t, zaptest.NewLogger(t), Scenario{Profile: profileWithoutItsOwnWatches(t), Processes: 1, Failpoint: withholdTheAnswers{}}, kitvaBinary(t))
		return
	}
	out, report := failedRunWithReport(t, t.Name(), childRun+"=1")
	require.Contains(t, out, "the watch did not reach the traffic's last revision within 2s of the traffic's end")
	for _, f := range []string{"journal/calls.txt", "journal/lock.json", "logs/kitva-0.log"} {
		info, err := os.Stat(filepath.Join(report, f))
		require.NoError(t, err)
		require.NotZero(t, info.Size(), f)
	}
}

func TestARunFailsWhenTheRecordHoldsNoRequest(t *testing.T) {
	if os.Getenv(childRun) != "" {
		Run(t.Context(), t, zaptest.NewLogger(t), Scenario{Profile: profileNamed(t, "KubernetesLowTraffic"), Processes: 1}, kitvaBinary(t))
		return
	}
	wrapper := filepath.Join(t.TempDir(), "kitva")
	script := "#!/bin/sh\nfor a; do shift; set -- \"$@\" \"$(printf '%s' \"$a\" | sed 's,prefix=r/$,prefix=q/,')\"; done\nexec \"$KITVA_REAL_BINARY\" \"$@\"\n"
	require.NoError(t, os.WriteFile(wrapper, []byte(script), 0o700))
	out := failedRun(t, t.Name(), childRun+"=1", "KITVA_BINARY="+wrapper, "KITVA_REAL_BINARY="+kitvaBinary(t))
	require.Contains(t, out, "the persisted requests: the record of r/ holds 0 entries and no request")
}

type rewriteTheRecord struct {
	name    string
	rewrite func(*kitvapb.Txn) bool
}

func (r rewriteTheRecord) Name() string     { return r.name }
func (rewriteTheRecord) Available(int) bool { return true }
func (r rewriteTheRecord) Inject(ctx context.Context, _ *zap.Logger, c *Cluster) error {
	return Wait(ctx, "a transaction to rewrite in the record", func() bool { return c.Store.rec.rewrite(Prefix, r.rewrite) })
}

func (r *recorder) rewrite(log string, rewrite func(*kitvapb.Txn) bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	var held [][]byte
	for n := uint64(1); r.first[log][n] != nil; n++ {
		held = append(held, r.first[log][n])
	}
	if _, err := rewritten(held, rewrite); err != nil {
		return false
	}
	r.edit = func(l string, entries [][]byte) ([][]byte, error) {
		if l != log {
			return entries, nil
		}
		return rewritten(entries, rewrite)
	}
	return true
}

func rewritten(entries [][]byte, rewrite func(*kitvapb.Txn) bool) ([][]byte, error) {
	var stream sim.Stream
	segments := make([]*kitvapb.Segment, len(entries))
	done := false
	for i, data := range entries {
		segment, err := stream.Read(data)
		if err != nil {
			return nil, fmt.Errorf("entry %d: %w", i+1, err)
		}
		for _, record := range segment.Records {
			if txn := record.GetTxn(); txn != nil && !done {
				done = rewrite(txn)
			}
		}
		segments[i] = segment
	}
	if !done {
		return nil, errors.New("no transaction to rewrite")
	}
	var p sim.Packer
	out := make([][]byte, len(segments))
	for i, segment := range segments {
		out[i] = p.Pack(segment, i == 0)
	}
	return out, nil
}

func TestARewrittenRecordReadsOnPastTheEntriesAppendedAfterTheRewrite(t *testing.T) {
	s := NewStore(1)
	var p sim.Packer
	values := []string{fmt.Sprint(rand.New(rand.NewPCG(1, 2)).Perm(100)), fmt.Sprint(rand.New(rand.NewPCG(3, 4)).Perm(100))}
	appendPut := func(n int, key, value string) {
		data := p.Pack(&kitvapb.Segment{Term: 1, Records: []*kitvapb.Record{txn(int64(n+1), put(key, value, 0))}}, n == 1)
		require.NoError(t, s.Switch(0).Append(t.Context(), Prefix, uint64(n), data))
	}
	appendPut(1, "a", values[0])
	appendPut(2, "b", values[1])
	require.True(t, s.rec.rewrite(Prefix, rewriteAPutsValue().rewrite))
	appendPut(3, "a", values[0])
	entries, err := s.Record(Prefix)
	require.NoError(t, err)
	got, err := PersistedRequests(entries)
	require.NoError(t, err)
	require.Equal(t, []model.EtcdRequest{txnReq(putOp("a", "rewritten", 0)), txnReq(putOp("b", values[1], 0)), txnReq(putOp("a", values[0], 0))}, got)
}

func rewriteAPutsValue() rewriteTheRecord {
	return rewriteTheRecord{name: "RewriteAPutsValue", rewrite: func(txn *kitvapb.Txn) bool {
		for _, ev := range txn.Events {
			if ev.Type == mvccpb.Event_PUT {
				ev.Kv.Value = []byte("rewritten")
				return true
			}
		}
		return false
	}}
}

func TestARunFailsWhenTheRecordIsNotWhatTheWatchesSaw(t *testing.T) {
	if os.Getenv(childRun) != "" {
		Run(t.Context(), t, zaptest.NewLogger(t), Scenario{Profile: profileNamed(t, "KubernetesLowTraffic"), Processes: 1, Failpoint: rewriteAPutsValue()}, kitvaBinary(t))
		return
	}
	out := failedRun(t, t.Name(), childRun+"=1")
	require.Contains(t, out, "watch: Failure: ")
	require.NotContains(t, out, "the persisted requests:")
}

func TestARunFailsWhenTheRecordIsNotWhatTheCollectorAloneWatched(t *testing.T) {
	if os.Getenv(childRun) != "" {
		Run(t.Context(), t, zaptest.NewLogger(t), Scenario{Profile: profileWithoutItsOwnWatches(t), Processes: 1, Failpoint: rewriteAPutsValue()}, kitvaBinary(t))
		return
	}
	out := failedRun(t, t.Name(), childRun+"=1")
	require.Contains(t, out, "watch: Failure: ")
	require.NotContains(t, out, "the persisted requests:")
}

func TestARunFailsWhenTheReplayMissesARevision(t *testing.T) {
	if os.Getenv(childRun) != "" {
		rewrite := rewriteTheRecord{name: "RaiseARevision", rewrite: func(txn *kitvapb.Txn) bool {
			txn.Revision++
			return true
		}}
		Run(t.Context(), t, zaptest.NewLogger(t), Scenario{Profile: profileNamed(t, "KubernetesLowTraffic"), Processes: 1, Failpoint: rewrite}, kitvaBinary(t))
		return
	}
	out := failedRun(t, t.Name(), childRun+"=1")
	require.Regexp(t, `the persisted requests: after request 1 of \d+ \(txn\) the model is at revision 2 and the log is at 3`, out)
	require.NotContains(t, out, "watch: Failure: ")
}

type uniqueRevisions struct{ traffic.Traffic }

func (uniqueRevisions) ExpectUniqueRevision() bool { return true }

func TestARunFailsWhenATrafficThatExpectsUniqueRevisionsSeesTwoEventsAtOne(t *testing.T) {
	if os.Getenv(childRun) != "" {
		p := profileNamed(t, "EtcdHighTraffic")
		p.Traffic = uniqueRevisions{p.Traffic}
		Run(t.Context(), t, zaptest.NewLogger(t), Scenario{Profile: p, Processes: 1}, kitvaBinary(t))
		return
	}
	out := failedRun(t, t.Name(), childRun+"=1")
	require.Contains(t, out, "watch: Failure: broke Unique")
}

func TestARunFailsWhenNoRequestPersisted(t *testing.T) {
	c := &Cluster{Store: NewStore(1)}
	_, err := persistedRequests(c)
	require.ErrorContains(t, err, "holds 0 entries and no request")

	log := segments(t, []*kitvapb.Record{termStart()})
	require.NoError(t, c.Store.Switch(0).Append(t.Context(), Prefix, 1, log[0]))
	_, err = persistedRequests(c)
	require.ErrorContains(t, err, "holds 1 entries and no request")

	log = segments(t, []*kitvapb.Record{termStart()}, []*kitvapb.Record{txn(2, put("a", "1", 0))})
	require.NoError(t, c.Store.Switch(0).Append(t.Context(), Prefix, 2, log[1]))
	got, err := persistedRequests(c)
	require.NoError(t, err)
	require.Equal(t, []model.EtcdRequest{txnReq(putOp("a", "1", 0))}, got)
}

func TestTheProfilesAreEtcdsFourByName(t *testing.T) {
	var names []string
	for _, p := range Profiles(t) {
		names = append(names, p.Name)
	}
	require.Equal(t, []string{"EtcdHighTraffic", "EtcdTrafficDeleteLeases", "KubernetesHighTraffic", "KubernetesLowTraffic"}, names)
}
