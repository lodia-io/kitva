package robustness

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/tests/v3/robustness/model"
	"go.etcd.io/etcd/tests/v3/robustness/traffic"
	"go.kitva.io/kitva/internal/kitvapb"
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
	results := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+test+"$", "-test.count=1")
	cmd.Env = append(append(os.Environ(), "RESULTS_DIR="+results), env...)
	out, err := cmd.CombinedOutput()
	require.Error(t, err, string(out))
	reports, err := filepath.Glob(filepath.Join(results, test, "*", "traffic.json"))
	require.NoError(t, err)
	require.Len(t, reports, 1, "the failed run's report is not under RESULTS_DIR")
	return string(out)
}

func TestARunWithoutAFailpoint(t *testing.T) {
	name := os.Getenv("KITVA_ROBUSTNESS_PROFILE")
	if name == "" {
		name = "KubernetesLowTraffic"
	}
	for _, p := range Profiles(t) {
		if p.Name == name {
			Run(t.Context(), t, zaptest.NewLogger(t), Scenario{Profile: p, Processes: 1}, kitvaBinary(t))
			return
		}
	}
	t.Fatalf("no profile %q", name)
}

func TestARunFailsWhenAProcessLogsACrash(t *testing.T) {
	binary := kitvaBinary(t)
	for name, line := range map[string]string{
		"a fatal error":        "fatal error: concurrent map writes",
		"a stop with an error": `time=2026-12-10T20:44:31.000+01:00 level=ERROR msg=stopped err="boom"`,
	} {
		t.Run(name, func(t *testing.T) {
			wrapper := filepath.Join(t.TempDir(), "kitva")
			script := "#!/bin/sh\nprintf '%s\\n' \"$KITVA_CRASH_LINE\" >&2\nexec \"$KITVA_REAL_BINARY\" \"$@\"\n"
			require.NoError(t, os.WriteFile(wrapper, []byte(script), 0o700))
			out := failedRun(t, "TestARunWithoutAFailpoint", "KITVA_BINARY="+wrapper, "KITVA_CRASH_LINE="+line, "KITVA_REAL_BINARY="+binary)
			require.Contains(t, out, "a process crashed or stopped with an error")
			require.Contains(t, out, line)
		})
	}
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
