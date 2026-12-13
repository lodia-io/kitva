package robustness

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func startedCluster(t *testing.T, processes int) *Cluster {
	t.Helper()
	return startedWith(t, Options{Processes: processes, Advertise: true})
}

func startedWith(t *testing.T, opts Options) *Cluster {
	t.Helper()
	opts.Binary, opts.LogDir = kitvaBinary(t), t.TempDir()
	c, err := NewCluster(opts)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	require.NoError(t, c.Start())
	ctx, cancel := context.WithTimeout(t.Context(), startTimeout)
	defer cancel()
	require.NoError(t, c.Front.WaitReady(ctx))
	return c
}

func clientOf(t *testing.T, c *Cluster) *clientv3.Client {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{c.Front.Address()}, DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func putThrough(t *testing.T, cli *clientv3.Client, key, value string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	_, err := cli.Put(ctx, key, value)
	return err
}

func writerIs(c *Cluster, i int) func() bool {
	return func() bool {
		for _, p := range c.Procs {
			if c.Front.Ready(p.Index) != (p.Index == i) {
				return false
			}
		}
		return true
	}
}

func TestTheEtcdClusterIsTheFrontAlone(t *testing.T) {
	c, err := NewCluster(Options{Processes: 3, Binary: "none", LogDir: t.TempDir()})
	require.NoError(t, err)
	defer c.Close()

	clus := c.Etcd()
	require.Equal(t, []string{c.Front.Address()}, clus.EndpointsGRPC())
	require.Len(t, clus.Procs, 1)
	require.Panics(t, func() { _ = clus.Procs[0].Config() }, "a call the front does not implement panics where it is made")
}

func TestOneOfThreeProcessesIsTheWriterAndTheFrontServesIt(t *testing.T) {
	c := startedCluster(t, 3)
	writer, err := c.Writer(t.Context())
	require.NoError(t, err)
	require.Eventually(t, writerIs(c, writer.Index), 2*time.Second, 10*time.Millisecond)

	cli := clientOf(t, c)
	require.NoError(t, putThrough(t, cli, "a", "1"))
	got, err := cli.Get(t.Context(), "a")
	require.NoError(t, err)
	require.Equal(t, "1", string(got.Kvs[0].Value))
}

func TestAStandbyCallsTheJournalAtRestOnlyWithoutAPathToTheWriter(t *testing.T) {
	for _, advertise := range []bool{true, false} {
		t.Run("advertise "+strconv.FormatBool(advertise), func(t *testing.T) {
			c := startedWith(t, Options{Processes: 3, Advertise: advertise})
			writer, err := c.Writer(t.Context())
			require.NoError(t, err)
			lock, err := c.Lock()
			require.NoError(t, err)
			require.Equal(t, advertise, lock.Address == writer.admin, "the writer is at %s, its lock says %q", writer.admin, lock.Address)

			time.Sleep(3 * time.Second)
			mark := c.Store.Len()
			time.Sleep(2 * LockTTL)
			calls := c.Store.Count(mark, func(e Event) bool { return e.Call.Proc != writer.Index })
			require.Equal(t, advertise, calls == 0, "the standbys called the journal %d times", calls)
		})
	}
}

func TestUnderOneTrafficNoProcessAdvertisesItself(t *testing.T) {
	by := map[bool]int{}
	profiles := Profiles(t)
	for _, p := range profiles {
		by[Scenario{Profile: p}.advertises()]++
	}
	require.Equal(t, map[bool]int{true: len(profiles) - 1, false: 1}, by)
}

func TestAKilledWriterIsReplacedByAStandbyWhichHasItsWrites(t *testing.T) {
	c := startedCluster(t, 3)
	old, err := c.Writer(t.Context())
	require.NoError(t, err)
	require.NoError(t, putThrough(t, clientOf(t, c), "a", "1"))

	old.Kill()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, Wait(ctx, "another writer", func() bool {
		w, err := c.Writer(ctx)
		return err == nil && w != old
	}))
	got, err := clientOf(t, c).Get(t.Context(), "a")
	require.NoError(t, err)
	require.Equal(t, "1", string(got.Kvs[0].Value))

	require.NoError(t, old.Start())
	require.Never(t, func() bool { return c.Front.Ready(old.Index) }, 3*time.Second, 50*time.Millisecond, "the writer that came back stands by")
}

func TestAConnectionToAPausedWriterStaysWithIt(t *testing.T) {
	c := startedCluster(t, 3)
	old, err := c.Writer(t.Context())
	require.NoError(t, err)
	cli := clientOf(t, c)
	require.NoError(t, putThrough(t, cli, "a", "1"))

	old.Pause()
	defer old.Resume()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, Wait(ctx, "another writer", func() bool {
		w, err := c.Writer(ctx)
		return err == nil && w != old
	}))

	require.Error(t, putThrough(t, cli, "b", "2"), "the open connection still reaches the paused writer")
	require.NoError(t, putThrough(t, clientOf(t, c), "b", "2"), "a new connection reaches the new writer")
}

func TestAProcessThatEndsOnItsOwnStartsAgain(t *testing.T) {
	c := startedCluster(t, 1)
	p := c.Procs[0]
	first := p.Exited()
	require.NoError(t, p.cmd.Process.Kill())
	<-first

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, Wait(ctx, "the process to start again", func() bool { return p.Exited() != first && c.Front.Ready(0) }))
	require.NoError(t, putThrough(t, clientOf(t, c), "a", "1"))
	require.ErrorContains(t, crashes(filepath.Dir(p.logPath)), "kitva-0.log: --- exit: signal: killed")
}

func TestAKilledProcessStaysDownUntilItIsStarted(t *testing.T) {
	c := startedCluster(t, 1)
	c.Procs[0].Kill()
	require.NoError(t, crashes(filepath.Dir(c.Procs[0].logPath)))
	becomesWithinAPoll(t, func() bool { return !c.Front.Ready(0) })
	require.Never(t, func() bool { return c.Front.Ready(0) }, 2*time.Second, 50*time.Millisecond)
	require.NoError(t, c.Procs[0].Start())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, c.Front.WaitReady(ctx))
}

func TestAStandbyThatTheTestStopsLogsNothingAboveInfoAndExitsCleanly(t *testing.T) {
	c := startedCluster(t, 2)
	writer, err := c.Writer(t.Context())
	require.NoError(t, err)
	standby := c.Standbys(writer)[0]
	require.NoError(t, standby.Stop())

	data, err := os.ReadFile(standby.logPath)
	require.NoError(t, err)
	_, after, found := strings.Cut(string(data), sigterm+"\n")
	require.True(t, found, string(data))
	lines := strings.Split(strings.TrimSuffix(after, "\n"), "\n")
	require.Equal(t, "--- exit: <nil>", lines[len(lines)-1], string(data))
	for _, line := range lines[:len(lines)-1] {
		_, rest, _ := strings.Cut(line, " ")
		require.True(t, strings.HasPrefix(rest, "level=INFO "), "a line above INFO after the SIGTERM: %s", line)
	}
	require.NoError(t, crashes(filepath.Dir(standby.logPath)))
}

func TestFreePortsAreDistinctAndBelowTheEphemeralRanges(t *testing.T) {
	ports, err := freePorts(64)
	require.NoError(t, err)
	seen := map[int]bool{}
	for _, port := range ports {
		require.False(t, seen[port], "port %d picked twice", port)
		seen[port] = true
		require.GreaterOrEqual(t, port, firstPort)
		require.LessOrEqual(t, port, lastPort)
		require.Less(t, port, 32768)
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:"+strconv.Itoa(port))
		require.NoError(t, err)
		require.NoError(t, l.Close())
	}
}
