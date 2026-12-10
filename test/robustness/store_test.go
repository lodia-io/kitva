package robustness

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/remote"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func served(t *testing.T, processes int) (*Store, []*remote.Client) {
	t.Helper()
	dir, err := os.MkdirTemp("", "krt")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	s := NewStore(processes)
	t.Cleanup(s.Close)
	var clients []*remote.Client
	for i := range processes {
		socket := filepath.Join(dir, "s"+string(rune('0'+i)))
		require.NoError(t, s.Serve(i, socket))
		c, err := remote.Dial(t.Context(), socket)
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		clients = append(clients, c)
	}
	return s, clients
}

func TestTheRecordKeepsTheFirstEntryAtAnIndex(t *testing.T) {
	ctx := t.Context()
	s := NewStore(1)
	j := s.Switch(0)
	require.NoError(t, j.Append(ctx, Prefix, 1, []byte("first")))
	require.NoError(t, j.Append(ctx, Prefix, 2, []byte("second")))
	require.NoError(t, j.Trim(ctx, Prefix, 1))
	require.NoError(t, j.Append(ctx, Prefix, 1, []byte("other bytes")))

	got, err := s.Journal().Read(ctx, Prefix, 1)
	require.NoError(t, err)
	require.Equal(t, []byte("other bytes"), got, "the journal holds the entry that landed last")
	entries, err := s.Record(Prefix)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("first"), []byte("second")}, entries)
}

func TestTheRecordTakesNoRefusedAppend(t *testing.T) {
	ctx := t.Context()
	s := NewStore(1)
	j := s.Switch(0)
	require.NoError(t, j.Append(ctx, Prefix, 1, []byte("first")))
	require.ErrorIs(t, j.Append(ctx, Prefix, 1, []byte("second")), journal.ErrRefused)
	entries, err := s.Record(Prefix)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("first")}, entries)
}

func TestTheRecordFailsOnAMissingIndex(t *testing.T) {
	ctx := t.Context()
	s := NewStore(1)
	require.NoError(t, s.Switch(0).Append(ctx, Prefix, 1, []byte("a")))
	require.NoError(t, s.Switch(0).Append(ctx, Prefix, 3, []byte("c")))
	_, err := s.Record(Prefix)
	require.ErrorContains(t, err, "none at index 2")
}

func TestTheRecordKeepsEachLogApart(t *testing.T) {
	ctx := t.Context()
	s := NewStore(1)
	require.NoError(t, s.Switch(0).Append(ctx, Prefix+"probe/1/", 1, []byte("probe")))
	require.NoError(t, s.Switch(0).Append(ctx, Prefix, 1, []byte("log")))
	entries, err := s.Record(Prefix)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("log")}, entries)
}

func TestAHeldCallLandsWhenReleasedEvenIfItsCallerGaveUp(t *testing.T) {
	s, clients := served(t, 1)
	s.Switch(0).Always(Hold)

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := clients[0].Append(ctx, Prefix, 1, []byte("late"))
	require.Error(t, err)
	require.NotErrorIs(t, err, journal.ErrRefused)
	_, err = s.Journal().Read(t.Context(), Prefix, 1)
	require.ErrorIs(t, err, journal.ErrNotFound, "a held call has not taken effect")

	s.Switch(0).Release()
	require.Eventually(t, func() bool {
		got, err := s.Journal().Read(t.Context(), Prefix, 1)
		return err == nil && string(got) == "late"
	}, 5*time.Second, 10*time.Millisecond)
}

func TestACallAfterReleaseIsNotHeldAgainByTheRule(t *testing.T) {
	s, clients := served(t, 1)
	s.Switch(0).Always(Hold)
	s.Switch(0).Release()
	s.Switch(0).Set(nil)
	require.NoError(t, clients[0].Append(t.Context(), Prefix, 1, []byte("a")))
}

func TestAFailedCallDoesNotTakeEffectAndIsNotKnownToItsCaller(t *testing.T) {
	s, clients := served(t, 1)
	s.Switch(0).Always(Fail)

	err := clients[0].Append(t.Context(), Prefix, 1, []byte("never"))
	require.Error(t, err)
	require.NotErrorIs(t, err, journal.ErrRefused)
	require.NotErrorIs(t, err, journal.ErrNotFound)
	require.Equal(t, codes.Unavailable, status.Code(errors.Unwrap(err)))
	_, err = s.Journal().Read(t.Context(), Prefix, 1)
	require.ErrorIs(t, err, journal.ErrNotFound)
}

func TestALostAnswerTakesEffectAndIsNotKnownToItsCaller(t *testing.T) {
	s, clients := served(t, 1)
	s.Switch(0).Always(Lose)

	err := clients[0].Append(t.Context(), Prefix, 1, []byte("landed"))
	require.Error(t, err)
	require.NotErrorIs(t, err, journal.ErrRefused)
	got, err := s.Journal().Read(t.Context(), Prefix, 1)
	require.NoError(t, err)
	require.Equal(t, []byte("landed"), got)

	s.Switch(0).Set(nil)
	require.ErrorIs(t, clients[0].Append(t.Context(), Prefix, 1, []byte("landed")), journal.ErrRefused)
}

func TestARuleChoosesByCall(t *testing.T) {
	s, clients := served(t, 2)
	s.Switch(0).Set(func(c Call) Mode {
		if c.Op == "append" && c.Log == Prefix {
			return Fail
		}
		return Pass
	})

	require.Error(t, clients[0].Append(t.Context(), Prefix, 1, []byte("a")))
	require.NoError(t, clients[0].Append(t.Context(), Prefix+"probe/1/", 1, []byte("a")))
	require.NoError(t, clients[1].Append(t.Context(), Prefix, 1, []byte("a")), "another process's switch is its own")
}

func TestTheEventsKeepTheOrderOfCallsAndAnswers(t *testing.T) {
	ctx := t.Context()
	s := NewStore(2)
	require.NoError(t, s.Switch(1).Append(ctx, Prefix, 1, []byte("a")))
	require.ErrorIs(t, s.Switch(0).Append(ctx, Prefix, 1, []byte("b")), journal.ErrRefused)

	events := s.Events()
	require.Len(t, events, 4)
	for i, e := range events {
		require.Equal(t, uint64(i+1), e.Seq)
	}
	require.Equal(t, 1, events[0].Call.Proc)
	require.False(t, events[0].Done)
	require.True(t, events[1].Done)
	require.Empty(t, events[1].Err)
	require.Equal(t, 0, events[2].Call.Proc)
	require.Equal(t, "refused", events[3].Err)
}

func TestALostAnswerToARefusedCallIsNotARefusal(t *testing.T) {
	ctx := t.Context()
	s := NewStore(1)
	j := s.Switch(0)
	require.NoError(t, j.Append(ctx, Prefix, 1, []byte("a")))
	j.Always(Lose)
	err := j.Append(ctx, Prefix, 1, []byte("b"))
	require.ErrorIs(t, err, errLost)
	require.NotErrorIs(t, err, journal.ErrRefused)
}

func TestSaveWritesEveryEntryOfARecordWithAHoleAndFails(t *testing.T) {
	ctx := t.Context()
	s := NewStore(1)
	j := s.Switch(0)
	require.NoError(t, j.Append(ctx, Prefix, 1, []byte("a")))
	require.NoError(t, j.Append(ctx, Prefix, 3, []byte("c")))
	_, err := j.Create(ctx, Prefix+"lock", []byte(`{"term":"1"}`))
	require.NoError(t, err)

	dir := t.TempDir()
	require.ErrorContains(t, s.Save(dir), "none at index 2")
	for name, want := range map[string]string{"log/00000000000000000001": "a", "log/00000000000000000003": "c", "lock.json": `{"term":"1"}`} {
		got, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		require.Equal(t, want, string(got), name)
	}
	calls, err := os.ReadFile(filepath.Join(dir, "calls.txt"))
	require.NoError(t, err)
	require.Contains(t, string(calls), "p0 append r/[3]")
}
