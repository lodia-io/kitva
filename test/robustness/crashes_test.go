package robustness

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAPanicOrAFatalErrorInAProcessLogIsACrash(t *testing.T) {
	for _, tt := range []struct{ name, log, want string }{
		{"a log with neither", "--- start 1\nlevel=INFO msg=ok\n--- exit: exit status 1\n", ""},
		{"a panic", "--- start 1\npanic: runtime error\n\ngoroutine 1 [running]:\n", "kitva-0.log: panic: runtime error"},
		{"a fatal error", "--- start 1\nfatal error: concurrent map writes\n\ngoroutine 1 [running]:\n", "kitva-0.log: fatal error: concurrent map writes"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-0.log"), []byte(tt.log), 0o600))
			if tt.want == "" {
				require.NoError(t, crashes(dir))
				return
			}
			require.ErrorContains(t, crashes(dir), tt.want)
		})
	}
}

func TestAProcessThatStoppedWithAnErrorOtherThanAnotherWritersIsACrash(t *testing.T) {
	dir := t.TempDir()
	fenced := `time=2026-12-10T20:44:31.000+01:00 level=ERROR msg=stopped err="ledger: another writer has taken the log"`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-0.log"), []byte("--- start 1\n"+fenced+"\n--- exit: exit status 1\n"), 0o600))
	require.NoError(t, crashes(dir))

	broken := `time=2026-12-10T20:44:31.000+01:00 level=ERROR msg=stopped err="ledger: the journal breaks a rule of its contract: a replace under an old tag succeeded"`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-1.log"), []byte("--- start 1\n"+broken+"\n--- exit: exit status 1\n"), 0o600))
	require.ErrorContains(t, crashes(dir), "kitva-1.log: "+broken)
}

func TestAnErrorStopAfterTheTestsSIGTERMIsACrashAndACleanExitIsNone(t *testing.T) {
	dir := t.TempDir()
	log := "--- start 1 of process 0\n" + sigterm + "\n" +
		`time=2026-12-10T20:44:31.000+01:00 level=INFO msg="the lock is released"` + "\n--- exit: <nil>\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-0.log"), []byte(log), 0o600))
	require.NoError(t, crashes(dir))

	stopped := `time=2026-12-10T20:44:32.000+01:00 level=ERROR msg=stopped err="context canceled"`
	log += "--- start 2 of process 0\n" + sigterm + "\n" + stopped + "\n--- exit: exit status 1\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-0.log"), []byte(log), 0o600))
	err := crashes(dir)
	require.ErrorContains(t, err, "kitva-0.log: "+stopped)
	require.Equal(t, 1, strings.Count(err.Error(), "kitva-0.log: "))
}

func TestADeathOfASignalTheTestDidNotSendIsACrash(t *testing.T) {
	dir := t.TempDir()
	log := "--- start 1 of process 0\n" + sigkill + "\n--- exit: signal: killed\n" +
		"--- start 2 of process 0\n" + sigterm + "\n--- exit: signal: terminated\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-0.log"), []byte(log), 0o600))
	require.NoError(t, crashes(dir))

	log += "--- start 3 of process 0\n--- exit: signal: killed\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-0.log"), []byte(log), 0o600))
	err := crashes(dir)
	require.ErrorContains(t, err, "kitva-0.log: --- exit: signal: killed")
	require.Equal(t, 1, strings.Count(err.Error(), "--- exit: signal:"))

	for name, log := range map[string]string{
		"a SIGKILL after the test's SIGTERM": "--- start 1 of process 0\n" + sigterm + "\n--- exit: signal: killed\n",
		"a SIGTERM after the test's SIGKILL": "--- start 1 of process 0\n" + sigkill + "\n--- exit: signal: terminated\n",
		"a signal the test never sends":      "--- start 1 of process 0\n" + sigkill + "\n--- exit: signal: segmentation fault\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-0.log"), []byte(log), 0o600))
			require.ErrorContains(t, crashes(dir), "kitva-0.log: --- exit: signal:")
		})
	}
}
