package robustness

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAPanicInAProcessLogIsACrash(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-0.log"), []byte("--- start 1\nlevel=INFO msg=ok\n--- exit: exit status 1\n"), 0o600))
	require.NoError(t, crashes(dir))

	require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-1.log"), []byte("--- start 1\npanic: runtime error\n\ngoroutine 1 [running]:\n"), 0o600))
	require.ErrorContains(t, crashes(dir), "kitva-1.log: panic: runtime error")
}

func TestAFatalErrorInAProcessLogIsACrash(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "kitva-0.log"), []byte("--- start 1\nfatal error: concurrent map writes\n\ngoroutine 1 [running]:\n"), 0o600))
	require.ErrorContains(t, crashes(dir), "kitva-0.log: fatal error: concurrent map writes")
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
