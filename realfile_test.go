package flock

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/opensvc/fcntllock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHelperTryLock is not a test: run as another process, it tries the lock
// of FLOCK_HELPER_PATH once, and exits 0 when it got it, 1 when refused.
func TestHelperTryLock(t *testing.T) {
	p := os.Getenv("FLOCK_HELPER_PATH")
	if p == "" {
		t.Skip("helper process")
	}
	l := New(p, "helper", fcntllock.New)
	if err := l.TryLock(); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

// lockedByAnother says whether another process is refused the lock of p.
func lockedByAnother(t *testing.T, p string) bool {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperTryLock$")
	cmd.Env = append(os.Environ(), "FLOCK_HELPER_PATH="+p)
	err := cmd.Run()
	if err == nil {
		return false
	}
	if ee, ok := err.(*exec.ExitError); ok && ee.ExitCode() == 1 {
		return true
	}
	require.NoError(t, err)
	return false
}

// The lock file is kept and emptied by UnLock: a lock is the one of the
// file, and a new file at the path would be locked by another process while
// a process holds the lock of the file removed.
func TestUnLockKeepsTheFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lck")
	l := New(p, "s1", fcntllock.New)
	require.NoError(t, l.Lock(time.Second, "intent1"))
	require.NoError(t, l.UnLock())
	fi, err := os.Stat(p)
	require.NoError(t, err, "the lock file is kept")
	assert.Zero(t, fi.Size(), "and emptied of its holder")
}

// A lock taken again by the same T, unlocked first, excludes the other
// processes: the lock is the one of the file at the path, not of a file
// removed meanwhile.
func TestLockAgainExcludesOtherProcesses(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lck")
	l := New(p, "s1", fcntllock.New)
	require.NoError(t, l.Lock(time.Second, "first"))
	require.True(t, lockedByAnother(t, p))
	require.NoError(t, l.UnLock())
	assert.False(t, lockedByAnother(t, p), "released")

	require.NoError(t, l.Lock(time.Second, "second"))
	assert.True(t, lockedByAnother(t, p), "locked again, the other processes excluded")
	require.NoError(t, l.UnLock())
}

// The holder of a lock taken again is written from the start of the file,
// read back by a probe.
func TestLockAgainWritesTheHolderFromTheStart(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lck")
	l := New(p, "s1", fcntllock.New)
	require.NoError(t, l.Lock(time.Second, "a-long-first-intent"))
	require.NoError(t, l.UnLock())
	require.NoError(t, l.Lock(time.Second, "second"))
	defer func() { _ = l.UnLock() }()

	b, err := os.ReadFile(p)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(b, []byte("{")), "the holder at the start of the file: %q", b)
	m, err := New(p, "s2", fcntllock.New).readMeta()
	require.NoError(t, err)
	assert.Equal(t, "second", m.Intent)
	assert.Equal(t, os.Getpid(), m.PID)
}

// A probe finding the lock free leaves no file open that, closed as it is
// collected, would release the lock another T of the process took after.
func TestProbeThenLockSurvivesTheCollectOfTheProbe(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lck")
	func() {
		probe := New(p, "s1", fcntllock.New)
		m, err := probe.Probe()
		require.NoError(t, err)
		require.Zero(t, m.PID, "free")
	}()
	l := New(p, "s1", fcntllock.New)
	require.NoError(t, l.Lock(time.Second, "action"))
	defer func() { _ = l.UnLock() }()
	for i := 0; i < 3; i++ {
		runtime.GC()
	}
	time.Sleep(50 * time.Millisecond)
	assert.True(t, lockedByAnother(t, p), "the lock of the action is held still")
}
