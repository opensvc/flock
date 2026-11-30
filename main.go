package flock

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"time"

	"github.com/opensvc/locker"
)

type (
	// T wraps flock and dumps JSON data in the lock file
	// hinting about what holds the lock.
	T struct {
		locker.Locker
		Path      string
		sessionId string

		// lockP makes the Locker of Path: a new one replaces the one
		// UnLock closes.
		lockP func(string) locker.Locker
	}

	Meta struct {
		At        time.Time `json:"at"`
		PID       int       `json:"pid"`
		Intent    string    `json:"intent"`
		SessionID string    `json:"session_id"`
	}
)

var (
	truncate      = os.Truncate
	retryInterval = 500 * time.Millisecond
)

// New allocate a file lock struct from the Locker provider.
func New(p string, sessionId string, lockP func(string) locker.Locker) *T {
	return &T{
		Locker:    lockP(p),
		Path:      p,
		sessionId: sessionId,
		lockP:     lockP,
	}
}

// Lock acquires an exclusive file lock on the file and writes a JSON
// formatted structure hinting who holds the lock and with what
// intention.
func (t *T) Lock(timeout time.Duration, intent string) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err = t.LockContext(ctx, retryInterval)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return errors.New("lock timeout exceeded")
		}
		return
	}
	err = t.writeMeta(intent)
	return
}

// writeMeta writes the holder of the lock to the lock file, from its start:
// the file is kept from a lock to the next, and the position of a Locker
// locking it again is the end of the data of its previous lock.
func (t *T) writeMeta(intent string) error {
	// The data of a holder killed before its UnLock is still there: a
	// truncate failing leaves its end after the new data, which a reader
	// decoding the first JSON value does not read.
	_ = truncate(t.Path, 0)
	if _, err := t.Seek(0, io.SeekStart); err != nil {
		return err
	}
	m := Meta{
		At:        time.Now(),
		PID:       os.Getpid(),
		Intent:    intent,
		SessionID: t.sessionId,
	}
	enc := json.NewEncoder(t)
	return enc.Encode(m)
}

// Probe attempts to acquire a file lock. If successful, it releases the lock and returns an empty Meta.
// If the lock is already held by another process, it reads and returns the current lock metadata.
// Note: Reading the metadata may fail if the other process has not finished writing it.
func (t *T) Probe() (Meta, error) {
	err := t.TryLock()
	if err == nil {
		// lock acquired
		_ = t.UnLock()
		return Meta{}, nil
	}
	// lock conflict, read current lock meta
	return t.readMeta()
}

func (t *T) readMeta() (Meta, error) {
	var m Meta
	file, err := os.Open(t.Path)
	if err != nil {
		return m, err
	}
	defer func() { _ = file.Close() }()
	dec := json.NewDecoder(file)
	err = dec.Decode(&m)
	return m, err
}

// UnLock releases the file lock acquired by Lock, and empties the lock file of
// its holder.
//
// The lock file is kept, not removed: a lock is one of the file, not of its
// path, and a process opening the file before its removal would lock it once
// released, while another one creates a new file at the path and locks it,
// both holding the lock.
//
// The file of the Locker is closed, and a new Locker replaces it: a lock is
// one of the process on the file, released when any of its descriptors of the
// file closes, and the file of a Locker unlocked but left open, closed later
// as it is collected, would release the lock of another Locker of the process
// holding it.
func (t *T) UnLock() error {
	_ = truncate(t.Path, 0)
	err := t.Locker.UnLock()
	_ = t.Locker.Close()
	if t.lockP != nil {
		t.Locker = t.lockP(t.Path)
	}
	return err
}
