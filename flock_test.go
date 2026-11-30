package flock

import (
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/opensvc/locker"
	mockLocker "github.com/opensvc/locker/mock_locker"
	"github.com/stretchr/testify/assert"
)

func setup(t *testing.T) (prov func(string) locker.Locker, lck *mockLocker.MockLocker) {
	ctrl := gomock.NewController(t)
	lck = mockLocker.NewMockLocker(ctrl)
	prov = func(string) locker.Locker {
		return lck
	}
	return
}

func TestLock(t *testing.T) {
	t.Run("Ensure write data to lock file when lock succeed", func(t *testing.T) {
		prov, mockLck := setup(t)
		lck := New("foo.lck", "session1", prov)
		var b []byte
		mockLck.EXPECT().LockContext(gomock.Any(), 500*time.Millisecond).Return(nil)
		mockLck.EXPECT().Seek(int64(0), io.SeekStart).Return(int64(0), nil)
		mockLck.EXPECT().
			Write(gomock.AssignableToTypeOf(b)).
			Do(func(arg []byte) {
				b = arg
			}).
			Return(0, nil)

		err := lck.Lock(100*time.Millisecond, "intent1")
		assert.Equal(t, nil, err)

		found := Meta{}
		if err := json.Unmarshal(b, &found); err != nil {
			t.Fatalf("expected written data : %+v\n", b)
		}
		assert.Equal(t, "intent1", found.Intent)
		assert.Equal(t, "session1", found.SessionID)
	})

	t.Run("Ensure return error if lock fail", func(t *testing.T) {
		prov, mockLck := setup(t)

		mockLck.EXPECT().LockContext(gomock.Any(), gomock.Any()).Return(errors.New("can't lock"))

		err := New("foo.lck", "sessionId2", prov).Lock(100*time.Millisecond, "intent1")
		assert.Equal(t, errors.New("can't lock"), err)
	})
}

func TestUnLock(t *testing.T) {
	t.Run("Ensure unlock succeed, closes the locker and makes a new one", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		first := mockLocker.NewMockLocker(ctrl)
		second := mockLocker.NewMockLocker(ctrl)
		lockers := []locker.Locker{first, second}
		prov := func(string) locker.Locker {
			l := lockers[0]
			lockers = lockers[1:]
			return l
		}
		l := New("foo.lck", "sessionX", prov)

		gomock.InOrder(
			first.EXPECT().UnLock().Return(nil),
			first.EXPECT().Close().Return(nil),
		)
		err := l.UnLock()
		assert.Equal(t, nil, err)
		assert.Equal(t, locker.Locker(second), l.Locker, "a new locker replaces the closed one")
	})

	t.Run("Ensure unlock returns the error of the release", func(t *testing.T) {
		prov, mockLck := setup(t)
		l := New("foo.lck", "sessionX", prov)
		mockLck.EXPECT().UnLock().Return(errors.New("can't unlock"))
		mockLck.EXPECT().Close().Return(nil)
		assert.Equal(t, errors.New("can't unlock"), l.UnLock())
	})
}
