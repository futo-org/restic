package repository

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/restic/restic/internal/backend"
	"github.com/restic/restic/internal/backend/mem"
	"github.com/restic/restic/internal/debug"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
)

type backendWrapper func(r backend.Backend) (backend.Backend, error)

func openLockTestRepo(t *testing.T, wrapper backendWrapper) (*Repository, backend.Backend) {
	be := backend.Backend(mem.New())
	// initialize repo
	TestRepositoryWithBackend(t, be, 0, Options{})

	// reopen repository to allow injecting a backend wrapper
	if wrapper != nil {
		var err error
		be, err = wrapper(be)
		rtest.OK(t, err)
	}

	return TestOpenBackend(t, be), be
}

func checkedLockRepo(ctx context.Context, t *testing.T, repo *Repository, lockerInst *locker, retryLock time.Duration) (func(), context.Context) {
	unlock, wrappedCtx, err := lockerInst.Lock(ctx, repo, false, retryLock, func(msg string) {}, func(format string, args ...any) {})
	rtest.OK(t, err)
	rtest.OK(t, wrappedCtx.Err())
	return unlock, wrappedCtx
}

func TestLock(t *testing.T) {
	t.Parallel()
	repo, _ := openLockTestRepo(t, nil)

	unlock, wrappedCtx := checkedLockRepo(context.Background(), t, repo, lockerInst, 0)
	unlock()
	if wrappedCtx.Err() == nil {
		t.Fatal("unlock did not cancel context")
	}
}

func TestLockCancel(t *testing.T) {
	t.Parallel()
	repo, _ := openLockTestRepo(t, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lock, wrappedCtx := checkedLockRepo(ctx, t, repo, lockerInst, 0)
	cancel()
	if wrappedCtx.Err() == nil {
		t.Fatal("canceled parent context did not cancel context")
	}

	// Unlock should not crash
	lock()
}

func TestLockConflict(t *testing.T) {
	t.Parallel()
	repo, be := openLockTestRepo(t, nil)
	repo2 := TestOpenBackend(t, be)

	unlock, _, err := LockRepo(context.Background(), repo, true, 0, func(msg string) {}, func(format string, args ...any) {})
	rtest.OK(t, err)
	defer unlock()
	_, _, err = LockRepo(context.Background(), repo2, false, 0, func(msg string) {}, func(format string, args ...any) {})
	if err == nil {
		t.Fatal("second lock should have failed")
	}
	rtest.Assert(t, IsAlreadyLocked(err), "unexpected error %v", err)
}

type writeOnceBackend struct {
	backend.Backend
	written bool
}

func (b *writeOnceBackend) Save(ctx context.Context, h backend.Handle, rd backend.RewindReader) error {
	if b.written {
		return fmt.Errorf("fail after first write")
	}
	b.written = true
	return b.Backend.Save(ctx, h, rd)
}

func TestLockFailedRefresh(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		repo, _ := openLockTestRepo(t, func(r backend.Backend) (backend.Backend, error) {
			return &writeOnceBackend{Backend: r}, nil
		})

		// reduce locking intervals to be suitable for testing
		li := &locker{
			retrySleepStart:       lockerInst.retrySleepStart,
			retrySleepMax:         lockerInst.retrySleepMax,
			refreshInterval:       20 * time.Millisecond,
			refreshabilityTimeout: 100 * time.Millisecond,
		}
		unlock, wrappedCtx := checkedLockRepo(context.Background(), t, repo, li, 0)

		time.Sleep(time.Second)
		synctest.Wait()
		if wrappedCtx.Err() == nil {
			t.Fatal("failed lock refresh did not cause context cancellation")
		}
		// Unlock should not crash
		unlock()
	})
}

type loggingBackend struct {
	backend.Backend
	t *testing.T
}

func (b *loggingBackend) Save(ctx context.Context, h backend.Handle, rd backend.RewindReader) error {
	b.t.Logf("save %v @ %v", h, time.Now())
	err := b.Backend.Save(ctx, h, rd)
	b.t.Logf("save finished %v @ %v", h, time.Now())
	return err
}

func TestLockSuccessfulRefresh(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		repo, _ := openLockTestRepo(t, func(r backend.Backend) (backend.Backend, error) {
			return &loggingBackend{
				Backend: r,
				t:       t,
			}, nil
		})

		t.Logf("test for successful lock refresh %v", time.Now())
		// reduce locking intervals to be suitable for testing
		li := &locker{
			retrySleepStart:       lockerInst.retrySleepStart,
			retrySleepMax:         lockerInst.retrySleepMax,
			refreshInterval:       60 * time.Millisecond,
			refreshabilityTimeout: 500 * time.Millisecond,
		}
		unlock, wrappedCtx := checkedLockRepo(context.Background(), t, repo, li, 0)

		time.Sleep(2 * li.refreshabilityTimeout)
		synctest.Wait()
		if wrappedCtx.Err() != nil {
			// don't call t.Fatal to allow the lock to be properly cleaned up
			t.Error("lock refresh failed", time.Now())

			// Dump full stacktrace
			buf := make([]byte, 1024*1024)
			n := runtime.Stack(buf, true)
			buf = buf[:n]
			t.Log(string(buf))
		}
		// Unlock should not crash
		unlock()
	})
}

// stuckRefreshBackend never answers when a lock is created while locked is set,
// although it may store it.
type stuckRefreshBackend struct {
	backend.Backend
	stores bool
	locked bool
}

func (b *stuckRefreshBackend) Save(ctx context.Context, h backend.Handle, rd backend.RewindReader) error {
	refresh := h.Type == backend.LockFile && b.locked
	b.locked = b.locked || h.Type == backend.LockFile
	if !refresh {
		return b.Backend.Save(ctx, h, rd)
	}
	if b.stores {
		if err := b.Backend.Save(ctx, h, rd); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestUnlockDoesNotWaitForStuckRefresh(t *testing.T) {
	t.Parallel()
	for _, stores := range []bool{false, true} {
		t.Run(fmt.Sprintf("stores the lock %v", stores), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				repo, be := openLockTestRepo(t, func(r backend.Backend) (backend.Backend, error) {
					return &stuckRefreshBackend{Backend: r, stores: stores}, nil
				})

				var logged []string
				unlock, _, err := lockerInst.Lock(context.Background(), repo, false, 0, func(string) {}, func(format string, args ...any) {
					logged = append(logged, fmt.Sprintf(format, args...))
				})
				rtest.OK(t, err)

				// the next refresh is already due when the lock is released
				time.Sleep(2*lockerInst.refreshInterval + time.Second)
				start := time.Now()
				unlock()
				rtest.Equals(t, createCancelDelay, time.Since(start), "time to unlock")
				rtest.Equals(t, 0, len(logged), fmt.Sprintf("messages while unlocking: %q", logged))

				rtest.OK(t, be.List(context.Background(), backend.LockFile, func(fi backend.FileInfo) error {
					t.Errorf("lock %v was not removed", fi.Name)
					return nil
				}))
			})
		})
	}
}

type slowListBackend struct {
	backend.Backend
	delay time.Duration
}

func (b slowListBackend) List(ctx context.Context, t backend.FileType, fn func(backend.FileInfo) error) error {
	if err := cancelableDelay(ctx, b.delay); err != nil {
		return err
	}
	return b.Backend.List(ctx, t, fn)
}

func TestLockCancelledWhileItIsCreated(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		repo, be := openLockTestRepo(t, func(r backend.Backend) (backend.Backend, error) {
			stuck := &stuckRefreshBackend{Backend: r, stores: true, locked: true}
			return slowListBackend{Backend: stuck, delay: 2 * createCancelDelay}, nil
		})

		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _, err := LockRepo(ctx, repo, false, 0, func(string) {}, func(string, ...any) {})
		rtest.Assert(t, errors.Is(err, context.DeadlineExceeded), "unexpected error %v", err)

		rtest.OK(t, be.List(context.Background(), backend.LockFile, func(fi backend.FileInfo) error {
			t.Errorf("lock %v was not removed", fi.Name)
			return nil
		}))
	})
}

type slowBackend struct {
	backend.Backend
	m     sync.Mutex
	sleep time.Duration
}

func (b *slowBackend) Save(ctx context.Context, h backend.Handle, rd backend.RewindReader) error {
	b.m.Lock()
	sleep := b.sleep
	b.m.Unlock()
	time.Sleep(sleep)
	return b.Backend.Save(ctx, h, rd)
}

func TestLockSuccessfulStaleRefresh(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var sb *slowBackend
		repo, _ := openLockTestRepo(t, func(r backend.Backend) (backend.Backend, error) {
			sb = &slowBackend{Backend: r}
			return sb, nil
		})

		t.Logf("test for successful lock refresh %v", time.Now())
		// reduce locking intervals to be suitable for testing
		li := &locker{
			retrySleepStart:       lockerInst.retrySleepStart,
			retrySleepMax:         lockerInst.retrySleepMax,
			refreshInterval:       10 * time.Millisecond,
			refreshabilityTimeout: 50 * time.Millisecond,
		}

		unlock, wrappedCtx := checkedLockRepo(context.Background(), t, repo, li, 0)
		// delay lock refreshing long enough that the lock would expire
		sb.m.Lock()
		sb.sleep = li.refreshabilityTimeout + li.refreshInterval
		sb.m.Unlock()

		time.Sleep(li.refreshabilityTimeout)
		synctest.Wait()
		if wrappedCtx.Err() != nil {
			// don't call t.Fatal to allow the lock to be properly cleaned up
			t.Error("lock refresh failed", time.Now())
		}
		// reset slow backend
		sb.m.Lock()
		sb.sleep = 0
		sb.m.Unlock()
		debug.Log("normal lock period has expired")

		time.Sleep(3 * li.refreshabilityTimeout)
		synctest.Wait()
		if wrappedCtx.Err() != nil {
			// don't call t.Fatal to allow the lock to be properly cleaned up
			t.Error("lock refresh failed", time.Now())
		}

		// Unlock should not crash
		unlock()
	})
}

func TestLockWaitTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		repo, _ := openLockTestRepo(t, nil)

		elock, _, err := LockRepo(context.TODO(), repo, true, 0, func(msg string) {}, func(format string, args ...any) {})
		rtest.OK(t, err)
		defer elock()

		retryLock := 200 * time.Millisecond

		start := time.Now()
		_, _, err = LockRepo(context.TODO(), repo, false, retryLock, func(msg string) {}, func(format string, args ...any) {})
		duration := time.Since(start)

		rtest.Assert(t, err != nil,
			"create normal lock with exclusively locked repo didn't return an error")
		rtest.Assert(t, strings.Contains(err.Error(), "repository is already locked exclusively"),
			"create normal lock with exclusively locked repo didn't return the correct error")
		rtest.Assert(t, duration == retryLock,
			"create normal lock with exclusively locked repo didn't wait for the specified timeout: waited %v, want %v", duration, retryLock)
	})
}

func TestLockWaitCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		repo, _ := openLockTestRepo(t, nil)

		elock, _, err := LockRepo(context.TODO(), repo, true, 0, func(msg string) {}, func(format string, args ...any) {})
		rtest.OK(t, err)
		defer elock()

		retryLock := 200 * time.Millisecond
		cancelAfter := 40 * time.Millisecond

		start := time.Now()
		ctx, cancel := context.WithCancel(context.TODO())
		time.AfterFunc(cancelAfter, cancel)

		_, _, err = LockRepo(ctx, repo, false, retryLock, func(msg string) {}, func(format string, args ...any) {})
		duration := time.Since(start)

		rtest.Assert(t, err != nil,
			"create normal lock with exclusively locked repo didn't return an error")
		rtest.Assert(t, strings.Contains(err.Error(), "context canceled"),
			"create normal lock with exclusively locked repo didn't return the correct error")
		rtest.Assert(t, duration == cancelAfter,
			"create normal lock with exclusively locked repo didn't return in time, duration %v", duration)
	})
}

func TestLockWaitSuccess(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		repo, _ := openLockTestRepo(t, nil)

		elock, _, err := LockRepo(context.TODO(), repo, true, 0, func(msg string) {}, func(format string, args ...any) {})
		rtest.OK(t, err)

		retryLock := 200 * time.Millisecond
		unlockAfter := 40 * time.Millisecond

		time.AfterFunc(unlockAfter, func() {
			elock()
		})

		unlock, _, err := LockRepo(context.TODO(), repo, false, retryLock, func(msg string) {}, func(format string, args ...any) {})
		rtest.OK(t, err)
		unlock()
	})
}

func createFakeLock(repo *Repository, t time.Time, pid int) (restic.ID, error) {
	hostname, err := os.Hostname()
	if err != nil {
		return restic.ID{}, err
	}

	newLock := &Lock{Time: t, PID: pid, Hostname: hostname}
	return restic.SaveJSONUnpacked(context.TODO(), &internalRepository{repo}, restic.LockFile, newLock)
}

func lockExists(repo restic.Lister, t testing.TB, lockID restic.ID) bool {
	var exists bool
	rtest.OK(t, repo.List(context.TODO(), restic.LockFile, func(id restic.ID, size int64) error {
		if id == lockID {
			exists = true
		}
		return nil
	}))

	return exists
}

func removeLock(repo *Repository, id restic.ID) error {
	return (&internalRepository{repo}).RemoveUnpacked(context.TODO(), restic.LockFile, id)
}

func TestLockWithStaleLock(t *testing.T) {
	repo := TestRepository(t)

	id1, err := createFakeLock(repo, time.Now().Add(-time.Hour), os.Getpid())
	rtest.OK(t, err)

	id2, err := createFakeLock(repo, time.Now().Add(-time.Minute), os.Getpid())
	rtest.OK(t, err)

	id3, err := createFakeLock(repo, time.Now().Add(-time.Minute), os.Getpid()+500000)
	rtest.OK(t, err)

	processed, err := RemoveStaleLocks(context.TODO(), repo)
	rtest.OK(t, err)

	rtest.Assert(t, lockExists(repo, t, id1) == false,
		"stale lock still exists after RemoveStaleLocks was called")
	rtest.Assert(t, lockExists(repo, t, id2) == true,
		"non-stale lock was removed by RemoveStaleLocks")
	rtest.Assert(t, lockExists(repo, t, id3) == false,
		"stale lock still exists after RemoveStaleLocks was called")
	rtest.Assert(t, processed == 2,
		"number of locks removed does not match: expected %d, got %d",
		2, processed)

	rtest.OK(t, removeLock(repo, id2))
}

func TestRemoveAllLocks(t *testing.T) {
	repo := TestRepository(t)

	id1, err := createFakeLock(repo, time.Now().Add(-time.Hour), os.Getpid())
	rtest.OK(t, err)

	id2, err := createFakeLock(repo, time.Now().Add(-time.Minute), os.Getpid())
	rtest.OK(t, err)

	id3, err := createFakeLock(repo, time.Now().Add(-time.Minute), os.Getpid()+500000)
	rtest.OK(t, err)

	processed, err := RemoveAllLocks(context.TODO(), repo)
	rtest.OK(t, err)

	rtest.Assert(t, lockExists(repo, t, id1) == false,
		"lock still exists after RemoveAllLocks was called")
	rtest.Assert(t, lockExists(repo, t, id2) == false,
		"lock still exists after RemoveAllLocks was called")
	rtest.Assert(t, lockExists(repo, t, id3) == false,
		"lock still exists after RemoveAllLocks was called")
	rtest.Assert(t, processed == 3,
		"number of locks removed does not match: expected %d, got %d",
		3, processed)
}
