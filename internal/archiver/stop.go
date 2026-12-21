package archiver

import (
	"context"
	"sync"

	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/restic"
	"golang.org/x/sync/errgroup"
)

var errStopRequested = errors.New("stop requested")

func stopRequested(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), errStopRequested)
}

func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, errStopRequested)
}

type workerGroup interface {
	Go(fn func() error)
}

// archiverGroup remembers the first error of its goroutines that is not a
// cancellation. Once the archiver is stopped, its goroutines end with
// context.Canceled, which must not hide a failure that happens meanwhile.
type archiverGroup struct {
	*errgroup.Group

	mu      sync.Mutex
	failure error
}

func (g *archiverGroup) Go(fn func() error) {
	g.Group.Go(func() error {
		err := fn()
		if err != nil && !isCancellation(err) {
			g.mu.Lock()
			if g.failure == nil {
				g.failure = err
			}
			g.mu.Unlock()
		}
		return err
	})
}

func (g *archiverGroup) firstFailure() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failure
}

// stopSafeUploader saves blobs with a context of its own instead of the one of
// the archiver: stopping the archiver must neither fail the uploader, which
// still has to store the blobs saved so far, nor drop the blobs of files that
// were already read. Any other end of the archiver cancels the saves.
type stopSafeUploader struct {
	uploader restic.BlobSaverAsync
	ctx      context.Context
	inFlight sync.WaitGroup
}

func newStopSafeUploader(ctx, archiverCtx context.Context, uploader restic.BlobSaverAsync) *stopSafeUploader {
	saveCtx, cancelSaves := context.WithCancel(ctx)
	context.AfterFunc(archiverCtx, func() {
		if !stopRequested(archiverCtx) {
			cancelSaves()
		}
	})
	return &stopSafeUploader{uploader: uploader, ctx: saveCtx}
}

func (u *stopSafeUploader) SaveBlobAsync(_ context.Context, t restic.BlobType, buf []byte, id restic.ID, storeDuplicate bool, cb func(newID restic.ID, known bool, sizeInRepo int, err error)) {
	u.inFlight.Add(1)
	u.uploader.SaveBlobAsync(u.ctx, t, buf, id, storeDuplicate, func(newID restic.ID, known bool, sizeInRepo int, err error) {
		defer u.inFlight.Done()
		cb(newID, known, sizeInRepo, err)
	})
}

// wait returns once the callbacks of all blobs passed to SaveBlobAsync have
// returned. No blob may be passed to SaveBlobAsync while wait runs.
func (u *stopSafeUploader) wait() {
	u.inFlight.Wait()
}

// watchStop cancels the archiver with errStopRequested once stop is closed.
func watchStop(ctx context.Context, stop <-chan struct{}, cancel context.CancelCauseFunc) {
	if isClosed(stop) {
		cancel(errStopRequested)
		return
	}
	go func() {
		select {
		case <-stop:
			cancel(errStopRequested)
		case <-ctx.Done():
		}
	}()
}

func isClosed(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// keepProgress waits for the blobs the stopped archiver already passed to the
// uploader and records the files they complete in the resume journal.
func (arch *Archiver) keepProgress(saver *stopSafeUploader) error {
	saver.wait()
	if arch.Resume != nil {
		arch.Resume.keepFiles()
	}
	return restic.ErrStopped
}
