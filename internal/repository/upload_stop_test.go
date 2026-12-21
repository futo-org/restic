package repository

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/restic/restic/internal/backend"
	"github.com/restic/restic/internal/backend/cache"
	"github.com/restic/restic/internal/backend/mem"
	"github.com/restic/restic/internal/backend/retry"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
)

// heldPackBackend passes pack uploads to held once hold is set.
type heldPackBackend struct {
	backend.Backend
	hold    atomic.Bool
	held    func(ctx context.Context, h backend.Handle, rd backend.RewindReader) error
	started chan backend.Handle
	stored  chan backend.Handle

	permanent error
}

func (be *heldPackBackend) IsPermanentError(err error) bool {
	return be.permanent != nil && errors.Is(err, be.permanent) || be.Backend.IsPermanentError(err)
}

func (be *heldPackBackend) Save(ctx context.Context, h backend.Handle, rd backend.RewindReader) error {
	if h.Type != backend.PackFile {
		return be.Backend.Save(ctx, h, rd)
	}
	if be.hold.Load() {
		be.started <- h
		return be.held(ctx, h, rd)
	}
	err := be.Backend.Save(ctx, h, rd)
	be.stored <- h
	return err
}

func holdUntilCancelled(ctx context.Context, _ backend.Handle, _ backend.RewindReader) error {
	<-ctx.Done()
	return ctx.Err()
}

func newAbandonTest(t *testing.T, held func(ctx context.Context, h backend.Handle, rd backend.RewindReader) error) (*Repository, *heldPackBackend) {
	be := &heldPackBackend{
		Backend: mem.New(),
		held:    held,
		started: make(chan backend.Handle, 100),
		stored:  make(chan backend.Handle, 100),
	}
	retryBe := retry.New(be, 15*time.Minute, func(msg string, err error, _ time.Duration) {
		t.Errorf("an abandoned upload was reported to the user: %v: %v", msg, err)
	}, nil)
	repo, _ := TestRepositoryWithBackend(t, retryBe, 0, Options{PackSize: MinPackSize})
	return repo, be
}

// fullPackBlob returns data that fills a pack on its own.
func fullPackBlob(seed int) []byte {
	return rtest.Random(seed, MinPackSize)
}

func checkStoredBlobs(t *testing.T, be backend.Backend, want ...restic.BlobHandle) {
	t.Helper()
	repo := TestOpenBackend(t, be)
	rtest.OK(t, repo.LoadIndex(t.Context(), restic.NoopTerminalCounterFactory))

	indexed, packs := restic.NewBlobSet(), restic.NewIDSet()
	rtest.OK(t, repo.ListBlobs(t.Context(), func(blob restic.PackBlob) {
		indexed.Insert(blob.Handle())
		packs.Insert(blob.PackID())
	}))
	rtest.Equals(t, restic.NewBlobSet(want...), indexed, "blobs in the stored index")

	files := restic.NewIDSet()
	rtest.OK(t, repo.List(t.Context(), restic.PackFile, func(id restic.ID, _ int64) error {
		files.Insert(id)
		return nil
	}))
	rtest.Equals(t, packs, files, "stored packs")
}

func dataBlob(data []byte) restic.BlobHandle {
	return restic.BlobHandle{Type: restic.DataBlob, ID: restic.Hash(data)}
}

func TestAbandonUploads(t *testing.T) {
	repo, be := newAbandonTest(t, holdUntilCancelled)
	stored := [][]byte{fullPackBlob(1), fullPackBlob(2)}
	workers := int(repo.Connections())
	blocked := workers + 2

	saved := make(chan error, blocked)
	err := repo.WithBlobUploader(t.Context(), func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		for _, data := range stored {
			_, _, _, err := uploader.SaveBlob(ctx, restic.DataBlob, data, restic.ID{}, false)
			rtest.OK(t, err)
			<-be.stored
		}

		be.hold.Store(true)
		go func() {
			for range workers {
				<-be.started
			}
			repo.AbandonUploads()
		}()
		for i := range blocked {
			uploader.SaveBlobAsync(ctx, restic.DataBlob, fullPackBlob(10+i), restic.ID{}, false, func(_ restic.ID, _ bool, _ int, err error) {
				saved <- err
			})
		}
		_, _, _, err := uploader.SaveBlob(ctx, restic.TreeBlob, []byte("tree in an open pack"), restic.ID{}, false)
		rtest.OK(t, err)

		for range blocked {
			rtest.OK(t, <-saved)
		}
		return nil
	})
	rtest.Assert(t, errors.Is(err, restic.ErrStopped), "unexpected error %v", err)
	rtest.Equals(t, 0, len(be.started), "packs whose upload started after the uploads were abandoned")
	checkStoredBlobs(t, be.Backend, dataBlob(stored[0]), dataBlob(stored[1]))
}

func TestAbandonUploadsBeforeUploaderStarts(t *testing.T) {
	repo, be := newAbandonTest(t, holdUntilCancelled)
	repo.AbandonUploads()

	for _, fnErr := range []error{nil, fmt.Errorf("backup %w", restic.ErrStopped)} {
		err := repo.WithBlobUploader(t.Context(), func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
			_, _, _, err := uploader.SaveBlob(ctx, restic.DataBlob, fullPackBlob(1), restic.ID{}, true)
			rtest.OK(t, err)
			return fnErr
		})
		rtest.Assert(t, errors.Is(err, restic.ErrStopped), "unexpected error %v", err)
	}
	rtest.Equals(t, 0, len(be.stored), "stored packs")
	checkStoredBlobs(t, be.Backend)
}

func TestAbandonUploadsAfterLastUploadIsIgnored(t *testing.T) {
	repo, be := newAbandonTest(t, holdUntilCancelled)
	data := []byte("data")
	rtest.OK(t, repo.WithBlobUploader(t.Context(), func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		_, _, _, err := uploader.SaveBlob(ctx, restic.DataBlob, data, restic.ID{}, false)
		return err
	}))
	repo.AbandonUploads()

	_, err := repo.SaveUnpacked(t.Context(), restic.WriteableSnapshotFile, []byte("snapshot"))
	rtest.OK(t, err)
	checkStoredBlobs(t, be.Backend, dataBlob(data))
}

func TestAbandonUploadsToBackendIgnoringContext(t *testing.T) {
	repo, be := newAbandonTest(t, func(_ context.Context, _ backend.Handle, rd backend.RewindReader) error {
		deadline := time.Now().Add(time.Minute)
		for time.Now().Before(deadline) {
			if _, err := io.Copy(io.Discard, rd); err != nil {
				return err
			}
			if err := rd.Rewind(); err != nil {
				return err
			}
		}
		t.Error("the upload can still be read after it was abandoned")
		return nil
	})

	err := repo.WithBlobUploader(t.Context(), func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		be.hold.Store(true)
		_, _, _, err := uploader.SaveBlob(ctx, restic.DataBlob, fullPackBlob(1), restic.ID{}, false)
		rtest.OK(t, err)
		<-be.started
		repo.AbandonUploads()
		return nil
	})
	rtest.Assert(t, errors.Is(err, restic.ErrStopped), "unexpected error %v", err)
	checkStoredBlobs(t, be.Backend)
}

func TestUploadedPacksAreSeekable(t *testing.T) {
	repo, be := newAbandonTest(t, func(_ context.Context, _ backend.Handle, rd backend.RewindReader) error {
		seeker, ok := rd.(io.Seeker)
		rtest.Assert(t, ok, "unable to seek in %T", rd)
		size, err := seeker.Seek(0, io.SeekEnd)
		rtest.OK(t, err)
		rtest.Equals(t, rd.Length(), size)
		return nil
	})
	be.hold.Store(true)

	rtest.OK(t, repo.WithBlobUploader(t.Context(), func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		_, _, _, err := uploader.SaveBlob(ctx, restic.DataBlob, []byte("data"), restic.ID{}, false)
		return err
	}))
	rtest.Equals(t, 1, len(be.started), "uploaded packs")
}

// The backend can store a pack although its upload was cancelled, and the cache
// then reads the pack again.
func TestAbandonUploadsKeepsPackThatWasStored(t *testing.T) {
	var be *heldPackBackend
	stored := make(chan struct{})
	repo, be := newAbandonTest(t, func(ctx context.Context, h backend.Handle, rd backend.RewindReader) error {
		err := be.Backend.Save(context.WithoutCancel(ctx), h, rd)
		close(stored)
		<-ctx.Done()
		return err
	})
	repo.UseCache(cache.TestNewCache(t), t.Logf)
	tree := []byte("tree in an open pack")

	err := repo.WithBlobUploader(t.Context(), func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		_, _, _, err := uploader.SaveBlob(ctx, restic.TreeBlob, tree, restic.ID{}, false)
		rtest.OK(t, err)

		be.hold.Store(true)
		go func() {
			<-stored
			repo.AbandonUploads()
		}()
		rtest.OK(t, uploader.(*blobSaverRepo).FlushTreePacks(ctx))
		return nil
	})
	rtest.Assert(t, errors.Is(err, restic.ErrStopped), "unexpected error %v", err)
	checkStoredBlobs(t, be.Backend, restic.BlobHandle{Type: restic.TreeBlob, ID: restic.Hash(tree)})
}

func TestAbandonUploadsReportsPermanentError(t *testing.T) {
	errUpload := errors.New("injected upload error")
	for _, test := range []struct {
		name      string
		permanent error
		err       error
	}{
		{name: "recognized by the backend", permanent: errUpload, err: errUpload},
		{name: "marked by the backend", err: backoff.Permanent(errUpload)},
	} {
		t.Run(test.name, func(t *testing.T) {
			repo, be := newAbandonTest(t, func(ctx context.Context, _ backend.Handle, _ backend.RewindReader) error {
				<-ctx.Done()
				return test.err
			})
			be.permanent = test.permanent

			err := repo.WithBlobUploader(t.Context(), func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
				be.hold.Store(true)
				_, _, _, err := uploader.SaveBlob(ctx, restic.DataBlob, fullPackBlob(1), restic.ID{}, false)
				rtest.OK(t, err)
				<-be.started
				repo.AbandonUploads()
				return nil
			})
			rtest.Assert(t, errors.Is(err, errUpload), "unexpected error %v", err)
			checkStoredBlobs(t, be.Backend)
		})
	}
}

func TestAbandonUploadsEndsFlushTreePacks(t *testing.T) {
	for _, test := range []struct {
		name string
		tree []byte
	}{
		{name: "open tree pack", tree: []byte("tree in an open pack")},
		{name: "queued tree pack", tree: fullPackBlob(1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			repo, be := newAbandonTest(t, holdUntilCancelled)
			err := repo.WithBlobUploader(t.Context(), func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
				be.hold.Store(true)
				_, _, _, err := uploader.SaveBlob(ctx, restic.TreeBlob, test.tree, restic.ID{}, false)
				rtest.OK(t, err)

				flushed := make(chan error, 1)
				go func() { flushed <- uploader.(*blobSaverRepo).FlushTreePacks(ctx) }()
				<-be.started
				repo.AbandonUploads()

				err = <-flushed
				rtest.Assert(t, errors.Is(err, errUploadAbandoned), "FlushTreePacks returned %v", err)
				rtest.Assert(t, errors.Is(err, restic.ErrStopped), "%v does not pass for a stop", err)
				return nil
			})
			rtest.Assert(t, errors.Is(err, restic.ErrStopped), "unexpected error %v", err)
			checkStoredBlobs(t, be.Backend)
		})
	}
}

func TestCancelledContextPrecedesAbandonedUploads(t *testing.T) {
	checkCancelled := func(t *testing.T, err error) {
		t.Helper()
		rtest.Assert(t, errors.Is(err, context.Canceled), "unexpected error %v", err)
		rtest.Assert(t, !errors.Is(err, errUploadAbandoned) && !errors.Is(err, restic.ErrStopped), "the cancellation is hidden by %v", err)
	}

	for _, uploading := range []bool{false, true} {
		t.Run(fmt.Sprintf("uploading %v", uploading), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			bothDone := make(chan struct{})
			repo, be := newAbandonTest(t, func(ctx context.Context, _ backend.Handle, _ backend.RewindReader) error {
				<-bothDone
				return ctx.Err()
			})
			cancelBoth := func() {
				cancel()
				repo.AbandonUploads()
				close(bothDone)
			}

			err := repo.WithBlobUploader(ctx, func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
				be.hold.Store(true)
				_, _, _, err := uploader.SaveBlob(ctx, restic.TreeBlob, []byte("tree in an open pack"), restic.ID{}, false)
				rtest.OK(t, err)

				if uploading {
					go func() {
						<-be.started
						cancelBoth()
					}()
				} else {
					cancelBoth()
				}
				err = uploader.(*blobSaverRepo).FlushTreePacks(ctx)
				checkCancelled(t, err)
				return err
			})
			checkCancelled(t, err)
			rtest.Equals(t, 0, len(be.started), "uploads started after the cancellation")
			checkStoredBlobs(t, be.Backend)
		})
	}
}

func TestAbandonUploadsClosesTempFiles(t *testing.T) {
	repo, be := newAbandonTest(t, holdUntilCancelled)

	var packers []*packer
	openPacker := func(pm *packerManager, seed int) *packer {
		p, err := pm.newPacker()
		rtest.OK(t, err)
		// two of these are too large to be merged
		data := rtest.Random(seed, MinPackSize*3/4)
		_, err = p.Add(pm.tpe, restic.Hash(data), data, 0)
		rtest.OK(t, err)
		packers = append(packers, p)
		return p
	}

	err := repo.WithBlobUploader(t.Context(), func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		be.hold.Store(true)
		rtest.OK(t, repo.uploader.QueuePacker(ctx, restic.DataBlob, openPacker(repo.dataPM, 1)))
		repo.dataPM.packers[0] = openPacker(repo.dataPM, 2)
		for i := range repo.treePM.packers {
			repo.treePM.packers[i] = openPacker(repo.treePM, 3+i)
		}

		flushed := make(chan error, 1)
		go func() { flushed <- uploader.(*blobSaverRepo).FlushTreePacks(ctx) }()
		for range 2 {
			<-be.started
		}
		repo.AbandonUploads()
		err := <-flushed
		rtest.Assert(t, errors.Is(err, errUploadAbandoned), "FlushTreePacks returned %v", err)
		return nil
	})
	rtest.Assert(t, errors.Is(err, restic.ErrStopped), "unexpected error %v", err)

	rtest.Equals(t, 4, len(packers))
	for i, p := range packers {
		err := p.tmpfile.Close()
		rtest.Assert(t, errors.Is(err, os.ErrClosed), "the temporary file of pack %d was left open: %v", i, err)
	}
}
