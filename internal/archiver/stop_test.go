package archiver

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/restic/restic/internal/backend"
	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/fs"
	"github.com/restic/restic/internal/repository"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
)

func (e *interruptTest) stop(repo *repository.Repository, parent *data.Snapshot, hook func(run *interruptRun, name string, stop func())) *interruptRun {
	journal := e.openJournal(repo)
	run := &interruptRun{t: e.t, ctx: e.ctx, repo: repo, journal: journal, completed: make(map[string]bool)}

	stopCh := make(chan struct{})
	var once sync.Once
	stop := func() {
		once.Do(func() { close(stopCh) })
	}
	testFS := newInterruptFS(func(name string, _ bool) error {
		hook(run, name, stop)
		return nil
	})
	run.arch = e.archiver(repo, testFS, journal)
	run.arch.CompleteItem = run.completeItem

	_, _, _, err := run.arch.Snapshot(e.ctx, e.targets, SnapshotOptions{Time: time.Now(), ParentSnapshot: parent, Stop: stopCh})
	rtest.Assert(e.t, errors.Is(err, restic.ErrStopped), "stopped backup returned %v", err)
	rtest.OK(e.t, journal.Close())
	return run
}

func (r *interruptRun) isCompleted(name string) bool {
	r.m.Lock()
	defer r.m.Unlock()
	return r.completed["/"+name]
}

func TestStopKeepsProgress(t *testing.T) {
	for _, walk := range []uint{1, 8} {
		t.Run(fmt.Sprintf("walk-%d", walk), func(t *testing.T) {
			e := newInterruptTest(t, interruptNestedTree(), walk)

			run := e.stop(e.repo, nil, func(run *interruptRun, name string, stop func()) {
				if name != "c/x0" {
					return
				}
				finished := run.dirsFinished("/a", "/b/sub", "/b", "/c/c1")
				_ = run.waitUntil("everything but c is finished", func() bool {
					return run.isCompleted("0top") && finished()
				})
				stop()
			})

			repo := e.reopen()
			rtest.Equals(t, 0, len(e.unindexedBlobs(repo)), "blobs missing from the index")

			completed := 0
			for name, content := range e.files() {
				if run.isCompleted(name) {
					completed++
					rtest.Assert(t, blobStored(repo, content), "data of %v saved before the stop is not indexed", name)
				}
			}
			rtest.Assert(t, completed >= 11, "only %d files were saved before the stop", completed)

			journal := e.openJournal(repo)
			stats := journal.Stats()
			rtest.Equals(t, 4, stats.Dirs, "directories in the journal")
			rtest.Assert(t, stats.Files >= 1, "the files of unfinished directories are missing from the journal")

			sn, summary, testFS := e.resume(repo, journal, nil)
			e.checkReads(testFS, func(name string) bool {
				return !run.isCompleted(name)
			})
			e.checkResumed(summary, run.isCompleted)
			e.checkSnapshot(sn, summary, nil)
		})
	}
}

func TestStopBeforeStart(t *testing.T) {
	e := newInterruptTest(t, interruptNestedTree(), 1)

	journal := e.openJournal(e.repo)
	stop := make(chan struct{})
	close(stop)
	arch := e.archiver(e.repo, newInterruptFS(nil), journal)
	_, _, _, err := arch.Snapshot(e.ctx, e.targets, SnapshotOptions{Time: time.Now(), Stop: stop})
	rtest.Assert(t, errors.Is(err, restic.ErrStopped), "stopped backup returned %v", err)
	rtest.OK(t, journal.Close())

	repo := e.reopen()
	rtest.Equals(t, 0, len(e.unindexedBlobs(repo)), "blobs missing from the index")

	sn, summary, testFS := e.resume(repo, e.openJournal(repo), nil)
	e.checkReads(testFS, everyFile)
	e.checkResumed(summary, func(string) bool { return false })
	e.checkSnapshot(sn, summary, nil)
}

func TestStopAfterSnapshotIsIgnored(t *testing.T) {
	e := newInterruptTest(t, interruptNestedTree(), 1)

	stop := make(chan struct{})
	arch := e.archiver(e.repo, newInterruptFS(nil), nil)
	sn, _, summary, err := arch.Snapshot(e.ctx, e.targets, SnapshotOptions{Time: time.Now(), Stop: stop})
	rtest.OK(t, err)
	close(stop)
	e.checkSnapshot(sn, summary, nil)
}

func newBlockedPacksTest(t *testing.T) (*interruptTest, *blockPacksBackend) {
	e := newInterruptTest(t, TestDir{
		"a": interruptDir(10, "a0", "a1"),
		"b": interruptDir(20, "b0", "b1"),
		"c": interruptDir(30, "c0", "c1"),
	}, 1)
	be := &blockPacksBackend{Backend: e.be, started: make(chan struct{}, 1), release: make(chan struct{})}
	e.be = be
	e.repo = e.reopen()
	e.seed(e.repo, everyFile)
	return e, be
}

// checkStopped resumes a stopped backup whose data is all stored, but of whose
// trees the stop dropped all but the given number.
func (e *interruptTest) checkStopped(run *interruptRun, trees int) {
	e.t.Helper()
	repo := e.reopen()
	journal := e.openJournal(repo)
	rtest.Equals(e.t, trees, journal.Stats().Dirs, "stored trees")

	sn, summary, testFS := e.resume(repo, journal, nil)
	e.checkReads(testFS, func(name string) bool { return !run.isCompleted(name) })
	e.checkResumed(summary, run.isCompleted)
	e.checkSnapshot(sn, summary, nil)
}

func TestStopDuringTickKeepsFilesOfUnstoredTrees(t *testing.T) {
	e, be := newBlockedPacksTest(t)

	tickDone := make(chan error, 1)
	run := e.stop(e.repo, nil, func(run *interruptRun, name string, stop func()) {
		switch name {
		case "b/b1":
			_ = run.waitUntil("a is finished and b0 is pending", func() bool {
				return run.dirsFinished("/a")() && run.pending("/b")["b0"]
			})
			be.armed.Store(true)
			go func() { tickDone <- run.arch.persistProgress(run.ctx) }()
			<-be.started
		case "c/c0":
			_ = run.waitUntil("b is finished", run.dirsFinished("/b"))
			stop()
			e.repo.AbandonUploads()
			if err := <-tickDone; !errors.Is(err, restic.ErrStopped) {
				t.Errorf("the abandoned tick returned %v", err)
			}
		}
	})

	be.armed.Store(false)
	for _, name := range []string{"a/a0", "a/a1", "b/b0", "b/b1"} {
		rtest.Assert(t, run.isCompleted(name), "%v was not finished before the stop", name)
	}
	e.checkStopped(run, 0)
}

func TestStopWhileTickIsStuck(t *testing.T) {
	for _, abandonedBy := range []string{"c/c0", "c/c1"} {
		t.Run(path.Base(abandonedBy), func(t *testing.T) {
			e, be := newBlockedPacksTest(t)
			be.armed.Store(true)
			// usually long enough to finish a and b before the first tick
			e.tick = 100 * time.Millisecond

			run := e.stop(e.repo, nil, func(run *interruptRun, name string, stop func()) {
				switch name {
				case "c/c0":
					_ = run.waitUntil("a and b are finished", run.dirsFinished("/a", "/b"))
					<-be.started
				case "c/c1":
					_ = run.waitUntil("c0 is finished", func() bool { return run.isCompleted("c/c0") })
					stop()
				}
				if name == abandonedBy {
					e.repo.AbandonUploads()
				}
			})

			be.armed.Store(false)
			e.tick = 0
			e.checkStopped(run, 0)
		})
	}
}

func TestStopAfterRootTreeWasSaved(t *testing.T) {
	e, be := newBlockedPacksTest(t)
	be.armed.Store(true)

	var once sync.Once
	run := e.stop(e.repo, nil, func(_ *interruptRun, _ string, stop func()) {
		once.Do(func() {
			go func() {
				<-be.started
				stop()
				e.repo.AbandonUploads()
			}()
		})
	})

	be.armed.Store(false)
	for name := range e.files() {
		rtest.Assert(t, run.isCompleted(name), "%v was not finished before the stop", name)
	}
	rtest.Equals(t, 0, len(e.fileIDs(e.repo, restic.SnapshotFile)), "snapshots")
	e.checkStopped(run, 0)
}

// cancelledUploadBackend fails one pack upload like a backend that cancels a
// context of its own, which must not pass for a stop.
type cancelledUploadBackend struct {
	backend.Backend
	armed  atomic.Bool
	failed chan struct{}
}

func (b *cancelledUploadBackend) Save(ctx context.Context, h backend.Handle, rd backend.RewindReader) error {
	if h.Type == backend.PackFile && b.armed.CompareAndSwap(true, false) {
		defer close(b.failed)
		return fmt.Errorf("unable to upload a part: %w", context.Canceled)
	}
	return b.Backend.Save(ctx, h, rd)
}

func TestFailedTickEndsBackup(t *testing.T) {
	e := newInterruptTest(t, TestDir{
		"a": interruptDir(10, "a0"),
		"b": interruptDir(20, "b0"),
	}, 1)
	be := &cancelledUploadBackend{Backend: e.be, failed: make(chan struct{})}
	e.be = be
	e.repo = e.reopen()
	e.seed(e.repo, everyFile)
	be.armed.Store(true)
	e.tick = time.Millisecond

	e.interrupt(e.repo, nil, func(_ *interruptRun, name string) error {
		if name == "b/b0" {
			<-be.failed
		}
		return nil
	})
	rtest.Equals(t, 0, len(e.fileIDs(e.repo, restic.SnapshotFile)), "snapshots")
}

type sharedTreeRepo struct {
	*repository.Repository
}

func (r sharedTreeRepo) WithBlobUploader(ctx context.Context, fn func(ctx context.Context, uploader restic.BlobSaverWithAsync) error) error {
	return r.Repository.WithBlobUploader(ctx, func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		return fn(ctx, &sharedTreeUploader{BlobSaverWithAsync: uploader})
	})
}

// sharedTreeUploader handles the first tree as if another directory was just
// saving the same one, and the stop dropped it before it got into a pack.
type sharedTreeUploader struct {
	restic.BlobSaverWithAsync
	seen atomic.Bool
}

func (u *sharedTreeUploader) SaveBlobAsync(ctx context.Context, t restic.BlobType, buf []byte, id restic.ID, storeDuplicate bool, cb func(newID restic.ID, known bool, sizeInRepo int, err error)) {
	if t == restic.TreeBlob && u.seen.CompareAndSwap(false, true) {
		cb(restic.Hash(buf), true, 0, nil)
		return
	}
	u.BlobSaverWithAsync.SaveBlobAsync(ctx, t, buf, id, storeDuplicate, cb)
}

func (u *sharedTreeUploader) FlushTreePacks(ctx context.Context) error {
	return u.BlobSaverWithAsync.(treePackFlusher).FlushTreePacks(ctx)
}

func TestStopKeepsFilesOfSharedTree(t *testing.T) {
	e := newInterruptTest(t, TestDir{
		"a": interruptDir(10, "a0", "a1"),
		"b": interruptDir(20, "b0"),
		"c": interruptDir(30, "c0"),
	}, 1)
	e.seed(e.repo, everyFile)
	journal := e.openJournal(e.repo)

	stop := make(chan struct{})
	run := &interruptRun{t: t, ctx: e.ctx, repo: e.repo, journal: journal, completed: make(map[string]bool)}
	run.arch = e.archiver(e.repo, newInterruptFS(func(name string, _ bool) error {
		switch name {
		case "b/b0":
			_ = run.waitUntil("a is finished", run.dirsFinished("/a"))
		case "c/c0":
			_ = run.waitUntil("b is finished", run.dirsFinished("/b"))
			if err := run.arch.persistProgress(run.ctx); err != nil {
				t.Errorf("the tick returned %v", err)
			}
			if len(journal.held) != 1 {
				t.Errorf("%d records held after a tick that stored one of two trees", len(journal.held))
			}
			close(stop)
		}
		return nil
	}), journal)
	run.arch.Repo = sharedTreeRepo{e.repo}
	run.arch.CompleteItem = run.completeItem

	_, _, _, err := run.arch.Snapshot(e.ctx, e.targets, SnapshotOptions{Time: time.Now(), Stop: stop})
	rtest.Assert(t, errors.Is(err, restic.ErrStopped), "stopped backup returned %v", err)
	rtest.OK(t, journal.Close())
	e.checkStopped(run, 1)
}

type heldBlobRepo struct {
	*repository.Repository
	uploader *heldBlobUploader
}

func (r *heldBlobRepo) WithBlobUploader(ctx context.Context, fn func(ctx context.Context, uploader restic.BlobSaverWithAsync) error) error {
	return r.Repository.WithBlobUploader(ctx, func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		r.uploader.BlobSaverWithAsync = uploader
		return fn(ctx, r.uploader)
	})
}

// heldBlobUploader passes one blob on only after the backup was stopped and
// ctx was cancelled. The context of the uploader is never cancelled by a stop,
// so a short timeout ends the wait for it.
type heldBlobUploader struct {
	restic.BlobSaverWithAsync
	hold    restic.ID
	held    chan struct{}
	release <-chan struct{}
}

func (u *heldBlobUploader) SaveBlobAsync(ctx context.Context, t restic.BlobType, buf []byte, id restic.ID, storeDuplicate bool, cb func(newID restic.ID, known bool, sizeInRepo int, err error)) {
	if restic.Hash(buf) != u.hold {
		u.BlobSaverWithAsync.SaveBlobAsync(ctx, t, buf, id, storeDuplicate, cb)
		return
	}
	close(u.held)
	go func() {
		<-u.release
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
		u.BlobSaverWithAsync.SaveBlobAsync(ctx, t, buf, id, storeDuplicate, cb)
	}()
}

type closeNotifyFS struct {
	fs.FS
	closed func(name string)
}

func (m closeNotifyFS) OpenFile(name string, flag int, metadataOnly bool) (fs.File, error) {
	f, err := m.FS.OpenFile(name, flag, metadataOnly)
	if err != nil {
		return f, err
	}
	return closeNotifyFile{File: f, name: filepath.ToSlash(name), closed: m.closed}, nil
}

type closeNotifyFile struct {
	fs.File
	name   string
	closed func(name string)
}

func (f closeNotifyFile) Close() error {
	err := f.File.Close()
	f.closed(f.name)
	return err
}

func TestStopWaitsForBlobsBeingSaved(t *testing.T) {
	src := TestDir{
		"a": TestFile{Content: string(rtest.Random(1, 1000))},
		"b": TestFile{Content: string(rtest.Random(2, 1000))},
	}
	e := newInterruptTest(t, src, 1)
	journal := e.openJournal(e.repo)

	stop := make(chan struct{})
	aRead := make(chan struct{})
	uploader := &heldBlobUploader{hold: restic.Hash([]byte(e.files()["a"])), held: make(chan struct{}), release: stop}
	testFS := closeNotifyFS{
		FS: newInterruptFS(func(name string, _ bool) error {
			if name == "b" {
				<-uploader.held
				<-aRead
				close(stop)
			}
			return nil
		}),
		closed: func(name string) {
			if name == "a" {
				close(aRead)
			}
		},
	}
	run := &interruptRun{t: t, completed: make(map[string]bool)}
	arch := e.archiver(e.repo, testFS, journal)
	arch.Repo = &heldBlobRepo{Repository: e.repo, uploader: uploader}
	arch.CompleteItem = run.completeItem

	_, _, _, err := arch.Snapshot(e.ctx, e.targets, SnapshotOptions{Time: time.Now(), Stop: stop})
	rtest.Assert(t, errors.Is(err, restic.ErrStopped), "stopped backup returned %v", err)
	rtest.OK(t, journal.Close())
	rtest.Assert(t, run.isCompleted("a"), "the file whose blob was being saved is not complete")

	repo := e.reopen()
	journal = e.openJournal(repo)
	completed := 1
	if run.isCompleted("b") {
		completed++
	}
	rtest.Equals(t, ResumeStats{Files: completed}, journal.Stats())

	sn, summary, resumeFS := e.resume(repo, journal, nil)
	e.checkReads(resumeFS, func(name string) bool { return !run.isCompleted(name) })
	e.checkResumed(summary, run.isCompleted)
	e.checkSnapshot(sn, summary, nil)
}

func newStopFailureTest(t *testing.T) {
	tempdir := rtest.TempDir(t)
	src := TestDir{}
	for i := range 4 {
		src[fmt.Sprintf("f%d", i)] = TestFile{Content: string(rtest.Random(i, 1000+i))}
	}
	TestCreateFiles(t, tempdir, src)
	t.Chdir(tempdir)
}

// failAfterStop closes stop and gives the archiver time to end its goroutines
// with context.Canceled before err is returned.
func failAfterStop(stop chan struct{}, err error) error {
	close(stop)
	time.Sleep(50 * time.Millisecond)
	return err
}

func TestStopReportsFailureWhileStopping(t *testing.T) {
	newStopFailureTest(t)
	errFS := errors.New("injected fs error")

	stop := make(chan struct{})
	var once sync.Once
	testFS := &closeHookFS{
		FS: fs.NewLocal(),
		open: func(name string) error {
			if filepath.Base(name) != "f1" {
				return nil
			}
			var err error
			once.Do(func() { err = failAfterStop(stop, errFS) })
			return err
		},
		close: func() {},
	}
	arch := New(repository.TestRepository(t), testFS, Options{})

	_, _, _, err := arch.Snapshot(t.Context(), []string{"."}, SnapshotOptions{Time: time.Now(), Stop: stop})
	rtest.Assert(t, errors.Is(err, errFS), "Snapshot returned %v, want %v", err, errFS)
}

type failingFlushRepo struct {
	*repository.Repository
	flush func() error
}

func (r *failingFlushRepo) WithBlobUploader(ctx context.Context, fn func(ctx context.Context, uploader restic.BlobSaverWithAsync) error) error {
	return r.Repository.WithBlobUploader(ctx, func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		return fn(ctx, &failingFlushUploader{BlobSaverWithAsync: uploader, flush: r.flush})
	})
}

type failingFlushUploader struct {
	restic.BlobSaverWithAsync
	flush func() error
}

func (u *failingFlushUploader) FlushTreePacks(context.Context) error {
	return u.flush()
}

func TestStopReportsCheckpointFailure(t *testing.T) {
	newStopFailureTest(t)
	errFlush := errors.New("injected tree pack flush error")

	stop := make(chan struct{})
	flushed := make(chan struct{})
	var once sync.Once
	testFS := &closeHookFS{
		FS: fs.NewLocal(),
		open: func(name string) error {
			if filepath.Base(name) == "f2" {
				<-flushed
			}
			return nil
		},
		close: func() {},
	}
	base := repository.TestRepository(t)
	repo := &failingFlushRepo{Repository: base, flush: func() error {
		err := errFlush
		once.Do(func() {
			defer close(flushed)
			err = failAfterStop(stop, errFlush)
		})
		return err
	}}
	journal := OpenResumeJournal(rtest.TempDir(t), "checkpoint", base.Key(), base)
	rtest.Assert(t, journal != nil, "unable to open the resume journal")
	defer func() { rtest.OK(t, journal.Close()) }()

	arch := New(repo, testFS, Options{ResumeInterval: time.Millisecond})
	arch.Resume = journal

	_, _, _, err := arch.Snapshot(t.Context(), []string{"."}, SnapshotOptions{Time: time.Now(), Stop: stop})
	rtest.Assert(t, errors.Is(err, errFlush), "Snapshot returned %v, want %v", err, errFlush)
}

type stopOnTreeLoadRepo struct {
	*repository.Repository
	loads atomic.Int32
	at    int32
	stop  chan struct{}
}

func (r *stopOnTreeLoadRepo) LoadBlob(ctx context.Context, h restic.BlobHandle, buf []byte) ([]byte, error) {
	if h.Type == restic.TreeBlob && r.loads.Add(1) == r.at {
		close(r.stop)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return r.Repository.LoadBlob(ctx, h, buf)
}

func TestStopDuringParentTreeLoad(t *testing.T) {
	for _, test := range []struct {
		name string
		load int32
	}{
		{name: "snapshot tree", load: 1},
		{name: "subtree", load: 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			tempdir := rtest.TempDir(t)
			TestCreateFiles(t, tempdir, TestDir{"d": TestDir{
				"sub":  TestDir{"f1": TestFile{Content: "one"}},
				"sub2": TestDir{"f2": TestFile{Content: "two"}},
			}})
			t.Chdir(tempdir)

			base := repository.TestRepository(t)
			parent, _, _, err := New(base, fs.NewLocal(), Options{}).Snapshot(t.Context(), []string{"d"}, SnapshotOptions{Time: time.Now()})
			rtest.OK(t, err)

			for _, handler := range []string{"none", "warn"} {
				repo := &stopOnTreeLoadRepo{Repository: base, at: test.load, stop: make(chan struct{})}
				arch := New(repo, fs.NewLocal(), Options{})
				var warnings []string
				if handler == "warn" {
					arch.Error = func(_ string, err error) error {
						warnings = append(warnings, err.Error())
						return nil
					}
				}

				_, _, _, err = arch.Snapshot(t.Context(), []string{"d"}, SnapshotOptions{Time: time.Now(), ParentSnapshot: parent, Stop: repo.stop})
				rtest.Assert(t, errors.Is(err, restic.ErrStopped), "%v handler: Snapshot returned %v, want ErrStopped", handler, err)
				rtest.Equals(t, 0, len(warnings), "warnings of a stopped backup")
			}
		})
	}
}
