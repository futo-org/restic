package archiver

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/fs"
	"github.com/restic/restic/internal/repository"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
)

type inFlightRepo struct {
	archiverRepo

	saves    sync.WaitGroup
	inFlight atomic.Int32
	failOnce sync.Once
	failing  chan struct{}
}

func newInFlightRepo(repo archiverRepo) *inFlightRepo {
	return &inFlightRepo{archiverRepo: repo, failing: make(chan struct{})}
}

func (r *inFlightRepo) WithBlobUploader(ctx context.Context, fn func(ctx context.Context, uploader restic.BlobSaverWithAsync) error) error {
	return r.archiverRepo.WithBlobUploader(ctx, func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		return fn(ctx, &inFlightSaver{BlobSaverWithAsync: uploader, repo: r})
	})
}

type inFlightSaver struct {
	restic.BlobSaverWithAsync
	repo *inFlightRepo
}

// Fails like the repository fails the saves it has not started yet.
func (s *inFlightSaver) SaveBlobAsync(ctx context.Context, _ restic.BlobType, _ []byte, _ restic.ID, _ bool, cb func(newID restic.ID, known bool, size int, err error)) {
	s.repo.inFlight.Add(1)
	s.repo.saves.Go(func() {
		<-ctx.Done()
		s.repo.failOnce.Do(func() { close(s.repo.failing) })
		cb(restic.ID{}, false, 0, ctx.Err())
	})
}

type closeHookFS struct {
	fs.FS
	open  func(name string) error
	close func()
}

func (m *closeHookFS) OpenFile(name string, flag int, metadataOnly bool) (fs.File, error) {
	if err := m.open(name); err != nil {
		return nil, err
	}
	f, err := m.FS.OpenFile(name, flag, metadataOnly)
	if err != nil {
		return nil, err
	}
	return &closeHookFile{File: f, fs: m}, nil
}

type closeHookFile struct {
	fs.File
	fs   *closeHookFS
	read bool
}

func (f *closeHookFile) Read(p []byte) (int, error) {
	f.read = true
	return f.File.Read(p)
}

func (f *closeHookFile) Close() error {
	if f.read {
		f.fs.close()
	}
	return f.File.Close()
}

// The blob saves of a file fail while fileSaver.saveFile finishes the file:
// its Close only returns once the cancellation reached the saves.
func TestArchiverCancelWhileSavingFiles(t *testing.T) {
	const runs = 50
	errFS := errors.New("injected fs error")

	tempdir := rtest.TempDir(t)
	src := TestDir{}
	for i := range 8 {
		src[fmt.Sprintf("f%d", i)] = TestFile{Content: string(rtest.Random(i, 1000+i))}
	}
	TestCreateFiles(t, tempdir, src)
	t.Chdir(tempdir)

	for _, test := range []struct {
		name  string
		setup func(repo *inFlightRepo, cancel context.CancelFunc) *closeHookFS
		err   error
	}{
		{
			name: "context cancelled",
			setup: func(repo *inFlightRepo, cancel context.CancelFunc) *closeHookFS {
				return &closeHookFS{
					FS:   fs.NewLocal(),
					open: func(string) error { return nil },
					close: func() {
						cancel()
						<-repo.failing
					},
				}
			},
			err: context.Canceled,
		},
		{
			name: "fs error",
			setup: func(repo *inFlightRepo, _ context.CancelFunc) *closeHookFS {
				closing := make(chan struct{})
				var once sync.Once
				return &closeHookFS{
					FS: fs.NewLocal(),
					open: func(name string) error {
						if filepath.Base(name) != "f1" {
							return nil
						}
						<-closing
						return errFS
					},
					close: func() {
						once.Do(func() { close(closing) })
						<-repo.failing
					},
				}
			},
			err: errFS,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			for range runs {
				ctx, cancel := context.WithCancel(t.Context())
				repo := newInFlightRepo(repository.TestRepository(t))
				arch := New(repo, test.setup(repo, cancel), Options{})

				_, _, _, err := arch.Snapshot(ctx, []string{"."}, SnapshotOptions{Time: time.Now()})
				cancel()
				repo.saves.Wait()

				rtest.Assert(t, errors.Is(err, test.err), "Snapshot returned %v, want %v", err, test.err)
				rtest.Assert(t, repo.inFlight.Load() > 0, "no blob save was in flight when the backup failed")
			}
		})
	}
}
