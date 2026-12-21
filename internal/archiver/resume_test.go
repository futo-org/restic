package archiver

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/restic/chunker"
	"github.com/restic/restic/internal/backend"
	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/fs"
	"github.com/restic/restic/internal/repository"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
)

var errInterrupted = errors.New("backup interrupted")

type interruptFS struct {
	fs.FS
	beforeRead func(name string, regular bool) error

	m         sync.Mutex
	bytesRead map[string]int
}

func newInterruptFS(beforeRead func(name string, regular bool) error) *interruptFS {
	return &interruptFS{
		FS:         fs.Track{FS: fs.NewLocal()},
		beforeRead: beforeRead,
		bytesRead:  make(map[string]int),
	}
}

func (m *interruptFS) OpenFile(name string, flag int, metadataOnly bool) (fs.File, error) {
	f, err := m.FS.OpenFile(name, flag, metadataOnly)
	if err != nil {
		return f, err
	}
	return interruptFile{File: f, fs: m, name: filepath.ToSlash(name)}, nil
}

func (m *interruptFS) read(name string) int {
	m.m.Lock()
	defer m.m.Unlock()
	return m.bytesRead[name]
}

type interruptFile struct {
	fs.File
	fs   *interruptFS
	name string
}

func (f interruptFile) MakeReadable() error {
	if f.fs.beforeRead != nil {
		fi, err := f.File.Stat()
		if err != nil {
			return err
		}
		if err := f.fs.beforeRead(f.name, fi.Mode.IsRegular()); err != nil {
			return err
		}
	}
	return f.File.MakeReadable()
}

func (f interruptFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	if n > 0 {
		f.fs.m.Lock()
		f.fs.bytesRead[f.name] += n
		f.fs.m.Unlock()
	}
	return n, err
}

type interruptOnce struct {
	once sync.Once
	err  error
}

func (o *interruptOnce) do(fn func() error) error {
	o.once.Do(func() { o.err = fn() })
	return o.err
}

type interruptRun struct {
	t       *testing.T
	ctx     context.Context
	repo    *repository.Repository
	journal *ResumeJournal
	arch    *Archiver

	m         sync.Mutex
	killed    bool
	reading   []string
	completed map[string]bool
}

func (r *interruptRun) completeItem(item string, action ItemAction, _ ItemStats, _ time.Duration) {
	if action.IsZero() {
		return
	}
	r.m.Lock()
	r.completed[item] = true
	r.m.Unlock()
}

func (r *interruptRun) beforeRead(name string, regular bool, hook func(run *interruptRun, name string) error) error {
	r.m.Lock()
	killed := r.killed
	r.m.Unlock()
	if killed {
		return errInterrupted
	}

	if err := hook(r, name); err != nil {
		return err
	}

	r.m.Lock()
	defer r.m.Unlock()
	if r.killed {
		return errInterrupted
	}
	if regular {
		r.reading = append(r.reading, name)
	}
	return nil
}

// kill lets the files that are being read finish first, so that what a test
// expects to be resumed does not depend on when the cancellation reaches them.
func (r *interruptRun) kill() error {
	r.m.Lock()
	r.killed = true
	reading := slices.Clone(r.reading)
	r.m.Unlock()

	err := r.waitUntil("the files being read are saved", func() bool {
		r.m.Lock()
		defer r.m.Unlock()
		for _, name := range reading {
			if !r.completed["/"+name] {
				return false
			}
		}
		return true
	})
	if err != nil {
		return err
	}
	return errInterrupted
}

func (r *interruptRun) waitUntil(what string, cond func() bool) error {
	deadline := time.Now().Add(time.Minute)
	for !cond() {
		if time.Now().After(deadline) {
			r.t.Errorf("timed out waiting until %v", what)
			return errors.Errorf("timed out waiting until %v", what)
		}
		time.Sleep(time.Millisecond)
	}
	return nil
}

// Concurrent callers wait for the tick, so nothing they guard is read before it.
func (r *interruptRun) tickOnce(once *interruptOnce, what string, cond func() bool) error {
	return once.do(func() error {
		if err := r.waitUntil(what, cond); err != nil {
			return err
		}
		if err := r.arch.persistProgress(r.ctx); err != nil {
			r.t.Errorf("persisting the progress failed: %v", err)
			return err
		}
		return nil
	})
}

func (r *interruptRun) pending(dir string) map[string]bool {
	r.journal.mu.Lock()
	defer r.journal.mu.Unlock()

	names := make(map[string]bool)
	for _, node := range r.journal.pending[dir] {
		names[node.Name] = true
	}
	return names
}

// An empty buffer only proves that dirDone ran if a file of the directory
// was read in this run.
func (r *interruptRun) dirsFinished(dirs ...string) func() bool {
	return func() bool {
		for _, dir := range dirs {
			r.m.Lock()
			completed := r.completed[dir+"/"]
			r.m.Unlock()
			if !completed || len(r.pending(dir)) > 0 {
				return false
			}
		}
		return true
	}
}

func blobStored(repo *repository.Repository, content string) bool {
	return len(repo.LookupBlob(restic.BlobHandle{Type: restic.DataBlob, ID: restic.Hash([]byte(content))})) > 0
}

type interruptTest struct {
	t          *testing.T
	ctx        context.Context
	be         backend.Backend
	repo       *repository.Repository
	src        TestDir
	targets    []string
	journalDir string
	walk       uint
	flags      uint
	tick       time.Duration
}

// The smallest pack size lets a few MiB of small files fill a data pack.
func newInterruptTest(t *testing.T, src TestDir, walk uint) *interruptTest {
	tempdir := rtest.TempDir(t)
	TestCreateFiles(t, tempdir, src)
	t.Chdir(tempdir)

	repo, be := repository.TestRepositoryWithBackend(t, nil, 0, repository.Options{PackSize: repository.MinPackSize})
	return &interruptTest{
		t:          t,
		ctx:        t.Context(),
		be:         be,
		repo:       repo,
		src:        src,
		targets:    []string{"."},
		journalDir: filepath.Join(t.TempDir(), "resume"),
		walk:       walk,
	}
}

func interruptDir(seed int, names ...string) TestDir {
	dir := TestDir{}
	for i, name := range names {
		dir[name] = TestFile{Content: string(rtest.Random(seed+i, 1000+seed+i))}
	}
	return dir
}

func (e *interruptTest) files() map[string]string {
	files := make(map[string]string)
	var walk func(prefix string, dir TestDir)
	walk = func(prefix string, dir TestDir) {
		for name, item := range dir {
			switch it := item.(type) {
			case TestDir:
				walk(path.Join(prefix, name), it)
			case TestFile:
				files[path.Join(prefix, name)] = it.Content
			}
		}
	}
	walk("", e.src)
	return files
}

func (e *interruptTest) setContent(name, content string) {
	dir := e.src
	parts := strings.Split(name, "/")
	for _, part := range parts[:len(parts)-1] {
		dir = dir[part].(TestDir)
	}
	dir[parts[len(parts)-1]] = TestFile{Content: content}
}

func (e *interruptTest) writeFile(name, content string) {
	rtest.OK(e.t, os.WriteFile(filepath.FromSlash(name), []byte(content), 0644))
	e.setContent(name, content)
}

// seed stands in for data packs an interrupted run uploaded and indexed. A
// file is one blob only while it is smaller than the minimum chunk size.
func (e *interruptTest) seed(repo *repository.Repository, include func(name string) bool) {
	rtest.OK(e.t, repo.WithBlobUploader(e.ctx, func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		for name, content := range e.files() {
			if !include(name) {
				continue
			}
			if _, _, _, err := uploader.SaveBlob(ctx, restic.DataBlob, []byte(content), restic.ID{}, false); err != nil {
				return err
			}
		}
		return nil
	}))
}

func everyFile(string) bool {
	return true
}

func (e *interruptTest) reopen() *repository.Repository {
	repo := repository.TestOpenBackend(e.t, e.be)
	rtest.OK(e.t, repo.LoadIndex(e.ctx, restic.NoopTerminalCounterFactory))
	return repo
}

func (e *interruptTest) openJournal(repo *repository.Repository) *ResumeJournal {
	journal := OpenResumeJournal(e.journalDir, "interrupted", repo.Key(), repo)
	rtest.Assert(e.t, journal != nil, "unable to open the resume journal")
	return journal
}

func (e *interruptTest) archiver(repo *repository.Repository, filesystem fs.FS, journal *ResumeJournal) *Archiver {
	arch := New(repo, filesystem, Options{WalkConcurrency: e.walk, ResumeInterval: cmp.Or(e.tick, time.Hour)})
	arch.ChangeIgnoreFlags = e.flags
	arch.Resume = journal
	arch.Error = func(item string, err error) error {
		e.t.Errorf("unexpected error for %v: %v", item, err)
		return err
	}
	return arch
}

func (e *interruptTest) interrupt(repo *repository.Repository, parent *data.Snapshot, hook func(run *interruptRun, name string) error) *interruptFS {
	journal := e.openJournal(repo)
	run := &interruptRun{t: e.t, ctx: e.ctx, repo: repo, journal: journal, completed: make(map[string]bool)}
	testFS := newInterruptFS(func(name string, regular bool) error {
		return run.beforeRead(name, regular, hook)
	})
	run.arch = e.archiver(repo, testFS, journal)
	run.arch.Error = nil
	run.arch.CompleteItem = run.completeItem

	_, _, _, err := run.arch.Snapshot(e.ctx, e.targets, SnapshotOptions{Time: time.Now(), ParentSnapshot: parent})
	// A blob save that starts after the cancellation can report it first.
	rtest.Assert(e.t, errors.Is(err, errInterrupted) || errors.Is(err, context.Canceled), "interrupted backup returned %v", err)
	rtest.OK(e.t, journal.Close())
	return testFS
}

func (e *interruptTest) resume(repo *repository.Repository, journal *ResumeJournal, parent *data.Snapshot) (*data.Snapshot, *Summary, *interruptFS) {
	testFS := newInterruptFS(nil)
	arch := e.archiver(repo, testFS, journal)
	sn, _, summary, err := arch.Snapshot(e.ctx, e.targets, SnapshotOptions{Time: time.Now(), ParentSnapshot: parent})
	rtest.OK(e.t, err)

	_, err = os.Stat(journal.path)
	rtest.OK(e.t, err)
	rtest.OK(e.t, journal.Remove())
	return sn, summary, testFS
}

func (e *interruptTest) uninterrupted(repo *repository.Repository, parent *data.Snapshot) (*data.Snapshot, *Summary) {
	arch := e.archiver(repo, fs.Track{FS: fs.NewLocal()}, nil)
	sn, _, summary, err := arch.Snapshot(e.ctx, e.targets, SnapshotOptions{Time: time.Now(), ParentSnapshot: parent})
	rtest.OK(e.t, err)
	return sn, summary
}

func (e *interruptTest) checkReads(testFS *interruptFS, reread func(name string) bool) {
	e.t.Helper()
	for name, content := range e.files() {
		want := 0
		if reread(name) {
			want = len(content)
		}
		if got := testFS.read(name); got != want {
			e.t.Errorf("%v: read %d bytes, want %d", name, got, want)
		}
	}
}

func (e *interruptTest) checkResumed(summary *Summary, resumed func(name string) bool) {
	e.t.Helper()
	var files uint
	var size uint64
	for name, content := range e.files() {
		if resumed(name) {
			files++
			size += uint64(len(content))
		}
	}
	rtest.Equals(e.t, files, summary.FilesResumed, "files resumed")
	rtest.Equals(e.t, size, summary.BytesResumed, "bytes resumed")
}

func (e *interruptTest) checkSnapshot(sn *data.Snapshot, summary *Summary, parent *data.Snapshot) {
	e.t.Helper()
	TestEnsureTree(e.ctx, e.t, "/", e.reopen(), *sn.Tree, e.src)

	want, wantSummary := e.uninterrupted(e.reopen(), parent)
	rtest.Equals(e.t, *want.Tree, *sn.Tree, "tree of an uninterrupted backup")
	rtest.Equals(e.t, wantSummary.Files, summary.Files, "file statistics")
	rtest.Equals(e.t, wantSummary.Dirs, summary.Dirs, "dir statistics")
	rtest.Equals(e.t, wantSummary.ProcessedBytes, summary.ProcessedBytes, "processed bytes")

	if parent != nil {
		full, _ := e.uninterrupted(e.reopen(), nil)
		rtest.Equals(e.t, *full.Tree, *sn.Tree, "tree of a backup without parent")
	}
}

func (e *interruptTest) fileIDs(repo *repository.Repository, tpe restic.FileType) restic.IDSet {
	ids := restic.NewIDSet()
	rtest.OK(e.t, repo.List(e.ctx, tpe, func(id restic.ID, _ int64) error {
		ids.Insert(id)
		return nil
	}))
	return ids
}

func (e *interruptTest) unindexedBlobs(repo *repository.Repository) restic.BlobSet {
	indexed := restic.NewIDSet()
	rtest.OK(e.t, repo.ListBlobs(e.ctx, func(pb restic.PackBlob) {
		indexed.Insert(pb.PackID())
	}))

	blobs := restic.NewBlobSet()
	rtest.OK(e.t, repo.List(e.ctx, restic.PackFile, func(id restic.ID, size int64) error {
		if indexed.Has(id) {
			return nil
		}
		handles, err := repo.ListPackHandles(e.ctx, id, size)
		for _, h := range handles {
			blobs.Insert(h)
		}
		return err
	}))
	return blobs
}

func interruptNestedTree() TestDir {
	b := interruptDir(20, "g0", "g1")
	b["sub"] = interruptDir(30, "h0", "h1")
	c := interruptDir(40, "x0", "x1", "x2", "x3", "x4", "x5")
	c["c1"] = interruptDir(50, "k0", "k1")
	return TestDir{
		"0top": TestFile{Content: string(rtest.Random(1, 4321))},
		"a":    interruptDir(10, "f0", "f1", "f2", "f3"),
		"b":    b,
		"c":    c,
	}
}

func TestInterruptedNestedTree(t *testing.T) {
	for _, test := range []struct {
		walk uint
		tick bool
	}{
		{walk: 1, tick: true},
		{walk: 8, tick: true},
		{walk: 1, tick: false},
		{walk: 8, tick: false},
	} {
		t.Run(fmt.Sprintf("walk-%d/tick-%v", test.walk, test.tick), func(t *testing.T) {
			e := newInterruptTest(t, interruptNestedTree(), test.walk)
			e.seed(e.repo, everyFile)

			var progress interruptOnce
			e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
				if !strings.HasPrefix(name, "c/x") {
					return nil
				}
				if test.tick {
					finished := run.dirsFinished("/a", "/b/sub", "/b", "/c/c1")
					err := run.tickOnce(&progress, "everything but c is finished", func() bool {
						return run.pending("/")["0top"] && finished()
					})
					if err != nil {
						return err
					}
				}
				if name == "c/x2" {
					return run.kill()
				}
				return nil
			})

			repo := e.reopen()
			journal := e.openJournal(repo)
			wantStats := ResumeStats{}
			if test.tick {
				wantStats = ResumeStats{Dirs: 4, Files: 1}
			}
			rtest.Equals(t, wantStats, journal.Stats())

			sn, summary, testFS := e.resume(repo, journal, nil)
			unfinished := func(name string) bool {
				return path.Dir(name) == "c"
			}
			e.checkReads(testFS, func(name string) bool {
				return !test.tick || unfinished(name)
			})
			e.checkResumed(summary, func(name string) bool {
				return test.tick && !unfinished(name)
			})
			e.checkSnapshot(sn, summary, nil)
		})
	}
}

func TestInterruptedIntermediateDirs(t *testing.T) {
	for _, walk := range []uint{1, 8} {
		t.Run(fmt.Sprintf("walk-%d", walk), func(t *testing.T) {
			a := interruptDir(10, "file")
			a["z"] = interruptDir(20, "h0", "h1")
			e := newInterruptTest(t, TestDir{
				"a": a,
				"b": interruptDir(30, "g0", "g1", "g2"),
			}, walk)
			e.targets = []string{"a/file", "a/z", "b"}
			e.seed(e.repo, everyFile)

			var progress interruptOnce
			e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
				if !strings.HasPrefix(name, "b/") {
					return nil
				}
				if err := run.tickOnce(&progress, "a is finished", run.dirsFinished("/a/z", "/a")); err != nil {
					return err
				}
				return run.kill()
			})

			repo := e.reopen()
			journal := e.openJournal(repo)
			rtest.Equals(t, ResumeStats{Dirs: 2}, journal.Stats())

			sn, summary, testFS := e.resume(repo, journal, nil)
			reread := func(name string) bool {
				return path.Dir(name) == "b"
			}
			e.checkReads(testFS, reread)
			e.checkResumed(summary, func(name string) bool {
				return !reread(name)
			})
			e.checkSnapshot(sn, summary, nil)
		})
	}
}

func TestInterruptedFlatDirectory(t *testing.T) {
	// The files read before the tick fill more than both data packers, so at
	// least one data pack is uploaded before it.
	const recorded, size = 1500, 6 * 1024
	const count = recorded + 100

	for _, test := range []struct {
		name   string
		walk   uint
		remove []restic.FileType
	}{
		{name: "indexed", walk: 1},
		{name: "indexed", walk: 8},
		{name: "unindexed", walk: 1, remove: []restic.FileType{restic.IndexFile}},
		{name: "unindexed", walk: 8, remove: []restic.FileType{restic.IndexFile}},
		{name: "pruned", walk: 1, remove: []restic.FileType{restic.IndexFile, restic.PackFile}},
		{name: "pruned", walk: 8, remove: []restic.FileType{restic.IndexFile, restic.PackFile}},
	} {
		t.Run(fmt.Sprintf("walk-%d/%v", test.walk, test.name), func(t *testing.T) {
			flat := TestDir{}
			for i := range count {
				flat[fmt.Sprintf("f%04d", i)] = TestFile{Content: string(rtest.Random(i, size))}
			}
			e := newInterruptTest(t, TestDir{"flat": flat}, test.walk)
			files := e.files()
			var recordedFiles []string
			for i := range recorded {
				recordedFiles = append(recordedFiles, fmt.Sprintf("flat/f%04d", i))
			}
			before := make(map[restic.FileType]restic.IDSet)
			for _, tpe := range test.remove {
				before[tpe] = e.fileIDs(e.repo, tpe)
			}

			var progress interruptOnce
			e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
				var i int
				if _, err := fmt.Sscanf(name, "flat/f%04d", &i); err != nil || i < recorded {
					return nil
				}
				err := run.tickOnce(&progress, "the recorded files are done and a data pack is stored", func() bool {
					if len(run.pending("/flat")) != recorded {
						return false
					}
					for _, name := range recordedFiles {
						if blobStored(run.repo, files[name]) {
							return true
						}
					}
					return false
				})
				if err != nil {
					return err
				}
				return run.kill()
			})

			for _, tpe := range test.remove {
				for id := range e.fileIDs(e.repo, tpe) {
					if !before[tpe].Has(id) {
						rtest.OK(t, e.be.Remove(e.ctx, backend.Handle{Type: backend.FileType(tpe), Name: id.String()}))
					}
				}
			}

			repo := e.reopen()
			journal := e.openJournal(repo)
			rtest.Equals(t, ResumeStats{Files: recorded}, journal.Stats())

			unindexed := e.unindexedBlobs(repo)
			reused := make(map[string]bool)
			var uploaded, open int
			for _, name := range recordedFiles {
				switch {
				case blobStored(repo, files[name]):
					reused[name] = true
				case unindexed.Has(restic.BlobHandle{Type: restic.DataBlob, ID: restic.Hash([]byte(files[name]))}):
					uploaded++
				default:
					open++
				}
			}
			t.Logf("recorded files: %d indexed, %d uploaded but not indexed, %d never uploaded", len(reused), uploaded, open)
			switch test.name {
			case "indexed":
				rtest.Assert(t, len(reused) > 0, "no recorded file is in the index")
			case "unindexed":
				rtest.Assert(t, len(reused) == 0 && uploaded > 0, "want only uploaded but unindexed files, got %d indexed and %d uploaded", len(reused), uploaded)
			case "pruned":
				rtest.Assert(t, len(reused) == 0 && uploaded == 0, "want no uploaded file, got %d indexed and %d uploaded", len(reused), uploaded)
			}

			sn, summary, testFS := e.resume(repo, journal, nil)
			e.checkReads(testFS, func(name string) bool {
				return !reused[name]
			})
			e.checkResumed(summary, func(name string) bool {
				return reused[name]
			})
			e.checkSnapshot(sn, summary, nil)
		})
	}
}

func TestInterruptedChangedFileInFinishedDir(t *testing.T) {
	for _, walk := range []uint{1, 8} {
		t.Run(fmt.Sprintf("walk-%d", walk), func(t *testing.T) {
			a := interruptDir(10, "f0", "f1", "f2", "f3")
			a["z"] = interruptDir(20, "h0", "h1")
			e := newInterruptTest(t, TestDir{
				"a": a,
				"b": interruptDir(30, "g0", "g1", "g2", "g3"),
			}, walk)
			e.seed(e.repo, everyFile)

			var first interruptOnce
			e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
				if !strings.HasPrefix(name, "b/") {
					return nil
				}
				if err := run.tickOnce(&first, "a is finished", run.dirsFinished("/a/z", "/a")); err != nil {
					return err
				}
				return run.kill()
			})

			e.writeFile("a/f1", string(rtest.Random(100, 2345)))
			e.writeFile("a/z/new", string(rtest.Random(101, 1234)))
			repo := e.reopen()
			e.seed(repo, everyFile)

			var second interruptOnce
			secondFS := e.interrupt(repo, nil, func(run *interruptRun, name string) error {
				if name != "a/z/new" {
					return nil
				}
				err := run.tickOnce(&second, "a/f1 is read again", func() bool {
					return run.pending("/a")["f1"]
				})
				if err != nil {
					return err
				}
				return run.kill()
			})
			e.checkReads(secondFS, func(name string) bool {
				return name == "a/f1"
			})

			repo = e.reopen()
			journal := e.openJournal(repo)
			rtest.Equals(t, ResumeStats{Dirs: 2, Files: 1}, journal.Stats())

			sn, summary, testFS := e.resume(repo, journal, nil)
			reread := func(name string) bool {
				return name == "a/z/new" || path.Dir(name) == "b"
			}
			e.checkReads(testFS, reread)
			e.checkResumed(summary, func(name string) bool {
				return !reread(name)
			})
			e.checkSnapshot(sn, summary, nil)
		})
	}
}

func TestInterruptedMissingLaterChunk(t *testing.T) {
	content := string(rtest.Random(42, chunker.MaxSize+1))
	e := newInterruptTest(t, TestDir{"flat": TestDir{"large": TestFile{Content: content}, "stop": TestFile{Content: "stop"}}}, 1)

	// Finish one pack per chunk so removing the last leaves the first indexed.
	chunks := chunker.New(strings.NewReader(content), e.repo.Config().ChunkerPolynomial)
	buf := make([]byte, chunker.MaxSize)
	for {
		chunk, err := chunks.Next(buf)
		if err == io.EOF {
			break
		}
		rtest.OK(t, err)
		rtest.OK(t, e.repo.WithBlobUploader(e.ctx, func(ctx context.Context, up restic.BlobSaverWithAsync) error {
			_, _, _, err := up.SaveBlob(ctx, restic.DataBlob, chunk.Data, restic.ID{}, false)
			return err
		}))
	}
	var tick interruptOnce
	e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
		if name != "flat/stop" {
			return nil
		}
		if err := run.tickOnce(&tick, "large file completed", func() bool { return run.pending("/flat")["large"] }); err != nil {
			return err
		}
		return run.kill()
	})
	repo := e.reopen()
	j := e.openJournal(repo)
	files := j.takeFiles("/flat")
	rtest.OK(t, j.Close())
	rtest.Equals(t, 1, len(files))
	ids := files[0].Content
	rtest.Assert(t, len(ids) > 1, "fixture must span multiple blobs")
	first := restic.BlobHandle{Type: restic.DataBlob, ID: ids[0]}
	last := restic.BlobHandle{Type: restic.DataBlob, ID: ids[len(ids)-1]}
	packs := repo.LookupBlob(last)
	rtest.Equals(t, 1, len(packs))
	rtest.OK(t, e.be.Remove(e.ctx, backend.Handle{Type: backend.PackFile, Name: packs[0].PackID().String()}))
	rtest.OK(t, repository.RepairIndex(e.ctx, repository.TestOpenBackend(t, e.be), repository.RepairIndexOptions{}, restic.NewNoopPrinter()))
	repo = e.reopen()
	rtest.Equals(t, 1, len(repo.LookupBlob(first)))
	rtest.Equals(t, 0, len(repo.LookupBlob(last)))
	sn, summary, reads := e.resume(repo, e.openJournal(repo), nil)
	e.checkReads(reads, everyFile)
	e.checkResumed(summary, func(string) bool { return false })
	e.checkSnapshot(sn, summary, nil)
}

func TestInterruptedLostTreePack(t *testing.T) {
	for _, test := range []struct {
		walk uint
		lose bool
	}{
		{walk: 1},
		{walk: 8},
		{walk: 1, lose: true},
		{walk: 8, lose: true},
	} {
		t.Run(fmt.Sprintf("walk-%d/lose-%v", test.walk, test.lose), func(t *testing.T) {
			e := newInterruptTest(t, TestDir{
				"a": interruptDir(10, "f0", "f1", "f2", "f3"),
				"b": interruptDir(20, "g0", "g1", "g2", "g3", "g4", "g5"),
				"c": interruptDir(30, "x0", "x1", "x2", "x3"),
			}, test.walk)
			e.seed(e.repo, everyFile)

			var first, second interruptOnce
			e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
				switch {
				case name == "b/g3" || name == "b/g4" || name == "b/g5":
					finished := run.dirsFinished("/a")
					return run.tickOnce(&first, "a is finished and b is half done", func() bool {
						done := run.pending("/b")
						return finished() && done["g0"] && done["g1"] && done["g2"]
					})
				case strings.HasPrefix(name, "c/"):
					if err := run.tickOnce(&second, "b is finished", run.dirsFinished("/b")); err != nil {
						return err
					}
					return run.kill()
				}
				return nil
			})

			wantStats := ResumeStats{Dirs: 2}
			if test.lose {
				repo := e.reopen()
				treePacks := restic.NewIDSet()
				rtest.OK(t, repo.ListBlobs(e.ctx, func(pb restic.PackBlob) {
					if pb.Handle().Type == restic.TreeBlob {
						treePacks.Insert(pb.PackID())
					}
				}))
				rtest.Assert(t, len(treePacks) > 0, "no tree pack was stored")
				for id := range treePacks {
					rtest.OK(t, e.be.Remove(e.ctx, backend.Handle{Type: backend.PackFile, Name: id.String()}))
				}
				rtest.OK(t, repository.RepairIndex(e.ctx, repository.TestOpenBackend(t, e.be), repository.RepairIndexOptions{}, restic.NewNoopPrinter()))
				wantStats = ResumeStats{Files: 6}
			}

			repo := e.reopen()
			journal := e.openJournal(repo)
			rtest.Equals(t, wantStats, journal.Stats())

			sn, summary, testFS := e.resume(repo, journal, nil)
			reread := func(name string) bool {
				return path.Dir(name) == "c" || (test.lose && path.Dir(name) == "a")
			}
			e.checkReads(testFS, reread)
			e.checkResumed(summary, func(name string) bool {
				return !reread(name)
			})
			e.checkSnapshot(sn, summary, nil)
		})
	}
}

func TestInterruptedFileInTreeAndFilesRecord(t *testing.T) {
	for _, walk := range []uint{1, 8} {
		t.Run(fmt.Sprintf("walk-%d", walk), func(t *testing.T) {
			a := interruptDir(10, "f0", "f1", "f2", "f3")
			a["z"] = interruptDir(20, "h0")
			e := newInterruptTest(t, TestDir{
				"a": a,
				"b": interruptDir(30, "g0", "g1"),
			}, walk)

			var first interruptOnce
			e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
				if !strings.HasPrefix(name, "b/") {
					return nil
				}
				if err := run.tickOnce(&first, "a is finished", run.dirsFinished("/a/z", "/a")); err != nil {
					return err
				}
				return run.kill()
			})

			repo := e.reopen()
			for name, content := range e.files() {
				rtest.Assert(t, !blobStored(repo, content), "data of %v was stored, but it never filled a pack", name)
			}

			var second interruptOnce
			secondFS := e.interrupt(repo, nil, func(run *interruptRun, name string) error {
				if name != "a/z/h0" {
					return nil
				}
				err := run.tickOnce(&second, "the files of a are read again", func() bool {
					done := run.pending("/a")
					return done["f0"] && done["f1"] && done["f2"] && done["f3"]
				})
				if err != nil {
					return err
				}
				return run.kill()
			})
			readAgain := func(name string) bool {
				return path.Dir(name) == "a"
			}
			e.checkReads(secondFS, readAgain)

			repo = e.reopen()
			e.seed(repo, readAgain)
			journal := e.openJournal(repo)
			rtest.Equals(t, ResumeStats{Dirs: 2, Files: 4}, journal.Stats())

			sn, summary, testFS := e.resume(repo, journal, nil)
			reread := func(name string) bool {
				return !readAgain(name)
			}
			e.checkReads(testFS, reread)
			e.checkResumed(summary, func(name string) bool {
				return !reread(name)
			})
			e.checkSnapshot(sn, summary, nil)
		})
	}
}

func TestInterruptedIncremental(t *testing.T) {
	for _, test := range []struct {
		walk  uint
		flags uint
	}{
		{walk: 1},
		{walk: 8},
		{walk: 1, flags: ChangeIgnoreCtime},
		{walk: 8, flags: ChangeIgnoreCtime},
	} {
		t.Run(fmt.Sprintf("walk-%d/ignore-ctime-%v", test.walk, test.flags != 0), func(t *testing.T) {
			e := newInterruptTest(t, TestDir{
				"a": interruptDir(10, "f0", "f1", "f2", "f3"),
				"b": interruptDir(20, "g0", "g1", "g2", "g3"),
				"c": interruptDir(30, "x0", "x1", "x2", "x3"),
			}, test.walk)
			e.flags = test.flags
			parent, _ := e.uninterrupted(e.repo, nil)

			modified := make(map[string]bool)
			for i, name := range []string{"a/f1", "b/g2", "b/new", "c/x1", "c/new"} {
				modified[name] = true
				e.writeFile(name, string(rtest.Random(100+i, 2100+i)))
			}
			e.seed(e.repo, everyFile)

			var progress interruptOnce
			e.interrupt(e.repo, parent, func(run *interruptRun, name string) error {
				if !strings.HasPrefix(name, "c/") {
					return nil
				}
				if err := run.tickOnce(&progress, "a and b are finished", run.dirsFinished("/a", "/b")); err != nil {
					return err
				}
				return run.kill()
			})

			repo := e.reopen()
			journal := e.openJournal(repo)
			rtest.Equals(t, ResumeStats{Dirs: 2}, journal.Stats())

			sn, summary, testFS := e.resume(repo, journal, parent)
			e.checkReads(testFS, func(name string) bool {
				return modified[name] && path.Dir(name) == "c"
			})
			e.checkResumed(summary, func(name string) bool {
				return modified[name] && path.Dir(name) != "c"
			})
			rtest.Equals(t, ChangeStats{New: 2, Changed: 3, Unchanged: 9}, summary.Files)
			e.checkSnapshot(sn, summary, parent)
		})
	}
}

func TestInterruptedChangesBetweenRuns(t *testing.T) {
	chmod := runtime.GOOS != "windows"

	for _, test := range []struct {
		walk  uint
		flags uint
	}{
		{walk: 1},
		{walk: 8},
		{walk: 1, flags: ChangeIgnoreCtime},
		{walk: 8, flags: ChangeIgnoreCtime},
	} {
		t.Run(fmt.Sprintf("walk-%d/ignore-ctime-%v", test.walk, test.flags != 0), func(t *testing.T) {
			e := newInterruptTest(t, TestDir{
				"a": interruptDir(10, "same", "modified", "truncated", "touched", "chmodded"),
				"b": interruptDir(20, "g0", "g1", "g2"),
			}, test.walk)
			e.flags = test.flags
			e.seed(e.repo, everyFile)
			ctimeBefore := lstat(t, filepath.FromSlash("a/chmodded")).ChangeTime

			var progress interruptOnce
			e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
				if !strings.HasPrefix(name, "b/") {
					return nil
				}
				if err := run.tickOnce(&progress, "a is finished", run.dirsFinished("/a")); err != nil {
					return err
				}
				return run.kill()
			})

			files := e.files()
			later := time.Now().Add(time.Minute)
			e.writeFile("a/modified", string(rtest.Random(100, len(files["a/modified"]))))
			rtest.OK(t, os.Chtimes(filepath.FromSlash("a/modified"), later, later))
			truncated := files["a/truncated"][:len(files["a/truncated"])/2]
			e.writeFile("a/truncated", truncated)
			rtest.OK(t, os.Chtimes(filepath.FromSlash("a/truncated"), later, later))
			rtest.OK(t, os.Chtimes(filepath.FromSlash("a/touched"), later, later))
			if chmod {
				rtest.OK(t, os.Chmod(filepath.FromSlash("a/chmodded"), 0400))
				rtest.Assert(t, !lstat(t, filepath.FromSlash("a/chmodded")).ChangeTime.Equal(ctimeBefore), "chmod did not change the ctime")
			}

			repo := e.reopen()
			e.seed(repo, everyFile)
			journal := e.openJournal(repo)
			rtest.Equals(t, ResumeStats{Dirs: 1}, journal.Stats())

			sn, summary, testFS := e.resume(repo, journal, nil)
			reread := func(name string) bool {
				switch name {
				case "a/same":
					return false
				case "a/chmodded":
					return chmod && test.flags&ChangeIgnoreCtime == 0
				}
				return true
			}
			e.checkReads(testFS, reread)
			e.checkResumed(summary, func(name string) bool {
				return !reread(name)
			})
			e.checkSnapshot(sn, summary, nil)
		})
	}
}

type blockPacksBackend struct {
	backend.Backend
	armed   atomic.Bool
	started chan struct{}
	release chan struct{}
}

func (b *blockPacksBackend) Save(ctx context.Context, h backend.Handle, rd backend.RewindReader) error {
	if h.Type == backend.PackFile && b.armed.Load() {
		select {
		case b.started <- struct{}{}:
		default:
		}
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.Backend.Save(ctx, h, rd)
}

func TestInterruptedDirClosingDuringTick(t *testing.T) {
	src := TestDir{
		"a": interruptDir(10, "a0", "a1"),
		"b": interruptDir(20, "b0", "b1"),
		"c": interruptDir(30, "c0"),
	}
	tempdir := rtest.TempDir(t)
	TestCreateFiles(t, tempdir, src)
	t.Chdir(tempdir)

	be := &blockPacksBackend{Backend: repository.TestBackend(t), started: make(chan struct{}, 1), release: make(chan struct{})}
	repo, _ := repository.TestRepositoryWithBackend(t, be, 0, repository.Options{PackSize: repository.MinPackSize})
	e := &interruptTest{
		t:          t,
		ctx:        t.Context(),
		be:         be,
		repo:       repo,
		src:        src,
		targets:    []string{"."},
		journalDir: filepath.Join(t.TempDir(), "resume"),
		walk:       1,
	}
	e.seed(e.repo, everyFile)

	tickDone := make(chan error, 1)
	e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
		switch name {
		case "b/b1":
			err := run.waitUntil("a is finished and b0 is pending", func() bool {
				return run.dirsFinished("/a")() && run.pending("/b")["b0"]
			})
			if err != nil {
				return err
			}
			be.armed.Store(true)
			go func() { tickDone <- run.arch.persistProgress(run.ctx) }()
			<-be.started
		case "c/c0":
			if err := run.waitUntil("b is finished", run.dirsFinished("/b")); err != nil {
				return err
			}
			be.armed.Store(false)
			close(be.release)
			if err := <-tickDone; err != nil {
				return err
			}
			return run.kill()
		}
		return nil
	})

	repo = e.reopen()
	sn, summary, testFS := e.resume(repo, e.openJournal(repo), nil)
	e.checkReads(testFS, func(name string) bool { return name == "c/c0" })
	e.checkResumed(summary, func(name string) bool { return name != "c/c0" })
	e.checkSnapshot(sn, summary, nil)
}

func TestInterruptedFileFinishedDuringTick(t *testing.T) {
	src := TestDir{
		"a": interruptDir(10, "a0"),
		"b": interruptDir(20, "b0", "b1", "b2"),
	}
	tempdir := rtest.TempDir(t)
	TestCreateFiles(t, tempdir, src)
	t.Chdir(tempdir)

	be := &blockPacksBackend{Backend: repository.TestBackend(t), started: make(chan struct{}, 1), release: make(chan struct{})}
	repo, _ := repository.TestRepositoryWithBackend(t, be, 0, repository.Options{PackSize: repository.MinPackSize})
	e := &interruptTest{
		t:          t,
		ctx:        t.Context(),
		be:         be,
		repo:       repo,
		src:        src,
		targets:    []string{"."},
		journalDir: filepath.Join(t.TempDir(), "resume"),
		walk:       1,
	}
	e.seed(e.repo, everyFile)

	tickDone := make(chan error, 1)
	e.interrupt(e.repo, nil, func(run *interruptRun, name string) error {
		switch name {
		case "b/b1":
			err := run.waitUntil("a is finished and b0 is pending", func() bool {
				return run.dirsFinished("/a")() && run.pending("/b")["b0"]
			})
			if err != nil {
				return err
			}
			be.armed.Store(true)
			go func() { tickDone <- run.arch.persistProgress(run.ctx) }()
			<-be.started
		case "b/b2":
			if err := run.waitUntil("b1 is pending", func() bool { return run.pending("/b")["b1"] }); err != nil {
				return err
			}
			be.armed.Store(false)
			close(be.release)
			if err := <-tickDone; err != nil {
				return err
			}
			return run.kill()
		}
		return nil
	})

	repo = e.reopen()
	sn, summary, testFS := e.resume(repo, e.openJournal(repo), nil)
	e.checkReads(testFS, func(name string) bool { return name == "b/b2" })
	e.checkResumed(summary, func(name string) bool { return name != "b/b2" })
	e.checkSnapshot(sn, summary, nil)
}

func testTreeIterator(names ...string) data.TreeNodeIterator {
	return func(yield func(data.NodeOrError) bool) {
		for _, name := range names {
			if !yield(data.NodeOrError{Node: &data.Node{Name: name, Type: data.NodeTypeFile}}) {
				return
			}
		}
	}
}

func TestPreviousFinderDuplicateEntry(t *testing.T) {
	finder := newPreviousFinder(testTreeIterator("a", "b", "c"), []data.TreeNodeIterator{testTreeIterator("a", "b", "c")})
	defer finder.Close()

	for _, test := range []struct {
		name      string
		duplicate bool
	}{
		{name: "a"},
		{name: "b"},
		{name: "b", duplicate: true},
		{name: "c"},
	} {
		parent, resumed, err := finder.Find(test.name)
		if test.duplicate {
			rtest.Assert(t, err != nil, "duplicate %v: no error from the parent", test.name)
			rtest.Equals(t, 0, len(resumed), "resumed candidates for duplicate %v", test.name)
			continue
		}
		rtest.OK(t, err)
		rtest.Equals(t, test.name, parent.Name)
		rtest.Equals(t, 1, len(resumed), "resumed candidates for %v", test.name)
	}
}
