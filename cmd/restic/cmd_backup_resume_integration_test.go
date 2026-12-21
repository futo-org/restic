package main

import (
	"context"
	"crypto/cipher"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/restic/restic/internal/archiver"
	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/fs"
	"github.com/restic/restic/internal/global"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
	"github.com/restic/restic/internal/ui/progress"
)

const (
	resumeTestHost = "resumed"

	resumeTestRecordVersion = 1
	resumeTestRecordDir     = 1

	resumeTestLine = "resuming interrupted backup"
)

type resumeTestRecord struct {
	kind byte
	dir  string
}

// parseResumeTestJournal decodes each record far enough to tell its type and
// directory. An incomplete record at the end is returned as rest.
func parseResumeTestJournal(buf []byte, key cipher.AEAD) (records []resumeTestRecord, rest []byte, err error) {
	for len(buf) >= 4 {
		size := int(binary.LittleEndian.Uint32(buf))
		if size > len(buf)-4 {
			break
		}
		sealed := buf[4 : 4+size]
		buf = buf[4+size:]

		if len(sealed) < key.NonceSize() {
			return nil, nil, errors.New("record too short")
		}
		plaintext, openErr := key.Open(nil, sealed[:key.NonceSize()], sealed[key.NonceSize():], nil)
		if openErr != nil {
			return nil, nil, openErr
		}
		if len(plaintext) < 3 || plaintext[0] != resumeTestRecordVersion {
			return nil, nil, fmt.Errorf("unexpected record header %x", plaintext)
		}
		length, n := binary.Uvarint(plaintext[2:])
		if n <= 0 || length > uint64(len(plaintext)-2-n) {
			return nil, nil, errors.New("record truncated")
		}
		dir := plaintext[2+n : 2+n+int(length)]
		records = append(records, resumeTestRecord{kind: plaintext[1], dir: string(dir)})
	}
	return records, buf, nil
}

func readResumeTestJournal(t testing.TB, name string, key cipher.AEAD) []resumeTestRecord {
	t.Helper()
	buf, err := os.ReadFile(name)
	rtest.OK(t, err)
	records, rest, err := parseResumeTestJournal(buf, key)
	rtest.OK(t, err)
	rtest.Equals(t, 0, len(rest), "journal ends in an incomplete record")
	return records
}

func resumeTestDirRecords(records []resumeTestRecord) (dirs map[string]int, others int) {
	dirs = make(map[string]int)
	for _, rec := range records {
		if rec.kind == resumeTestRecordDir {
			dirs[rec.dir]++
		} else {
			others++
		}
	}
	return dirs, others
}

func resumeTestJournalSize(name string) int64 {
	fi, err := os.Stat(name)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// waitForResumeTestDirs blocks until the records after offset hold a dir
// record for every directory in want. The tree saver writes them after the
// walker has moved on, and only once every file of the directory is saved.
func waitForResumeTestDirs(t testing.TB, name string, key cipher.AEAD, want []string, offset int64) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if buf, err := os.ReadFile(name); err == nil && int64(len(buf)) >= offset {
			if records, _, err := parseResumeTestJournal(buf[offset:], key); err == nil {
				dirs, _ := resumeTestDirRecords(records)
				if !slices.ContainsFunc(want, func(dir string) bool { return dirs[dir] == 0 }) {
					return
				}
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Errorf("journal %v did not record all of %v", name, want)
}

func testResumeRepository(t testing.TB, gopts global.Options) (id string, key cipher.AEAD) {
	err := withTermStatus(t, gopts, func(ctx context.Context, gopts global.Options) error {
		printer := progress.NewTerminalPrinter(gopts.JSON, gopts.Verbosity, gopts.Term)
		_, repo, unlock, err := openWithReadLock(ctx, gopts, false, printer)
		if err != nil {
			return err
		}
		defer unlock()

		id = repo.Config().ID
		key = repo.Key()
		return nil
	})
	rtest.OK(t, err)
	return id, key
}

func resumeTestJournal(env *testEnvironment, repoID, host string) string {
	group := archiver.ResumeGroup{Host: &host, Paths: []string{env.testdata}}
	return filepath.Join(env.cache, repoID, "resume", group.Key())
}

// resumeTestDirState captures name, mtime and content of every file in the
// resume directory: opening a journal refreshes its mtime even when it writes
// nothing.
func resumeTestDirState(t testing.TB, dir string) map[string]string {
	t.Helper()
	state := make(map[string]string)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return state
	}
	rtest.OK(t, err)
	for _, entry := range entries {
		info, err := entry.Info()
		rtest.OK(t, err)
		buf, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		rtest.OK(t, err)
		state[entry.Name()] = fmt.Sprintf("%d %x", info.ModTime().UnixNano(), buf)
	}
	return state
}

// resumeTestSnapshotPath is the path of name in the snapshot, rooted like the
// paths in the journal, which toPathInSnapshot is not on Windows.
func resumeTestSnapshotPath(name string) string {
	return path.Join("/", toPathInSnapshot(name))
}

// resumeTestFixture describes the backup data in snapshot paths: every regular
// file with its size, and the directories completed before failOn is reached.
type resumeTestFixture struct {
	files    map[string]uint64
	finished []string
}

func newResumeTestFixture(t testing.TB, root, failOn string) *resumeTestFixture {
	fixture := &resumeTestFixture{files: make(map[string]uint64)}
	reached := false
	err := filepath.Walk(root, func(name string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if name == failOn {
			reached = true
		}
		switch {
		case fi.IsDir():
			if !reached && !strings.HasPrefix(failOn, name+string(filepath.Separator)) {
				fixture.finished = append(fixture.finished, resumeTestSnapshotPath(name))
			}
		case fi.Mode().IsRegular():
			fixture.files[resumeTestSnapshotPath(name)] = uint64(fi.Size())
		}
		return nil
	})
	rtest.OK(t, err)
	rtest.Assert(t, reached, "%v is not part of the fixture", failOn)
	rtest.Assert(t, len(fixture.finished) > 0, "no directory is completed before %v", failOn)
	slices.Sort(fixture.finished)
	return fixture
}

func (f *resumeTestFixture) allFiles() []string {
	return slices.Sorted(maps.Keys(f.files))
}

// split separates the files of directories completed before the interruption
// from those that have to be read again.
func (f *resumeTestFixture) split() (resumed, read []string, resumedBytes uint64) {
	for _, name := range f.allFiles() {
		if slices.Contains(f.finished, path.Dir(name)) {
			resumed = append(resumed, name)
			resumedBytes += f.files[name]
		} else {
			read = append(read, name)
		}
	}
	return resumed, read, resumedBytes
}

// resumeTestFS records which files are opened for reading. A non-nil error of
// beforeRead fails the opening.
type resumeTestFS struct {
	fs.FS
	beforeRead func(name string) error

	mu   sync.Mutex
	read map[string]struct{}
}

func newResumeTestFS(beforeRead func(name string) error) *resumeTestFS {
	return &resumeTestFS{beforeRead: beforeRead, read: make(map[string]struct{})}
}

func (f *resumeTestFS) OpenFile(name string, flag int, metadataOnly bool) (fs.File, error) {
	file, err := f.FS.OpenFile(name, flag, metadataOnly)
	if err != nil {
		return nil, err
	}
	return &resumeTestFile{File: file, owner: f, name: name}, nil
}

func (f *resumeTestFS) readFiles(fixture *resumeTestFixture) []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	read := []string{}
	for name := range f.read {
		if _, ok := fixture.files[name]; ok {
			read = append(read, name)
		}
	}
	slices.Sort(read)
	return read
}

type resumeTestFile struct {
	fs.File
	owner *resumeTestFS
	name  string
}

func (f *resumeTestFile) MakeReadable() error {
	if f.owner.beforeRead != nil {
		if err := f.owner.beforeRead(f.name); err != nil {
			return err
		}
	}

	f.owner.mu.Lock()
	f.owner.read[resumeTestSnapshotPath(f.name)] = struct{}{}
	f.owner.mu.Unlock()
	return f.File.MakeReadable()
}

func testRunResumeBackup(t testing.TB, env *testEnvironment, opts BackupOptions, gopts global.Options, testFS *resumeTestFS) (stdout, stderr string, err error) {
	backupFSTestHook = func(base fs.FS) fs.FS {
		testFS.FS = base
		return testFS
	}
	defer func() {
		backupFSTestHook = nil
	}()

	opts.GroupBy = data.SnapshotGroupByOptions{Host: true, Path: true}
	outBuf, errBuf, err := withCaptureStdoutStderr(t, gopts, func(ctx context.Context, gopts global.Options) error {
		return runBackup(ctx, opts, gopts, gopts.Term, []string{env.testdata})
	})
	return outBuf.String(), errBuf.String(), err
}

type resumeTestStats struct {
	FilesNew            uint   `json:"files_new"`
	FilesChanged        uint   `json:"files_changed"`
	FilesUnmodified     uint   `json:"files_unmodified"`
	DirsNew             uint   `json:"dirs_new"`
	DirsChanged         uint   `json:"dirs_changed"`
	DirsUnmodified      uint   `json:"dirs_unmodified"`
	TotalFilesProcessed uint   `json:"total_files_processed"`
	TotalBytesProcessed uint64 `json:"total_bytes_processed"`
}

type resumeTestMessage struct {
	resumeTestStats
	MessageType  string  `json:"message_type"`
	Action       string  `json:"action"`
	Item         string  `json:"item"`
	FilesResumed *uint64 `json:"files_resumed"`
	BytesResumed *uint64 `json:"bytes_resumed"`
	SnapshotID   string  `json:"snapshot_id"`
}

type resumeTestOutput struct {
	summary  *resumeTestMessage
	statuses []resumeTestMessage
	actions  map[string]string
}

// parseResumeTestOutput fails on everything restic-wrapper rejects: a line that
// is not JSON, an unknown message_type and an unknown verbose_status action.
func parseResumeTestOutput(t testing.TB, output string) resumeTestOutput {
	t.Helper()
	messageTypes := []string{"status", "verbose_status", "summary", "error", "excluded_item"}
	actions := []string{"new", "unchanged", "modified", "scan_finished"}

	rtest.Assert(t, !strings.Contains(output, resumeTestLine), "JSON output contains %q:\n%s", resumeTestLine, output)

	out := resumeTestOutput{actions: make(map[string]string)}
	for line := range strings.SplitSeq(output, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var msg resumeTestMessage
		err := json.Unmarshal([]byte(line), &msg)
		rtest.Assert(t, err == nil, "line %q is not JSON: %v", line, err)
		rtest.Assert(t, slices.Contains(messageTypes, msg.MessageType), "unknown message_type in %q", line)

		switch msg.MessageType {
		case "verbose_status":
			rtest.Assert(t, slices.Contains(actions, msg.Action), "unknown action in %q", line)
			out.actions[msg.Item] = msg.Action
		case "status":
			out.statuses = append(out.statuses, msg)
		case "summary":
			rtest.Assert(t, out.summary == nil, "second summary %q", line)
			out.summary = &msg
		}
	}
	return out
}

func (o resumeTestOutput) assertNothingResumed(t testing.TB) {
	t.Helper()
	rtest.Assert(t, o.summary != nil, "missing summary")
	rtest.Assert(t, o.summary.FilesResumed == nil && o.summary.BytesResumed == nil,
		"summary reports resumed files: %v / %v", o.summary.FilesResumed, o.summary.BytesResumed)
	for _, status := range o.statuses {
		rtest.Assert(t, status.FilesResumed == nil && status.BytesResumed == nil,
			"status reports resumed files: %v / %v", status.FilesResumed, status.BytesResumed)
	}
}

func resumeTestGopts(gopts global.Options, jsonOutput bool, verbosity uint) global.Options {
	gopts.Quiet = false
	gopts.JSON = jsonOutput
	gopts.Verbosity = verbosity
	return gopts
}

type resumeTestCase struct {
	env     *testEnvironment
	key     cipher.AEAD
	journal string
	failOn  string
	fixture *resumeTestFixture
	opts    BackupOptions
}

func setupResumeTest(t *testing.T) (*resumeTestCase, func()) {
	env, cleanup := withTestEnvironment(t)
	// at the default 10 updates per second these backups end before the first
	// status line
	t.Setenv("RESTIC_PROGRESS_FPS", "60")
	testSetupBackupData(t, env)

	repoID, key := testResumeRepository(t, env.gopts)
	failOn := filepath.Join(env.testdata, "0", "tests")
	return &resumeTestCase{
		env:     env,
		key:     key,
		journal: resumeTestJournal(env, repoID, resumeTestHost),
		failOn:  failOn,
		fixture: newResumeTestFixture(t, env.testdata, failOn),
		opts:    BackupOptions{Host: resumeTestHost},
	}, cleanup
}

// seed stores the same files under another host and returns the statistics
// and the tree of this uninterrupted run. Without a tick, an interrupted run
// stores neither its tree packs nor an index, so the trees it records are only
// found again when identical ones are already stored.
func (tc *resumeTestCase) seed(t testing.TB) (resumeTestStats, restic.ID) {
	stdout, _, err := testRunResumeBackup(t, tc.env, BackupOptions{Host: "seed"}, resumeTestGopts(tc.env.gopts, true, 0), newResumeTestFS(nil))
	rtest.OK(t, err)
	out := parseResumeTestOutput(t, stdout)
	out.assertNothingResumed(t)
	rtest.Equals(t, uint(len(tc.fixture.files)), out.summary.FilesNew)
	return out.summary.resumeTestStats, tc.testdataTree(t, testListSnapshots(t, tc.env.gopts, 1)[0])
}

// testdataTree returns the tree of the backed up directory. The trees of its
// parents differ between runs, because restic creates its temporary pack
// files in one of them.
func (tc *resumeTestCase) testdataTree(t testing.TB, id restic.ID) restic.ID {
	t.Helper()
	sn := testLoadSnapshot(t, tc.env.gopts, id)
	var tree *restic.ID
	err := withTermStatus(t, tc.env.gopts, func(ctx context.Context, gopts global.Options) error {
		printer := progress.NewTerminalPrinter(gopts.JSON, gopts.Verbosity, gopts.Term)
		ctx, repo, unlock, err := openWithReadLock(ctx, gopts, false, printer)
		if err != nil {
			return err
		}
		defer unlock()

		if err := repo.LoadIndex(ctx, restic.NoopTerminalCounterFactory); err != nil {
			return err
		}
		tree, err = data.FindTreeDirectory(ctx, repo, sn.Tree, resumeTestSnapshotPath(tc.env.testdata))
		return err
	})
	rtest.OK(t, err)
	return *tree
}

func assertResumeTestInterrupted(t testing.TB, err error, stderr string) {
	t.Helper()
	rtest.Assert(t, err != nil && strings.Contains(err.Error(), "simulated interruption"),
		"unexpected error %v, stderr:\n%s", err, stderr)
}

// failingFS fails the backup at the directory failOn once this run recorded
// every directory before it, so that no file is still being saved when the
// fatal error cancels the backup. A blob save that sees the cancelled context
// races with fileSaver.saveFile and can replace the error with
// context.Canceled, with or without a journal.
//
// The first directory is opened after the journal was loaded and compacted,
// and before any directory is finished: from then on the journal only grows.
func (tc *resumeTestCase) failingFS(t testing.TB) *resumeTestFS {
	var once sync.Once
	var offset int64
	return newResumeTestFS(func(name string) error {
		once.Do(func() { offset = resumeTestJournalSize(tc.journal) })
		if name != tc.failOn {
			return nil
		}
		waitForResumeTestDirs(t, tc.journal, tc.key, tc.fixture.finished, offset)
		return errors.Fatalf("%v: simulated interruption", name)
	})
}

func (tc *resumeTestCase) interrupt(t testing.TB) {
	t.Helper()
	snapshots := len(testRunList(t, tc.env.gopts, "snapshots"))

	stdout, stderr, err := testRunResumeBackup(t, tc.env, tc.opts, resumeTestGopts(tc.env.gopts, true, 2), tc.failingFS(t))
	assertResumeTestInterrupted(t, err, stderr)
	parseResumeTestOutput(t, stdout)
	parseResumeTestOutput(t, stderr)
	testListSnapshots(t, tc.env.gopts, snapshots)

	state := resumeTestDirState(t, filepath.Dir(tc.journal))
	rtest.Equals(t, []string{filepath.Base(tc.journal), filepath.Base(tc.journal) + ".lock"}, slices.Sorted(maps.Keys(state)))

	want := make(map[string]int)
	for _, dir := range tc.fixture.finished {
		want[dir] = 1
	}
	dirs, others := resumeTestDirRecords(readResumeTestJournal(t, tc.journal, tc.key))
	rtest.Equals(t, want, dirs)
	rtest.Equals(t, 0, others, "files records need a tick, none ran")
}

func (tc *resumeTestCase) interruptAgainInTextMode(t testing.TB) string {
	t.Helper()
	stdout, stderr, err := testRunResumeBackup(t, tc.env, tc.opts, resumeTestGopts(tc.env.gopts, false, 1), tc.failingFS(t))
	assertResumeTestInterrupted(t, err, stderr)
	return stdout
}

func (tc *resumeTestCase) assertJournalRemoved(t testing.TB) {
	t.Helper()
	rtest.Equals(t, map[string]string{}, resumeTestDirState(t, filepath.Dir(tc.journal)))
}

func TestBackupResumeWithoutStoredTreesReadsAllFiles(t *testing.T) {
	tc, cleanup := setupResumeTest(t)
	defer cleanup()

	tc.interrupt(t)

	stdout := tc.interruptAgainInTextMode(t)
	rtest.Assert(t, !strings.Contains(stdout, resumeTestLine), "announced a journal without stored trees:\n%s", stdout)

	testFS := newResumeTestFS(nil)
	stdout, stderr, err := testRunResumeBackup(t, tc.env, tc.opts, resumeTestGopts(tc.env.gopts, true, 0), testFS)
	rtest.OK(t, err)
	rtest.Equals(t, "", stderr)

	out := parseResumeTestOutput(t, stdout)
	out.assertNothingResumed(t)
	rtest.Equals(t, uint(len(tc.fixture.files)), out.summary.FilesNew)
	rtest.Equals(t, tc.fixture.allFiles(), testFS.readFiles(tc.fixture))

	tc.assertJournalRemoved(t)
	testListSnapshots(t, tc.env.gopts, 1)
	testRunCheck(t, tc.env.gopts)
}

func TestBackupResumeReusesTreesOfInterruptedRun(t *testing.T) {
	tc, cleanup := setupResumeTest(t)
	defer cleanup()

	seedStats, seedTree := tc.seed(t)
	tc.interrupt(t)

	stdout := tc.interruptAgainInTextMode(t)
	want := fmt.Sprintf("%s: %d directories and 0 files available\n", resumeTestLine, len(tc.fixture.finished))
	rtest.Assert(t, strings.Contains(stdout, want), "missing %q in:\n%s", want, stdout)

	testFS := newResumeTestFS(nil)
	stdout, stderr, err := testRunResumeBackup(t, tc.env, tc.opts, resumeTestGopts(tc.env.gopts, true, 2), testFS)
	rtest.OK(t, err)
	rtest.Equals(t, "", stderr)

	out := parseResumeTestOutput(t, stdout)
	resumed, read, resumedBytes := tc.fixture.split()
	rtest.Assert(t, out.summary != nil, "missing summary")
	rtest.Equals(t, seedStats, out.summary.resumeTestStats)
	rtest.Assert(t, out.summary.FilesResumed != nil && *out.summary.FilesResumed == uint64(len(resumed)),
		"files_resumed is %v, want %d", out.summary.FilesResumed, len(resumed))
	rtest.Assert(t, out.summary.BytesResumed != nil && *out.summary.BytesResumed == resumedBytes,
		"bytes_resumed is %v, want %d", out.summary.BytesResumed, resumedBytes)
	for _, status := range out.statuses {
		rtest.Assert(t, status.FilesResumed == nil || *status.FilesResumed <= uint64(len(resumed)),
			"status reports more than %d resumed files", len(resumed))
	}
	for _, name := range tc.fixture.allFiles() {
		rtest.Equals(t, "new", out.actions[name], name)
	}
	rtest.Equals(t, read, testFS.readFiles(tc.fixture))

	id, err := restic.ParseID(out.summary.SnapshotID)
	rtest.OK(t, err)
	rtest.Equals(t, seedTree, tc.testdataTree(t, id), "resumed snapshot differs from a full read")

	tc.assertJournalRemoved(t)
	testListSnapshots(t, tc.env.gopts, 2)
	testRunCheck(t, tc.env.gopts)
}

func TestBackupResumeJournalUnusedByForceDryRunNoCache(t *testing.T) {
	tc, cleanup := setupResumeTest(t)
	defer cleanup()

	seedStats, _ := tc.seed(t)
	tc.interrupt(t)
	journalState := resumeTestDirState(t, filepath.Dir(tc.journal))

	for _, test := range []struct {
		name    string
		opts    BackupOptions
		noCache bool
	}{
		{name: "dry-run", opts: BackupOptions{Host: resumeTestHost, DryRun: true}},
		{name: "no-cache", opts: BackupOptions{Host: resumeTestHost}, noCache: true},
		{name: "force", opts: BackupOptions{Host: resumeTestHost, Force: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			gopts := resumeTestGopts(tc.env.gopts, true, 0)
			gopts.NoCache = test.noCache
			testFS := newResumeTestFS(nil)
			stdout, stderr, err := testRunResumeBackup(t, tc.env, test.opts, gopts, testFS)
			rtest.OK(t, err)
			rtest.Equals(t, "", stderr)

			out := parseResumeTestOutput(t, stdout)
			out.assertNothingResumed(t)
			rtest.Equals(t, seedStats, out.summary.resumeTestStats)
			rtest.Equals(t, tc.fixture.allFiles(), testFS.readFiles(tc.fixture))
			rtest.Equals(t, journalState, resumeTestDirState(t, filepath.Dir(tc.journal)))
		})
	}

	testRunCheck(t, tc.env.gopts)

	stdout, _, err := testRunResumeBackup(t, tc.env, tc.opts, resumeTestGopts(tc.env.gopts, false, 1), newResumeTestFS(nil))
	rtest.OK(t, err)
	want := fmt.Sprintf("%s: %d directories and 0 files available\n", resumeTestLine, len(tc.fixture.finished))
	rtest.Assert(t, strings.Contains(stdout, want), "missing %q in:\n%s", want, stdout)
	tc.assertJournalRemoved(t)
	testListSnapshots(t, tc.env.gopts, 4)
	testRunCheck(t, tc.env.gopts)
}

func TestBackupResumeSweepsExpiredJournals(t *testing.T) {
	env, cleanup := withTestEnvironment(t)
	defer cleanup()
	testSetupBackupData(t, env)

	repoID, _ := testResumeRepository(t, env.gopts)
	dir := filepath.Join(env.cache, repoID, "resume")
	rtest.OK(t, os.MkdirAll(dir, 0700))

	const day = 24 * time.Hour
	now := time.Now()
	for name, age := range map[string]time.Duration{
		"expired":        31 * day,
		"expired.lock":   31 * day,
		"recent":         29 * day,
		"recent.lock":    31 * day,
		"abandoned.lock": 31 * day,
		"orphaned.lock":  day,
	} {
		rtest.OK(t, os.WriteFile(filepath.Join(dir, name), []byte("orphan"), 0600))
		rtest.OK(t, os.Chtimes(filepath.Join(dir, name), now.Add(-age), now.Add(-age)))
	}
	orphans := resumeTestDirState(t, dir)

	opts := BackupOptions{Host: resumeTestHost}
	dryRun := opts
	dryRun.DryRun = true
	_, _, err := testRunResumeBackup(t, env, dryRun, env.gopts, newResumeTestFS(nil))
	rtest.OK(t, err)
	rtest.Equals(t, orphans, resumeTestDirState(t, dir))

	_, _, err = testRunResumeBackup(t, env, opts, env.gopts, newResumeTestFS(nil))
	rtest.OK(t, err)
	rtest.Equals(t, []string{"orphaned.lock", "recent", "recent.lock"}, slices.Sorted(maps.Keys(resumeTestDirState(t, dir))))
}
