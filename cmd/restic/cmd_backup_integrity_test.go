package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/restic/restic/internal/backend"
	"github.com/restic/restic/internal/global"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
)

type failedBackupWrite struct {
	backend.Backend
	kind  backend.FileType
	tree  bool
	phase string
	hit   atomic.Bool
}

func (b *failedBackupWrite) Save(ctx context.Context, h backend.Handle, rd backend.RewindReader) error {
	if h.Type != b.kind || (b.kind == backend.PackFile && h.IsMetadata != b.tree) {
		return b.Backend.Save(ctx, h, rd)
	}
	b.hit.Store(true)
	switch b.phase {
	case "before":
		return fmt.Errorf("backend cancelled: %w", context.Canceled)
	case "during":
		if _, err := io.CopyN(io.Discard, rd, rd.Length()/2); err != nil {
			return err
		}
		return io.ErrUnexpectedEOF
	case "after":
		if err := b.Backend.Save(ctx, h, rd); err != nil {
			return err
		}
		return context.DeadlineExceeded
	}
	panic("invalid phase")
}

func verifyBackupContents(t *testing.T, opts global.Options, id restic.ID, value string) {
	t.Helper()
	opts.CacheDir = t.TempDir()
	target := t.TempDir()
	testRunRestore(t, opts, target, id.String())
	content, err := os.ReadFile(filepath.Join(target, "testdata", "folder", "item"))
	if value == "" {
		rtest.Assert(t, os.IsNotExist(err), "unexpected restored file: %v", err)
	} else {
		rtest.OK(t, err)
		rtest.Equals(t, value, string(content))
	}
	content, err = os.ReadFile(filepath.Join(target, "testdata", "keep"))
	rtest.OK(t, err)
	rtest.Equals(t, "keep", string(content))
}

func TestBackupWriteIntegrity(t *testing.T) {
	for _, file := range []struct {
		name string
		kind backend.FileType
		tree bool
	}{
		{"data", backend.PackFile, false},
		{"tree", backend.PackFile, true},
		{"index", backend.IndexFile, false},
		{"snapshot", backend.SnapshotFile, false},
	} {
		for _, phase := range []string{"before", "during", "after"} {
			for _, prior := range []bool{false, true} {
				for _, change := range []string{"same", "modified", "deleted"} {
					for _, fresh := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s/%s/parent=%v/%s/fresh-cache=%v", file.name, phase, prior, change, fresh), func(t *testing.T) {
							checkBackupWrite(t, &failedBackupWrite{kind: file.kind, tree: file.tree, phase: phase}, prior, fresh, change)
						})
					}
				}
			}
		}
	}
}

func checkBackupWrite(t *testing.T, failure *failedBackupWrite, prior, fresh bool, change string) {
	env, cleanup := withTestEnvironment(t)
	defer cleanup()
	testRunInit(t, env.gopts)
	dir := filepath.Join(env.testdata, "folder")
	rtest.OK(t, os.Mkdir(dir, 0700))
	item := filepath.Join(dir, "item")
	rtest.OK(t, os.WriteFile(filepath.Join(env.testdata, "keep"), []byte("keep"), 0600))
	paths := []string{"testdata"}
	known := make(map[restic.ID]string)
	if prior {
		rtest.OK(t, os.WriteFile(item, []byte("before"), 0600))
		testRunBackup(t, env.base, paths, BackupOptions{}, env.gopts)
		known[testListSnapshots(t, env.gopts, 1)[0]] = "before"
	}
	rtest.OK(t, os.WriteFile(item, []byte("pending"), 0600))
	broken := env.gopts

	broken.BackendTestHook = func(be backend.Backend) (backend.Backend, error) {
		failure.Backend = be
		return failure, nil
	}
	err := testRunBackupAssumeFailure(t, env.base, paths, BackupOptions{}, broken)
	rtest.Assert(t, failure.hit.Load() && err != nil, "missing write failure: %v", err)
	// A lost acknowledgement can leave a committed snapshot despite an error.
	if failure.phase == "after" && failure.kind == backend.SnapshotFile {
		for _, id := range testListSnapshots(t, env.gopts, len(known)+1) {
			if _, ok := known[id]; !ok {
				known[id] = "pending"
			}
		}
	}
	testListSnapshots(t, env.gopts, len(known))
	for id, v := range known {
		verifyBackupContents(t, env.gopts, id, v)
	}
	_, _, err = testRunCheckOutput(t, env.gopts, false)
	rtest.OK(t, err)
	want := "pending"
	switch change {
	case "modified":
		want = "changed again"
		rtest.OK(t, os.WriteFile(item, []byte(want), 0600))
	case "deleted":
		want = ""
		rtest.OK(t, os.RemoveAll(dir))
	}
	if fresh {
		env.gopts.CacheDir = t.TempDir()
	}
	testRunBackup(t, env.base, paths, BackupOptions{}, env.gopts)
	var resumed restic.ID
	for _, id := range testListSnapshots(t, env.gopts, len(known)+1) {
		if _, ok := known[id]; !ok {
			resumed = id
		}
	}
	verifyBackupContents(t, env.gopts, resumed, want)
	known[resumed] = want
	testRunBackup(t, env.base, paths, BackupOptions{Force: true}, env.gopts)
	for _, id := range testListSnapshots(t, env.gopts, len(known)+1) {
		if _, ok := known[id]; !ok {
			rtest.Equals(t, testLoadSnapshot(t, env.gopts, id).Tree, testLoadSnapshot(t, env.gopts, resumed).Tree)
		}
	}
	_, _, err = testRunCheckOutput(t, env.gopts, false)
	rtest.OK(t, err)
}

func TestBackupJournalDamageDoesNotChangeSnapshot(t *testing.T) {
	for _, damage := range []string{"missing", "torn", "corrupt"} {
		t.Run(damage, func(t *testing.T) {
			tc, cleanup := setupResumeTest(t)
			defer cleanup()
			_, fullTree := tc.seed(t)
			tc.interrupt(t)
			buf, err := os.ReadFile(tc.journal)
			rtest.OK(t, err)
			switch damage {
			case "missing":
				rtest.OK(t, os.Remove(tc.journal))
			case "torn":
				rtest.OK(t, os.Truncate(tc.journal, int64(len(buf)/2)))
			case "corrupt":
				buf[len(buf)-1] ^= 1
				rtest.OK(t, os.WriteFile(tc.journal, buf, 0600))
			}
			stdout, _, err := testRunResumeBackup(t, tc.env, tc.opts, resumeTestGopts(tc.env.gopts, true, 0), newResumeTestFS(nil))
			rtest.OK(t, err)
			id, err := restic.ParseID(parseResumeTestOutput(t, stdout).summary.SnapshotID)
			rtest.OK(t, err)
			rtest.Equals(t, fullTree, tc.testdataTree(t, id))
			testRunCheck(t, tc.env.gopts)
		})
	}
}
