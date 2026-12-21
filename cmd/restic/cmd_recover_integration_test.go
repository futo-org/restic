package main

import (
	"context"
	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/restic"
	"github.com/restic/restic/internal/ui/progress"
	"testing"

	"github.com/restic/restic/internal/global"
	rtest "github.com/restic/restic/internal/test"
)

func testRunRecover(t testing.TB, gopts global.Options) {
	rtest.OK(t, withTermStatus(t, gopts, func(ctx context.Context, gopts global.Options) error {
		return runRecover(context.TODO(), gopts, gopts.Term)
	}))
}

func TestRecover(t *testing.T) {
	env, cleanup := withTestEnvironment(t)
	// must list index more than once
	env.gopts.BackendTestHook = nil
	defer cleanup()

	testSetupBackupData(t, env)

	// create backup and forget it afterwards
	testRunBackup(t, "", []string{env.testdata}, BackupOptions{}, env.gopts)
	ids := testListSnapshots(t, env.gopts, 1)
	sn := testLoadSnapshot(t, env.gopts, ids[0])
	testRunForget(t, env.gopts, ForgetOptions{}, ids[0].String())
	testListSnapshots(t, env.gopts, 0)

	testRunRecover(t, env.gopts)
	ids = testListSnapshots(t, env.gopts, 1)
	testRunCheck(t, env.gopts)
	// check that the root tree is included in the snapshot
	rtest.OK(t, withTermStatus(t, env.gopts, func(ctx context.Context, gopts global.Options) error {
		return runCat(context.TODO(), gopts, []string{"tree", ids[0].String() + ":" + sn.Tree.Str()}, gopts.Term)
	}))
}

func TestRecoverSkipsRootWithMissingFileData(t *testing.T) {
	env, cleanup := withTestEnvironment(t)
	defer cleanup()
	env.gopts.BackendTestHook = nil
	testRunInit(t, env.gopts)
	rtest.OK(t, withTermStatus(t, env.gopts, func(ctx context.Context, gopts global.Options) error {
		printer := progress.NewTerminalPrinter(false, gopts.Verbosity, gopts.Term)
		ctx, repo, unlock, err := openWithExclusiveLock(ctx, gopts, false, printer)
		if err != nil {
			return err
		}
		defer unlock()
		return repo.WithBlobUploader(ctx, func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
			child := data.NewTreeWriter(uploader)
			if err := child.AddNode(&data.Node{Name: "missing", Type: data.NodeTypeFile, Size: 4, Content: restic.IDs{restic.Hash([]byte("lost"))}}); err != nil {
				return err
			}
			id, err := child.Finalize(ctx)
			if err != nil {
				return err
			}
			root := data.NewTreeWriter(uploader)
			if err := root.AddNode(&data.Node{Name: "folder", Type: data.NodeTypeDir, Subtree: &id}); err != nil {
				return err
			}
			_, err = root.Finalize(ctx)
			return err
		})
	}))
	testRunRecover(t, env.gopts)
	testListSnapshots(t, env.gopts, 0)
	_, _, err := testRunCheckOutput(t, env.gopts, false)
	rtest.OK(t, err)
}
