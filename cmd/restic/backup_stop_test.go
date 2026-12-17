package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/global"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
)

func TestCleanupHandlerStopsOnFirstSignal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stopped := make(chan struct{})
	restore := stopOnFirstSignal(func() { close(stopped) })
	defer restore()

	signals := make(chan os.Signal, 1)
	go cleanupHandler(signals, cancel, io.Discard)

	signals <- syscall.SIGTERM
	<-stopped
	rtest.OK(t, ctx.Err())

	signals <- syscall.SIGTERM
	<-ctx.Done()
}

type heldWriter struct {
	release chan struct{}
}

func (w heldWriter) Write(p []byte) (int, error) {
	<-w.release
	return len(p), nil
}

func TestCleanupHandlerStopsBeforeWriting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stopped := make(chan struct{})
	restore := stopOnFirstSignal(func() { close(stopped) })
	defer restore()

	stderr := heldWriter{release: make(chan struct{})}
	signals := make(chan os.Signal, 1)
	go cleanupHandler(signals, cancel, stderr)

	signals <- syscall.SIGTERM
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the stop waits for stderr")
	}
	close(stderr.release)

	signals <- syscall.SIGTERM
	<-ctx.Done()
}

func TestCleanupHandlerCancelsOnceRestored(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	restore := stopOnFirstSignal(func() { t.Error("stop was called after it was unregistered") })
	restore()

	signals := make(chan os.Signal, 1)
	go cleanupHandler(signals, cancel, io.Discard)

	signals <- syscall.SIGINT
	<-ctx.Done()
}

func TestStopOnInputClose(t *testing.T) {
	r, w := io.Pipe()
	stopped := make(chan struct{})
	stopOnInputClose(r, func() { close(stopped) })

	_, err := w.Write([]byte("ignored"))
	rtest.OK(t, err)
	select {
	case <-stopped:
		t.Fatal("stopped while stdin is still open")
	default:
	}

	rtest.OK(t, w.Close())
	<-stopped
}

func TestBackupCheckStopOptions(t *testing.T) {
	withPassword := global.Options{Password: "secret"}
	for _, test := range []struct {
		name  string
		opts  BackupOptions
		gopts global.Options
		args  []string
		err   string
	}{
		{name: "files", opts: BackupOptions{StopOnStdinClose: true}, gopts: withPassword, args: []string{"dir"}},
		{name: "graceful-stop", opts: BackupOptions{GracefulStop: true}, gopts: withPassword, args: []string{"dir"}},
		{name: "stdin", opts: BackupOptions{StopOnStdinClose: true, Stdin: true}, gopts: withPassword, err: "cannot be continued"},
		{name: "graceful-stop-stdin", opts: BackupOptions{GracefulStop: true, Stdin: true}, gopts: withPassword, err: "cannot be continued"},
		{name: "stdin-from-command", opts: BackupOptions{StopOnStdinClose: true, StdinCommand: true}, gopts: withPassword, args: []string{"cmd"}, err: "cannot be continued"},
		{name: "graceful-stop-stdin-from-command", opts: BackupOptions{GracefulStop: true, StdinCommand: true}, gopts: withPassword, args: []string{"cmd"}, err: "cannot be continued"},
		{name: "files-from", opts: BackupOptions{StopOnStdinClose: true, FilesFrom: []string{"-"}}, gopts: withPassword, err: "files to back up are read from stdin"},
		{name: "files-from-raw", opts: BackupOptions{StopOnStdinClose: true, FilesFromRaw: []string{"-"}}, gopts: withPassword, err: "files to back up are read from stdin"},
		{name: "password", opts: BackupOptions{StopOnStdinClose: true}, args: []string{"dir"}, err: "password is read from stdin"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.opts.Check(test.gopts, test.args)
			if test.err == "" {
				rtest.OK(t, err)
				return
			}
			rtest.Assert(t, err != nil && strings.Contains(err.Error(), test.err), "want error containing %q, got %v", test.err, err)
		})
	}
}

func TestBackupStopOnStdinClose(t *testing.T) {
	env, cleanup := withTestEnvironment(t)
	defer cleanup()

	testSetupBackupData(t, env)
	opts := BackupOptions{StopOnStdinClose: true, GroupBy: data.SnapshotGroupByOptions{Host: true, Path: true}}
	err := withTermStatusRaw(io.NopCloser(strings.NewReader("")), &logOutputter{t: t}, &logOutputter{t: t}, env.gopts, func(ctx context.Context, gopts global.Options) error {
		return runBackup(ctx, opts, gopts, gopts.Term, []string{env.testdata})
	})
	rtest.Assert(t, errors.Is(err, restic.ErrStopped), "backup returned %v", err)

	testListSnapshots(t, env.gopts, 0)
	testRunCheck(t, env.gopts)

	testRunBackup(t, "", []string{env.testdata}, BackupOptions{}, env.gopts)
	testListSnapshots(t, env.gopts, 1)
	testRunCheck(t, env.gopts)
}

func TestCheckStopInput(t *testing.T) {
	r, w, err := os.Pipe()
	rtest.OK(t, err)
	defer func() { _ = r.Close(); _ = w.Close() }()
	rtest.OK(t, checkStopInput(r))
	rtest.OK(t, checkStopInput(strings.NewReader("")))

	devNull, err := os.Open(os.DevNull)
	rtest.OK(t, err)
	defer func() { _ = devNull.Close() }()
	rtest.Assert(t, checkStopInput(devNull) != nil, "%v accepted as stdin", os.DevNull)

	file, err := os.Create(filepath.Join(t.TempDir(), "stdin"))
	rtest.OK(t, err)
	defer func() { _ = file.Close() }()
	rtest.Assert(t, checkStopInput(file) != nil, "a regular file accepted as stdin")
}
