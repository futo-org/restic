package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/global"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
	"github.com/spf13/pflag"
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
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stopped := make(chan struct{})
		defer stopOnFirstSignal(func() { close(stopped) })()

		stderr := heldWriter{release: make(chan struct{})}
		defer close(stderr.release)
		signals := make(chan os.Signal, 1)
		go cleanupHandler(signals, cancel, stderr)

		signals <- syscall.SIGTERM
		synctest.Wait()
		select {
		case <-stopped:
		default:
			t.Fatal("the stop waits for stderr")
		}
		rtest.OK(t, ctx.Err())
		signals <- syscall.SIGINT
		synctest.Wait()
		rtest.Equals(t, context.Canceled, ctx.Err(), "the second signal waits for stderr")
	})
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
		{name: "stop-timeout", opts: BackupOptions{StopOnStdinClose: true, StopTimeout: time.Second}, gopts: withPassword, args: []string{"dir"}},
		{name: "stop-timeout-without-stop", opts: BackupOptions{StopTimeout: time.Second}, gopts: withPassword, args: []string{"dir"}},
		{name: "stop-timeout-zero", opts: BackupOptions{GracefulStop: true, StopTimeout: 0}, gopts: withPassword, args: []string{"dir"}},
		{name: "stop-timeout-negative", opts: BackupOptions{GracefulStop: true, StopTimeout: -time.Nanosecond}, gopts: withPassword, args: []string{"dir"}, err: "must not be negative"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.opts.Check(test.gopts, test.args)
			if test.err == "" {
				rtest.OK(t, err)
				return
			}
			rtest.Assert(t, err != nil && strings.Contains(err.Error(), test.err), "want error containing %q, got %v", test.err, err)
			rtest.Assert(t, errors.IsFatal(err), "%v is not fatal", err)
		})
	}
}

func TestBackupStopTimeoutFlag(t *testing.T) {
	var opts BackupOptions
	flags := pflag.NewFlagSet("backup", pflag.ContinueOnError)
	opts.AddFlags(flags)
	rtest.Equals(t, 15*time.Second, opts.StopTimeout)
	rtest.OK(t, flags.Parse([]string{"--stop-timeout", "1m30s"}))
	rtest.Equals(t, 90*time.Second, opts.StopTimeout)
}

func TestBoundStopPhases(t *testing.T) {
	const stopAfter = time.Hour
	for _, test := range []struct {
		name        string
		timeout     time.Duration
		finishAfter time.Duration
		want        []string
	}{
		{"hangs", 15 * time.Second, 20 * time.Second, []string{"abandon 5s", "cancel 12.5s", "exit 15s"}},
		{"finishes before the stop", 15 * time.Second, -time.Minute, nil},
		{"finishes its uploads", 15 * time.Second, 4 * time.Second, nil},
		{"saves its index", 15 * time.Second, 12 * time.Second, []string{"abandon 5s"}},
		{"removes its lock", 15 * time.Second, 14 * time.Second, []string{"abandon 5s", "cancel 12.5s"}},
		{"unbounded", 0, 24 * time.Hour, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				requested := time.Now().Add(stopAfter)
				stop := newBackupStop()
				time.AfterFunc(stopAfter, stop.request)

				var ran []string
				phase := func(name string) func() {
					return func() { ran = append(ran, fmt.Sprintf("%v %v", name, time.Since(requested))) }
				}
				finish := boundStop(stop, test.timeout, stopPhases{
					abandonUploads: phase("abandon"),
					cancel:         phase("cancel"),
					exit:           phase("exit"),
				})

				time.Sleep(stopAfter + test.finishAfter)
				finish()
				finish()
				time.Sleep(24 * time.Hour)
				rtest.Equals(t, test.want, ran)
			})
		})
	}
}

func TestBoundFinishKeepsStopDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 15 * time.Second
		stop := newBackupStop()
		finish := boundStop(stop, timeout, stopPhases{
			abandonUploads: func() {},
			cancel:         func() {},
			exit:           func() { t.Error("timed out before the snapshot was saved") },
		})
		requested := time.Now()
		stop.request()
		time.Sleep(14 * time.Second)
		finish()

		// Only one second remains for the summary and unlock.
		exited := make(chan time.Duration, 1)
		boundFinish(stop, timeout, func() { exited <- time.Since(requested) })
		rtest.Equals(t, timeout, <-exited)
	})
}

func TestBoundStopFinishWaitsForExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stop := newBackupStop()
		stop.request()
		exiting, exited := make(chan struct{}), false
		finish := boundStop(stop, time.Second, stopPhases{
			abandonUploads: func() {},
			cancel:         func() {},
			exit: func() {
				close(exiting)
				time.Sleep(time.Second)
				exited = true
			},
		})
		<-exiting
		finish()
		rtest.Assert(t, exited, "the backup could return while the process was exiting")
	})
}

func TestStopError(t *testing.T) {
	cancelled := errors.Fatalf("unable to save snapshot: %v", fmt.Errorf("error flushing repository: %w", context.Canceled))
	stopped := fmt.Errorf("backup %w", restic.ErrStopped)
	failed := errors.New("403")

	for _, test := range []struct {
		name  string
		cause error
		err   error
		want  string
	}{
		{"cancelled by the timeout", errStopTimedOut, cancelled, "backup stopped before completion: --stop-timeout ran out before its progress was saved"},
		{"progress saved before the timeout", errStopTimedOut, stopped, "backup stopped before completion"},
		{"failure before the timeout", errStopTimedOut, failed, "403"},
		{"second signal", nil, cancelled, cancelled.Error()},
		{"finished", errStopTimedOut, nil, "<nil>"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			cancel(test.cause)
			err := stopError(ctx, test.err)
			rtest.Equals(t, test.want, fmt.Sprint(err))
			rtest.Equals(t, strings.HasPrefix(test.want, "backup stopped"), errors.Is(err, restic.ErrStopped), "is a stop")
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
