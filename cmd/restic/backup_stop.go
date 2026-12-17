package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/restic/restic/internal/debug"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/global"
	"github.com/restic/restic/internal/restic"
)

// stopOnInputClose calls stop once input ends. It lets a parent process stop
// a backup without signals, which Windows cannot send to it.
func stopOnInputClose(input io.Reader, stop func()) {
	go func() {
		_, err := io.Copy(io.Discard, input)
		debug.Log("stdin closed: %v", err)
		stop()
	}()
}

// checkStopInput rejects a stdin that cannot stay open, such as /dev/null, a
// terminal or a file, which would stop the backup as soon as it starts.
func checkStopInput(input io.Reader) error {
	file, ok := input.(*os.File)
	if !ok {
		return nil
	}
	fi, err := file.Stat()
	if err != nil {
		return errors.Fatalf("--stop-on-stdin-close: unable to inspect stdin: %v", err)
	}
	if fi.Mode()&(os.ModeNamedPipe|os.ModeSocket) == 0 {
		return errors.Fatal("--stop-on-stdin-close needs stdin to be a pipe that stays open until the backup should stop")
	}
	return nil
}

var errStopTimedOut = errors.New("--stop-timeout ran out before its progress was saved")

// stopPhases end a stopped backup step by step. Each phase only runs if the
// backup did not end because of the previous one.
type stopPhases struct {
	abandonUploads, cancel, exit func()
}

// boundStop makes a backup end within timeout once stop is closed. The uploads
// get a third of it, which leaves most of the rest to save the index and a
// sixth to remove the lock. No phase runs after the returned function returned,
// which never happens while the exit phase ends the process.
func boundStop(stop <-chan struct{}, timeout time.Duration, phases stopPhases) (finish func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runStopPhases(ctx, stop, timeout, phases)
	}()
	return func() {
		cancel()
		<-done
	}
}

func runStopPhases(ctx context.Context, stop <-chan struct{}, timeout time.Duration, phases stopPhases) {
	select {
	case <-stop:
	case <-ctx.Done():
		return
	}
	if timeout == 0 {
		return
	}

	requested := time.Now()
	for _, phase := range []struct {
		after time.Duration
		run   func()
	}{
		{timeout / 3, phases.abandonUploads},
		{timeout / 6 * 5, phases.cancel},
		{timeout, phases.exit},
	} {
		select {
		case <-time.After(time.Until(requested.Add(phase.after))):
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			return
		}
		debug.Log("backup still running %v after it was stopped", phase.after)
		phase.run()
	}
}

// boundFinish gives a backup that finished although it was stopped another
// timeout to end, then calls exit: the parent process may no longer read the
// summary, or the backend may not answer when the lock is removed.
func boundFinish(stop <-chan struct{}, timeout time.Duration, exit func()) {
	if timeout == 0 {
		return
	}
	go func() {
		<-stop
		time.Sleep(timeout)
		debug.Log("finished backup still running %v after it was stopped", timeout)
		exit()
	}()
}

const exitMessageDelay = 500 * time.Millisecond

// exitSoon ends the process of a stopped backup if its last messages cannot be
// written, because the parent process no longer reads stdout or stderr.
func exitSoon() {
	time.AfterFunc(exitMessageDelay, func() { Exit(130) })
}

func exitStopTimedOut(gopts global.Options) {
	exitSoon()
	printExitError(gopts, 130, fmt.Sprintf("backup %v, exiting because --stop-timeout ran out", restic.ErrStopped))
	Exit(130)
}

// stopError names the timeout as the reason for err if it cancelled ctx.
func stopError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) && errors.Is(context.Cause(ctx), errStopTimedOut) {
		debug.Log("stop timed out: %v", err)
		return fmt.Errorf("backup %w: %w", restic.ErrStopped, errStopTimedOut)
	}
	return err
}
