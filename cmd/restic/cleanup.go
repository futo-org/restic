package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"github.com/restic/restic/internal/debug"
)

func createGlobalContext(stderr io.Writer) context.Context {
	ctx, cancel := context.WithCancel(context.Background())

	ch := make(chan os.Signal, 1)
	go cleanupHandler(ch, cancel, stderr)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)

	return ctx
}

var stopOnSignal atomic.Pointer[func()]

// stopOnFirstSignal makes the first SIGINT or SIGTERM call stop instead of
// cancelling the global context, until the returned function is called. The
// next signal cancels it as usual.
func stopOnFirstSignal(stop func()) func() {
	registered := &stop
	stopOnSignal.Store(registered)
	return func() {
		stopOnSignal.CompareAndSwap(registered, nil)
	}
}

// cleanupHandler handles the SIGINT and SIGTERM signals.
func cleanupHandler(c <-chan os.Signal, cancel context.CancelFunc, stderr io.Writer) {
	s := <-c
	if stop := stopOnSignal.Swap(nil); stop != nil {
		(*stop)()
		// Keep writes to stderr sequential, but allow a second signal to
		// cancel the backup even while the first message blocks on a pipe.
		next := make(chan os.Signal, 1)
		go func() {
			sig := <-c
			cancel()
			next <- sig
		}()
		debug.Log("signal %v received, stopping", s)
		_, _ = fmt.Fprintf(stderr, "\rsignal %v received, stopping and saving progress, send it again to cancel \n", s)
		s = <-next
	} else {
		cancel()
	}
	debug.Log("signal %v received, cleaning up", s)
	// ignore error as there's no good way to handle it
	_, _ = fmt.Fprintf(stderr, "\rsignal %v received, cleaning up \n", s)

	if val, _ := os.LookupEnv("RESTIC_DEBUG_STACKTRACE_SIGINT"); val != "" {
		_, _ = stderr.Write([]byte("\n--- STACKTRACE START ---\n\n"))
		_, _ = stderr.Write([]byte(debug.DumpStacktrace()))
		_, _ = stderr.Write([]byte("\n--- STACKTRACE END ---\n"))
	}
}

// Exit terminates the process with the given exit code.
func Exit(code int) {
	debug.Log("exiting with status code %d", code)
	os.Exit(code)
}
