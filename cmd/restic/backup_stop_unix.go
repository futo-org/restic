//go:build unix

package main

import (
	"os/signal"
	"syscall"
)

// ignoreBrokenPipe keeps restic alive when the process that reads its output
// stops reading or exits, so that a stopping backup can still save its
// progress.
func ignoreBrokenPipe() {
	signal.Ignore(syscall.SIGPIPE)
}
