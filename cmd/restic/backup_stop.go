package main

import (
	"io"
	"os"

	"github.com/restic/restic/internal/debug"
	"github.com/restic/restic/internal/errors"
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
