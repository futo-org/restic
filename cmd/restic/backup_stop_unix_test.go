//go:build unix

package main

import (
	"os"
	"syscall"
	"testing"

	rtest "github.com/restic/restic/internal/test"
)

func TestCheckStopInputAcceptsSocket(t *testing.T) {
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	rtest.OK(t, err)
	sock := os.NewFile(uintptr(fds[0]), "stdin")
	peer := os.NewFile(uintptr(fds[1]), "peer")
	defer func() { _ = sock.Close(); _ = peer.Close() }()

	rtest.OK(t, checkStopInput(sock))
}
