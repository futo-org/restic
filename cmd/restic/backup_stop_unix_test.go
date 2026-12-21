//go:build unix

package main

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"path"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/restic/restic/internal/errors"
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

func newFullPipe(t *testing.T) *os.File {
	r, w, err := os.Pipe()
	rtest.OK(t, err)
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	for err == nil {
		rtest.OK(t, w.SetWriteDeadline(time.Now().Add(100*time.Millisecond)))
		_, err = w.Write(make([]byte, 1))
	}
	rtest.Assert(t, errors.Is(err, os.ErrDeadlineExceeded), "unable to fill the pipe: %v", err)
	return w
}

func TestBackupStopExitsWhileStderrIsFull(t *testing.T) {
	w := newFullPipe(t)
	for _, hangs := range []bool{false, true} {
		t.Run(fmt.Sprintf("backend hangs %v", hangs), func(t *testing.T) {
			newStopTest(t, 16, 64).stopProcess(t, w, 3*time.Second, hangs)
		})
	}
}

func TestBackupStopAfterSnapshotExitsWhileStdoutIsFull(t *testing.T) {
	const timeout = 1500 * time.Millisecond
	// a status line would already block the backup before it saves the snapshot
	t.Setenv("RESTIC_PROGRESS_FPS", "0.01")
	s := newStopTest(t, 1, 1)

	took, code := s.runProcess(t, newFullPipe(t), nil, timeout, nil, func(closeStdin func()) {
		s.server.onStored = func(name string) {
			if path.Dir(name) == "/snapshots" {
				closeStdin()
			}
		}
	})
	rtest.Assert(t, took >= timeout && took < timeout+20*time.Second, "exited after %v", took)
	rtest.Equals(t, 0, code)
	rtest.Equals(t, 1, len(s.server.list("/snapshots")), "snapshots")
	rtest.Equals(t, 0, len(s.server.list("/locks")), "locks")
}

func TestBackupStopSignalOutsideSnapshot(t *testing.T) {
	const timeout = 1500 * time.Millisecond
	for _, test := range []struct {
		phase, method, dir string
		code, snapshots    int
	}{
		{"load index", http.MethodGet, "/index", 130, 0},
		{"unlock", http.MethodDelete, "/locks", 0, 1},
	} {
		t.Run(test.phase, func(t *testing.T) {
			s := newStopTest(t, 1, 1)
			var stderr bytes.Buffer
			took, code := s.runProcess(t, nil, &stderr, timeout, syscall.SIGTERM, func(stop func()) {
				s.server.hangs = func(method, name string) bool {
					if method == test.method && path.Dir(name) == test.dir {
						stop()
						return true
					}
					return false
				}
			})
			rtest.Assert(t, strings.Contains(stderr.String(), "stopping and saving progress"), "missing graceful stop: %s", stderr.String())
			rtest.Assert(t, took < timeout+20*time.Second, "exited after %v", took)
			rtest.Equals(t, test.code, code, stderr.String())
			rtest.Equals(t, test.snapshots, len(s.server.list("/snapshots")), "snapshots")
		})
	}
}
