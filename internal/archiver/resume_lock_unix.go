//go:build unix && !aix

package archiver

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

const removeLockedFiles = true

func tryLockFile(f *os.File) error {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return errResumeJournalLocked
	}
	return err
}
