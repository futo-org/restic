//go:build !(unix && !aix) && !windows

package archiver

import (
	"errors"
	"os"
)

func tryLockFile(_ *os.File) error {
	return errors.New("resume journals need file locks, which are not available on this platform")
}

const removeLockedFiles = true
