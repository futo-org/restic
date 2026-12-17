//go:build !(unix && !aix) && !windows

package archiver

import (
	"testing"

	rtest "github.com/restic/restic/internal/test"
)

func TestResumeJournalNeedsFileLocks(t *testing.T) {
	dir := rtest.TempDir(t)
	j := OpenResumeJournal(dir, testResumeKey, testResumeAEAD(t, 1), newTestTreeIndex())
	rtest.Assert(t, j == nil, "a resume journal was opened without a file lock")
}
