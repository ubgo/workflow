//go:build unix

package journaltest_test

import (
	"testing"

	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest"
)

func TestKillOnFiles(t *testing.T) {
	journaltest.KillSuite(t, func(dir string) (journal.InlineStore, error) { return filestore.Dir(dir), nil })
}
