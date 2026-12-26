//go:build unix

package workflowtest_test

import (
	"testing"

	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

func TestKillOnFiles(t *testing.T) {
	workflowtest.KillSuite(t, func(dir string) (journal.InlineStore, error) { return filestore.Dir(dir), nil })
}
