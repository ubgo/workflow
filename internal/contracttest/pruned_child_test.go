package contracttest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
)

// A child that a prune deleted is not made anew by a reset of a run played in this process.
func TestAPrunedChildOfAnInlineRunChargesOnce(t *testing.T) {
	db := memory.New()
	lives.ChargeOfAPrunedChild(t, db.Inline(), func(before time.Time) error {
		_, err := db.Prune(context.Background(), backend.PruneRequest{Before: before, N: 100})
		return err
	})
}
