package enginetest_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// A child that a prune deleted is not made anew by a reset of a run played in this process.
func TestAPrunedChildOfAnInlineRunChargesOnce(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		s := e.Open(t, e.Loc(t))
		lives.ChargeOfAPrunedChild(t, s, func(before time.Time) error {
			_, err := s.Backend().Prune(context.Background(), backend.PruneRequest{Before: before, N: 100})
			return err
		})
	})
}
