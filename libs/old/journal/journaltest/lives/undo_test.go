package lives_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest"
	"github.com/ubgo/workflow/undo"
)

// undoBy is the undo of an action of the random stories.
type undoBy struct {
	action string
	back   func(action, effect string) error
}

func (u undoBy) Name() string                                { return u.action }
func (u undoBy) Run(context.Context, string) (string, error) { return "", errors.ErrUnsupported }
func (u undoBy) CanUndo() bool                               { return true }
func (u undoBy) Undo(_ context.Context, _ string, effect string) error {
	return u.back(u.action, effect)
}

// The random stories, with undo at the end of a run: what it finished, or what an
// operator gave up. Undo gives nothing back that the run gave back itself.
func TestUndoAtTheEndOfRandomRuns(t *testing.T) {
	journaltest.InteractSuite(t, journaltest.Harness{
		New: func(*testing.T) journal.InlineStore { return journal.NewMemoryJournal() },
		Undo: func(ctx context.Context, s journal.InlineStore, run journal.RunID, back func(action, effect string) error) (bool, error) {
			var actions []undo.Action
			for _, name := range []string{"charge", "forward"} {
				a, _ := undo.Undoable[string, string](undoBy{name, back})
				actions = append(actions, a)
			}
			plan, err := undo.Plan(ctx, s, run, actions)
			if errors.Is(err, undo.ErrNotCovered) || errors.Is(err, workflow.ErrMisuse) {
				return true, err
			}
			if err != nil {
				return false, err
			}
			res, err := undo.Run(ctx, s, run, actions)
			if err == nil && len(res.Undone) != len(plan.Effects) {
				t.Errorf("undo planned %v and undid %v", plan.Effects, res.Undone)
			}
			return false, err
		},
	})
}
