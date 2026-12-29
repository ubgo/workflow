package workflow_test

import (
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A plain job that read its key and is done says so, or a reset of its parent
// would warn of a repeat that its provider matches.
func TestADoneJobSaysThatItReadItsKey(t *testing.T) {
	for _, reads := range []bool{false, true} {
		st := journal.NewMemoryJournal()
		job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
			if reads {
				workflow.CallKey(ctx)
			}
			return "", nil
		})
		if _, err := workflow.RunInline(bg, job, "x", workflow.Store(st), workflow.RunIDOf("j")); err != nil {
			t.Fatal(err)
		}
		if v, err := st.View(bg, "j"); err != nil || v.BodyKeyed != reads {
			t.Errorf("it read its key %v, and its run says %v (%v)", reads, v.BodyKeyed, err)
		}
	}
}
