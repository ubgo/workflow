package workflow_test

import (
	"context"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// waits is an action that changes nothing outside the run, yet must not run
// in a rehearsal: it waits on something only a real run made.
type waits struct{ real, dry *int }

func (waits) Name() string   { return "waits" }
func (waits) NoEffect() bool { return true }
func (w waits) Run(context.Context, string) (string, error) {
	*w.real++
	return "up", nil
}
func (waits) CanDryRun() bool { return true }
func (w waits) DryRun(context.Context, string) (string, error) {
	*w.dry++
	return "up", nil
}

// An action with no effect is saved as one, apart from a read-only action: a
// rehearsal calls its dry run, never the action for real (design 4.2).
func TestAnActionWithNoEffect(t *testing.T) {
	var real, dry int
	act := waits{&real, &dry}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "healthy", act, "app")
	})
	st := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(context.Background(), fl, "", workflow.Store(st), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	v, err := st.View(context.Background(), "r")
	if err != nil || len(v.Records) != 1 {
		t.Fatalf("%v, saved %+v", err, v.Records)
	}
	if r := v.Records[0]; !r.NoEffect || r.ReadOnly || r.Keyed {
		t.Fatalf("saved %+v", r)
	}
	if _, err := workflow.RunInline(context.Background(), fl, "", workflow.DryRun()); err != nil {
		t.Fatal(err)
	}
	if real != 1 || dry != 1 {
		t.Fatalf("ran %d for real and %d dry", real, dry)
	}
}
