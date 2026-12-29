package workflow_test

import (
	"context"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/memory"
)

// told is one notice with a status.
type told struct {
	flow   string
	status workflow.RunStatus
	left   bool
}

// inlineTold runs a parent whose child leaves a detached one waiting, and
// answers the notices and a function that runs it, from a reset point.
func inlineTold() (*[]told, func(reset string) error) {
	st := memory.New().Inline()
	var got []told
	sig := workflow.NewSignal[string]("never")
	grand := workflow.Define("grand", func(ctx workflow.Ctx, v int) (int, error) {
		_, err := workflow.Wait(ctx, "w", sig)
		return 1, err
	}, workflow.Accepts(sig))
	kid := workflow.Define("kid", func(ctx workflow.Ctx, v int) (int, error) {
		_, err := workflow.Spawn(ctx, "g", grand, []int{1}, workflow.Detach())
		return 1, err
	})
	par := workflow.Define("par", func(ctx workflow.Ctx, v int) (int, error) {
		if _, err := workflow.Call(ctx, "k", kid, 1); err != nil {
			return 0, err
		}
		_, err := workflow.Spawn(ctx, "s", grand, []int{7})
		return 1, err // done while its own grand child waits: that one is cancelled
	})
	run := func(reset string) error {
		opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r1"), workflow.Observe(func(o workflow.Observed) {
			if o.Status != "" {
				got = append(got, told{o.Flow, o.Status, o.Left != ""})
			}
		})}
		if reset != "" {
			opts = append(opts, workflow.ResetFrom(reset))
		}
		_, err := workflow.RunInline(context.Background(), par, 1, opts...)
		return err
	}
	return &got, run
}

// RunInline tells the runs its pass changed after the pass's own end.
func TestInlineTellsOthersAfterItsEnd(t *testing.T) {
	got, run := inlineTold()
	if err := run(""); err != nil {
		t.Fatal(err)
	}
	t.Logf("%v", *got)
	par, grand := -1, -1
	for i, n := range *got {
		if n.flow == "par" && n.status == workflow.StatusDone {
			par = i
		}
		if n.flow == "grand" && n.status == workflow.StatusCancelled {
			grand = i
		}
	}
	if grand < 0 || par < 0 || grand < par {
		t.Errorf("the cancelled child is told at %d, before the end of the pass that cancelled it at %d", grand, par)
	}
}

// RunInline tells the runs a Begin changed: here a detached grandchild that
// ends because the child starts again.
func TestInlineTellsWhatItsBeginChanged(t *testing.T) {
	got, run := inlineTold()
	if err := run(""); err != nil {
		t.Fatal(err)
	}
	*got = nil
	if err := run("k#0"); err != nil {
		t.Fatal(err)
	}
	t.Logf("%v", *got)
	n := 0
	for _, x := range *got {
		if x.flow == "grand" && x.status == workflow.StatusCancelled {
			n++
		}
	}
	if n != 2 { // kid's detached one, cancelled when kid started again, and par's own when par ended
		t.Errorf("%d cancelled notices of the grand children, want 2", n)
	}
}
