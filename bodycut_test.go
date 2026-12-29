package workflow_test

import (
	"context"
	"testing"
	"time"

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

// A plain job stopped in its body is cut off, whether it read its key. A flow
// stopped before its first call saved anything is not: only its pass knows
// that its body is no plain job's.
func TestABodyStoppedUnsavedIsCutOff(t *testing.T) {
	for name, c := range map[string]struct {
		body func(ctx workflow.Ctx, stop func()) (string, error)
		cut  bool
	}{
		"a job": {func(ctx workflow.Ctx, stop func()) (string, error) { stop(); return "", ctx.Err() }, true},
		"a job that read its key": {func(ctx workflow.Ctx, stop func()) (string, error) {
			workflow.CallKey(ctx)
			stop()
			return "", ctx.Err()
		}, true},
		"a flow": {func(ctx workflow.Ctx, _ func()) (string, error) {
			return workflow.Run(ctx, "pay", func(context.Context) (string, error) { return "paid", nil })
		}, false},
	} {
		st := journal.NewMemoryJournal()
		ctx, stop := context.WithCancel(bg)
		before := workflow.Hook(workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { stop(); return ctx }})
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { return c.body(ctx, stop) })
		if _, err := workflow.RunInline(ctx, fl, "x", workflow.Store(st), workflow.RunIDOf("j"), before); err == nil {
			t.Fatal(name, "was not stopped")
		}
		b, err := st.Begin(bg, journal.BeginRequest{Run: "j", Operator: true, Now: time.Now()})
		if err != nil || b.BodyCut != c.cut {
			t.Errorf("%s: cut off %v, want %v (%v)", name, b.BodyCut, c.cut, err)
		}
	}
}

// The host settles for itself when its own write fails or its worker is told
// to stop: it says that the body began also when the body read its key.
func TestAHostThatGivesBackSaysTheBodyWasCutOff(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		st := journal.NewMemoryJournal()
		job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
			if keyed {
				workflow.CallKey(ctx)
			}
			return "", nil
		})
		if _, err := workflow.RunInline(bg, job, "x", workflow.Store(&deaf{InlineStore: st}), workflow.RunIDOf("j")); err == nil {
			t.Fatal("the store is deaf")
		}
		if b, err := st.Begin(bg, journal.BeginRequest{Run: "j", Operator: true, Now: time.Now()}); err != nil || !b.BodyCut {
			t.Errorf("it read its key %v: cut off %v (%v)", keyed, b.BodyCut, err)
		}
	}
}
