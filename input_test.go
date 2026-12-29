package workflow_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Another input is another request, so a reset sends it beside the old one.
// The message of a changed run says so where the old one acted or may have.
func TestAnotherInputWarnsOfASecondRequest(t *testing.T) {
	wait := workflow.NewSignal[string]("go")
	for name, c := range map[string]struct {
		err  error
		says string
	}{
		"done":     {nil, "the saved request was done"},
		"unknown":  {errors.New("the reply was lost"), "the saved request may have been done"},
		"declined": {workflow.Permanent(errors.New("no money")), ""},
	} {
		t.Run(name, func(t *testing.T) {
			var keys []string
			pay := rvAct{"pay", func(ctx context.Context, _ string) (string, error) {
				key, _ := workflow.CallKey(ctx)
				keys = append(keys, key)
				return "", c.err
			}}
			flow := func(text string) workflow.Flow[string, string] {
				return workflow.Define("pay", func(ctx workflow.Ctx, in string) (string, error) {
					_, _ = workflow.Do(ctx, "pay", pay, in+text)
					return workflow.Wait(ctx, "go", wait)
				}, workflow.Accepts(wait))
			}
			st := journal.NewMemoryJournal()
			run := func(text string, opts ...workflow.InlineOption) error {
				_, err := workflow.RunInline(bg, flow(text), "42", append(opts, workflow.Store(st), workflow.RunIDOf("r"))...)
				return err
			}
			if err := run(" ACME"); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatal(err)
			}
			err := run(" ACME LAMPS")
			if !errors.Is(err, workflow.ErrChanged) || strings.Contains(err.Error(), "the saved request") != (c.says != "") || !strings.Contains(err.Error(), c.says) {
				t.Fatal(err)
			}
			if err := run(" ACME LAMPS", workflow.ResetFrom("pay#0")); !errors.Is(err, workflow.ErrWaiting) || len(keys) != 2 || keys[0] == keys[1] {
				t.Fatalf("%v, keys %q", err, keys)
			}
		})
	}
}
