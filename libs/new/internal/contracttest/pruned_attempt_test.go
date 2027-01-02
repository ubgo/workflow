package contracttest

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// An older attempt of this generation did something, and its history was deleted. When the
// provider says no now, the flow must not take the charge for undone and pay another way:
// the charge may be what that attempt did.
func TestANoAfterAPrunedAttemptIsNotTheWholeTruth(t *testing.T) {
	refuse := func(context.Context) (string, error) { return "", errNo }
	calls := map[string]func(workflow.Ctx) error{
		"a Do with a key": func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "pay", tryAct(true, refuse), "o")
			return err
		},
		"a Do without one": func(ctx workflow.Ctx) error {
			_, err := workflow.Do(ctx, "pay", tryAct(false, refuse), "o")
			return err
		},
		"a Run": func(ctx workflow.Ctx) error {
			_, err := workflow.Run(ctx, "pay", refuse)
			return err
		},
	}
	for name, call := range calls {
		for _, pruned := range []bool{false, true} {
			var heard error
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				heard = call(ctx)
				return "", heard
			})
			st, now := journal.NewMemoryJournal(), time.Unix(1000, 0)
			b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), Now: now})
			if err != nil {
				t.Fatal(err)
			}
			b.StoodPruned = pruned
			res := fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Now: now, Codec: codec.JSON()})
			if heard == nil {
				t.Fatalf("%s: the flow heard nothing: %s, %v", name, res.End, res.Err)
			}
			const says = "but an earlier attempt, whose history was deleted, may have done it"
			if workflow.IsPermanent(heard) == pruned || strings.Contains(heard.Error(), says) != pruned {
				t.Errorf("%s, a pruned attempt may have done something %v: the flow hears %v, permanent %v", name, pruned, heard, workflow.IsPermanent(heard))
			}
		}
	}
}
