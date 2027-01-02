package lives

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

type cardAct struct{ provider }

func (cardAct) Name() string { return "charge" }

// ChargeOfAPrunedChild plays an order over st whose parcel charges through a child, goes on
// as a new generation and fails there, after the store forgot the first one and that child.
// A reset of the order starts the parcel from its first generation again, which asks for the
// child once more. The charge must not be made a second time under another key.
func ChargeOfAPrunedChild(t testing.TB, st journal.InlineStore, prune func(before time.Time) error) {
	t.Helper()
	var keys []string
	card := workflow.Define("card", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", cardAct{provider{true, func(ctx context.Context, _ string) (string, error) {
			keys = append(keys, callKey(ctx))
			return "paid", nil
		}}}, "")
	})
	pruned := workflow.NewSignal[string]("pruned")
	var parcel workflow.Flow[int, string]
	parcel = workflow.Define("parcel", func(ctx workflow.Ctx, page int) (string, error) {
		if page == 0 {
			if _, err := workflow.Call(ctx, "card", card, ""); err != nil {
				return "", err
			}
			return "", parcel.ContinueAsNew(ctx, 1)
		}
		if _, err := workflow.Wait(ctx, "pruned", pruned); err != nil {
			return "", err
		}
		return "", errors.New("no courier")
	}, workflow.Accepts(pruned))
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Call(ctx, "parcel", parcel, 0)
	})
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(context.Background(), order, "", append(more, workflow.Store(st), workflow.RunIDOf("pruned-child"),
			workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
				return []byte(`"yes"`), prune(time.Now().Add(time.Hour))
			}))...)
		return err
	}
	if err := run(); err == nil || len(keys) != 1 {
		t.Fatalf("the order ends with %v after the charges %v, want one charge and no courier", err, keys)
	}
	err := run(workflow.ResetFrom("parcel#0"))
	if err == nil || !strings.Contains(err.Error(), "was pruned") || !strings.Contains(err.Error(), `NextKey("card#0")`) {
		t.Errorf("the error has to say that the child was pruned, and the way out: %v", err)
	}
	for _, key := range keys[1:] {
		if key != keys[0] {
			t.Errorf("after a reset the pruned child charged again under %s, first it was %s; the order ends with %v", key, keys[0], err)
		}
	}
}
