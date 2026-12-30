package enginetest_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestARefundIsJudgedAlikeWhateverTheHostsClock: an order pays, sends two parcels,
// and gives the payment back. The first
// parcel waits for its van and fails, while the order waits to be closed. Run again alone it is
// refused (design 4.7, "What a run above gave back"), also when the clock of the
// host that runs the order is ahead of the database's.
func TestARefundIsJudgedAlikeWhateverTheHostsClock(t *testing.T) {
	check := func(t *testing.T, st journal.InlineStore, off time.Duration) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		opts := []workflow.InlineOption{workflow.Store(st), workflow.Clock(skewed{off})}
		var fails, shipped = true, 0
		van := workflow.NewSignal[string]("van")
		parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Wait(ctx, "van", van); err != nil {
				return "", err
			}
			return workflow.Do(ctx, "ship", provider{true, func(context.Context, string) (string, error) {
				if fails {
					return "", workflow.Permanent(errors.New("no van"))
				}
				shipped++
				return "sent", nil
			}}, in)
		}, workflow.Accepts(van))
		ok := provider{true, func(context.Context, string) (string, error) { return "ok", nil }}
		order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Do(ctx, "charge", ok, in); err != nil {
				return "", err
			}
			ref, _ := workflow.LastCall(ctx)
			if _, err := workflow.Spawn(ctx, "parcels", parcel, []string{in, in + "b"}); err != nil {
				return "", err
			}
			if _, err := workflow.Do(workflow.Compensating(ctx, ref), "refund", ok, in); err != nil {
				return "", err
			}
			_, err := workflow.Wait(ctx, "close", van) // the order stays open: a clerk closes it
			return "", err
		}, workflow.Accepts(van))
		if _, err := workflow.RunInline(ctx, order, "7", append(opts, workflow.RunIDOf("o"))...); err == nil {
			t.Fatal("the order ended well")
		}
		v, err := st.View(ctx, "o")
		if err != nil || len(v.Children) != 2 {
			t.Fatalf("%d children, %v", len(v.Children), err)
		}
		for _, r := range v.Records {
			t.Logf("%s seq %d started %s", r.Key, r.Seq, r.Started.UTC().Format(time.RFC3339Nano))
		}
		kid := v.Children[0].Run
		k, err := st.View(ctx, kid)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("the order is %s, the parcel %s", v.Status, childErr(ctx, st, kid))
		van1 := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"now"`), nil })
		_, err = workflow.RunInline(ctx, parcel, "7", append(opts, workflow.RunIDOf(kid), van1)...)
		t.Logf("the parcel's van comes: %v", err)
		if k, err = st.View(ctx, kid); err != nil {
			t.Fatal(err)
		}
		t.Logf("the parcel is %s, last pass %s", k.Status, k.LastPass.UTC().Format(time.RFC3339Nano))
		fails = false
		_, err = workflow.RunInline(ctx, parcel, "7", append(opts, workflow.RunIDOf(kid), workflow.ResetFrom("ship#0"))...)
		if !errors.As(err, new(*journal.ForwardError)) {
			t.Errorf("the parcel, reset alone after the refund: %v; want it refused", err)
		}
		if shipped != 0 {
			t.Errorf("the parcel of a refunded order was sent %d times", shipped)
		}
	}
	for _, off := range []time.Duration{0, 2 * time.Minute} {
		t.Run("memory/"+off.String(), func(t *testing.T) { check(t, journal.NewMemoryJournal(), off) })
		each(t, func(t *testing.T, e enginetest.Engine) {
			t.Run(off.String(), func(t *testing.T) { check(t, e.Open(t, e.Loc(t)), off) })
		})
	}
}

func childErr(ctx context.Context, st journal.InlineStore, id journal.RunID) string {
	v, _ := st.View(ctx, id)
	return fmt.Sprintf("%s %+v", v.Status, v.Err)
}
