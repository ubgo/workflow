package workflow_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A try that failed asks whether the pass is stopping before it reads the
// clock, and its After gets its own error whatever the clock does (design
// 4.2, 4.6; M1 blind review 13, m2).
func TestACancelledRunEndsCancelledWhenTheClockFails(t *testing.T) {
	for _, stop := range []bool{true, false} {
		st := journal.NewMemoryJournal()
		ctx, cancel := context.WithCancelCause(context.Background())
		down := false
		fl := workflow.Define("f", func(c workflow.Ctx, in string) (string, error) {
			return workflow.Do(c, "d", rvAct{"a", func(context.Context, string) (string, error) {
				if down = true; stop {
					cancel(workflow.ErrCancelled)
				}
				return "", errors.New("card declined")
			}}, in)
		})
		b, err := st.Begin(ctx, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), Now: time.Unix(1000, 0)})
		if err != nil {
			t.Fatal(err)
		}
		var after []string
		res := fl.Pass(ctx, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Now: time.Unix(1000, 0),
			Clock: func(context.Context) (time.Time, error) {
				if down {
					return time.Time{}, errors.New("clock down")
				}
				return time.Unix(1000, 0), nil
			},
			Hooks: []journal.Hooks{{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
				after = append(after, r.Err.Error())
			}}}})
		cancel(nil)
		want := journal.PassLost // the store's clock failed: nothing is settled
		if stop {
			want = journal.PassCancelled
		}
		if res.End != want || len(after) != 1 || after[0] != "card declined" {
			t.Errorf("stopped %v: the pass ended %v (%v), the Afters saw %q", stop, res.End, res.Err, after)
		}
	}
}
