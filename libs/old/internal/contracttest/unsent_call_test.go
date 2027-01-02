package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A call with a deadline starts a child that takes the money with no key, and the child
// fails after it. The next day the call is made again, but its deadline is over, so
// attempt 2 starts nothing. A reset from before the deadline then makes the child again,
// and it takes the money a second time. The plan has to say so, as it did after attempt 1,
// and NextKey has to be possible, since attempt 1 did start a child under that key.
func TestAPlanSeesTheChildBehindACallWhoseTimeWasOver(t *testing.T) {
	st, attempt, taken := journal.NewMemoryJournal(), 0, 0
	kid := workflow.Define("kid", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Run(ctx, "take", func(context.Context) (int, error) { taken++; return taken, nil }); err != nil {
			return "", err
		}
		return "", errors.New("the parcel is lost")
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Run(ctx, "by", func(context.Context) (int, error) { return 1, nil }, workflow.ReadOnly()); err != nil {
			return "", err
		}
		left := time.Hour
		if attempt == 2 { // the saved deadline has passed
			left = -time.Hour
		}
		return workflow.Call(ctx, "pay", kid, in, workflow.Timeout(left))
	})
	run := func(more ...workflow.InlineOption) error {
		attempt++
		_, err := workflow.RunInline(context.Background(), fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"))...)
		return err
	}
	plan := func(req journal.ResetRequest) (string, error) {
		t.Helper()
		v, err := st.View(context.Background(), "r")
		if err != nil {
			t.Fatal(err)
		}
		p, err := journal.PlanReset(v, req, func(id journal.RunID) (journal.View, error) { return st.View(context.Background(), id) })
		return strings.Join(p.Notes, "\n"), err
	}
	const again = "made again with no key"
	from := journal.ResetRequest{From: "by#0"}
	named := journal.ResetRequest{From: "by#0", NextKey: []string{"pay#0"}}

	if err := run(); err == nil || taken != 1 {
		t.Fatalf("setting: attempt 1 takes the money and fails: %v, taken %d", err, taken)
	}
	if notes, err := plan(from); err != nil || !strings.Contains(notes, again) {
		t.Fatalf("setting: after attempt 1 the plan says that the child does it again: %v\n%s", err, notes)
	}
	if _, err := plan(named); err != nil {
		t.Fatalf("setting: after attempt 1 the call can get a new key: %v", err)
	}
	if err := run(workflow.ResetFrom("pay#0")); !errors.Is(err, workflow.ErrTimeout) || taken != 1 {
		t.Fatalf("setting: attempt 2 is over before it starts the child: %v, taken %d", err, taken)
	}

	notes, err := plan(from)
	if err != nil {
		t.Fatalf("setting: the reset is allowed: %v", err)
	}
	if _, err := plan(named); err != nil {
		t.Errorf("attempt 1 started a child under the key of pay#0, and NextKey is refused: %v", err)
	}
	if err := run(workflow.ResetFrom("by#0")); err == nil || taken != 2 {
		t.Fatalf("setting: attempt 3 starts the same child again, which takes the money again: %v, taken %d", err, taken)
	}
	if !strings.Contains(notes, again) {
		t.Errorf("the reset took the money a second time, and its plan did not say so:\n%s", notes)
	}
}
