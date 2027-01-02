package contracttest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

type mailOf struct{ send func() error }

func (mailOf) Name() string                                  { return "mail" }
func (m mailOf) Run(context.Context, string) (string, error) { return "sent", m.send() }

// A mail with no key was sent by a branch, its reply was lost, and its next try is due in an
// hour. Then the body breaks, and the run fails. A reset from a later call keeps the mail, and
// yet it goes out a second time. The plan has to say so.
func TestAPlanNamesAKeptCallThatIsMadeAgain(t *testing.T) {
	ctx, mails, broken, tried := context.Background(), 0, true, make(chan struct{})
	mail := mailOf{func() error {
		if mails++; mails == 1 {
			close(tried)
			return errors.New("the reply was lost")
		}
		return nil
	}}
	fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		sent := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Do(ctx, "mail", mail, "alice", workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Hour}))
		})
		<-tried // so the label is the later call
		if _, err := workflow.Run(ctx, "label", func(context.Context) (int, error) { return 1, nil }); err != nil {
			return "", err
		}
		if broken {
			panic("a bug of the body")
		}
		return sent.Get(ctx)
	})
	st := journal.NewMemoryJournal()
	run := func(more ...workflow.InlineOption) error {
		_, err := workflow.RunInline(ctx, fl, "o", append(more, workflow.Store(st), workflow.RunIDOf("r"),
			workflow.Clock(clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))))...)
		return err
	}
	if err := run(); err == nil || mails != 1 {
		t.Fatalf("setting: the run fails after one mail: %v, %d mails", err, mails)
	}
	v, err := st.View(ctx, "r")
	if err != nil || v.Status != journal.RunFailed || len(v.Records) != 2 || v.Records[0].Key != "mail#0" || v.Records[0].Status != journal.StatusRetry {
		t.Fatalf("setting: the run failed while the mail waits for its next try: %v, %s, %+v", err, v.Status, v.Records)
	}
	plan, err := journal.PlanReset(v, journal.ResetRequest{From: "label#0"}, nil)
	if err != nil || !slices.Contains(plan.Kept, "mail#0") {
		t.Fatalf("setting: the plan keeps the mail: %v, %v", err, plan.Kept)
	}
	broken = false
	if err := run(workflow.ResetFrom("label#0")); err != nil || mails != 2 {
		t.Fatalf("setting: the reset sends the kept mail a second time: %v, %d mails", err, mails)
	}
	said := slices.ContainsFunc(plan.Again, func(c journal.PlannedCall) bool { return c.Key == "mail#0" }) ||
		strings.Contains(strings.Join(append(slices.Clone(plan.Notes), plan.Unknown...), "\n"), "mail#0")
	if !said {
		t.Errorf("the plan says only that mail#0 is kept, and the reset sent it again: again %+v, notes %q, unknown %q", plan.Again, plan.Notes, plan.Unknown)
	}
}
