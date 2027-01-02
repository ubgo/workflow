package contracttest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// One branch charges, at a provider with no key that needs longer than the grace, and the
// branch beside it stops the pass. The process is alive, so the run does not fail before the
// charge is answered, and the answer is saved. When the code is mended the run goes on and
// never charges a second time.
func TestACallBesideAFaultIsNotForgotten(t *testing.T) {
	const grace = 10 * time.Millisecond
	for how, status := range map[string]journal.RunStatus{"a panic": journal.RunFailed, "a misuse": journal.RunFailed, "changed code": journal.RunChanged} {
		t.Run(how, func(t *testing.T) {
			began, answer, answered, mailed := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			var tries, charged atomic.Int32
			var isMended, isNew atomic.Bool // isNew: the code that gives the mail another input
			charge := plainAct("charge", func(context.Context, string) (string, error) {
				if tries.Add(1) == 1 && how == "changed code" { // a later pass makes it again, beside the changed mail
					<-mailed
					isNew.Store(true)
					return "", errors.New("busy")
				}
				if charged.Add(1) > 1 {
					return "the second charge", nil
				}
				defer close(answered)
				close(began)
				<-answer
				return "the charge", nil
			})
			mail := plainAct("mail", func(_ context.Context, text string) (string, error) { return text, nil })
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
				pay := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
					return workflow.Do(ctx, "charge", charge, in, workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Millisecond}))
				})
				beside := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
					switch {
					case how == "changed code" && (isMended.Load() || !isNew.Load()):
						out, err := workflow.Do(ctx, "mail", mail, "thanks")
						if !isMended.Load() {
							close(mailed)
						}
						return out, err
					case isMended.Load():
						return "", nil
					}
					<-began
					switch how {
					case "a panic":
						panic("a nil map")
					case "a misuse":
						return "", workflow.Sleep(ctx, "nap", time.Second)
					}
					return workflow.Do(ctx, "mail", mail, "many thanks")
				})
				if _, err := beside.Get(ctx); err != nil {
					return "", err
				}
				return pay.Get(ctx)
			})
			st := journal.NewMemoryJournal()
			opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("o"), workflow.Grace(grace)}
			first := make(chan error, 1)
			go func() { _, err := workflow.RunInline(bg, fl, "x", opts...); first <- err }()
			<-began
			isEarly := false
			var err error
			select {
			case err = <-first:
				isEarly = true
			case <-time.After(20 * grace):
			}
			close(answer)
			<-answered
			if !isEarly {
				err = <-first
			}
			v, verr := st.View(bg, "o")
			if err == nil || verr != nil || v.Status != status {
				t.Fatalf("setting: the run stops with %s: %v, %s, %v", how, err, v.Status, verr)
			}
			for _, r := range v.Records {
				if r.ID == "charge" && (r.Status != journal.StatusDone || isEarly) {
					t.Errorf("the run stopped beside the charge at work (%v), which was answered and stays %s", isEarly, r.Status)
				}
			}
			isMended.Store(true)
			out, err := workflow.RunInline(bg, fl, "x", opts...)
			if charged.Load() != 1 || out != "the charge" || err != nil {
				t.Errorf("charged %d times in one process that never died; the run returned %q, %v", charged.Load(), out, err)
			}
		})
	}
}
