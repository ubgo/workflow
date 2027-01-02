package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// New code fails between two saved calls of a waiting run, by a panic or an error of its own.
// Whatever the run is called then, its error has to say what went wrong: "raise the flow's
// Version" alone sends the reader to the wrong place, and the stack of the panic is gone.
func TestABodyThatFailsBeforeASavedCallSaysWhy(t *testing.T) {
	ok := workflow.NewSignal[string]("ok")
	look := plainAct("look", func(_ context.Context, in string) (string, error) { return in, nil })
	for how, fault := range map[string]func() error{
		"a panic":  func() error { panic("the map was nil") },
		"an error": func() error { return errors.New("the map was nil") },
	} {
		t.Run(how, func(t *testing.T) {
			isNew := false
			fl := workflow.Define("ask", func(ctx workflow.Ctx, in string) (string, error) {
				if _, err := workflow.Do(ctx, "look", look, in); err != nil {
					return "", err
				}
				if isNew {
					if err := fault(); err != nil {
						return "", err
					}
				}
				return workflow.Wait(ctx, "answer", ok)
			}, workflow.Accepts(ok))
			st := journal.NewMemoryJournal()
			run := func() error {
				_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
				return err
			}
			if err := run(); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatalf("setting: the run waits, and ended with %v", err)
			}
			isNew = true
			err := run()
			var re *workflow.RunError
			if !errors.As(err, &re) {
				t.Fatalf("setting: the run stops: %v", err)
			}
			if !strings.Contains(err.Error(), "the map was nil") {
				t.Errorf("the run is %s and never says what went wrong: %v", re.Status, err)
			}
		})
	}
}
