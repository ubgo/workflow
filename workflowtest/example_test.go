package workflowtest_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

// printer stands in for the *testing.T of your test, so that this example can
// print what the test would say.
type printer struct{}

func (printer) Helper()                      {}
func (printer) Logf(format string, a ...any) { fmt.Printf("note: "+format+"\n", a...) }
func (printer) Errorf(format string, a ...any) {
	fmt.Printf("the test fails: "+format+"\n", a...)
}
func (printer) Fatalf(format string, a ...any) {
	fmt.Printf("the test stops: "+format+"\n", a...)
}

// A trial that waits two weeks for a customer to cancel, tested both ways at
// once. In a test, pass the *testing.T you got.
func ExampleCheck() {
	var t printer

	cancel := workflow.NewSignal[string]("cancel")
	trial := workflow.Define("trial", func(ctx workflow.Ctx, customer string) (string, error) {
		why, err := workflow.Wait(ctx, "cancel", cancel, workflow.Timeout(14*24*time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			return "active", nil
		}
		if err != nil {
			return "", err
		}
		return "cancelled: " + why, nil
	}, workflow.Accepts(cancel))

	fmt.Println(workflowtest.Check(t, trial, "alice"))
	fmt.Println(workflowtest.Check(t, trial, "bob", workflowtest.Answers(cancel, "too expensive")))
	// Output:
	// active <nil>
	// cancelled: too expensive <nil>
}

// The new code makes one call more. A run that the old code finished shows
// that the change needs a new version.
func ExampleReplay() {
	ctx := context.Background()
	call := func(ctx workflow.Ctx, id string) error {
		_, err := workflow.Run(ctx, id, func(context.Context) (string, error) { return "done", nil })
		return err
	}
	old := workflow.Define("order", func(ctx workflow.Ctx, item string) (string, error) {
		return "sold", call(ctx, "price")
	})
	changed := workflow.Define("order", func(ctx workflow.Ctx, item string) (string, error) {
		if err := call(ctx, "price"); err != nil {
			return "", err
		}
		return "sold", call(ctx, "discount")
	})

	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, old, "lamp", workflow.Store(store), workflow.RunIDOf("order-7")); err != nil {
		log.Fatal(err)
	}
	history, err := store.View(ctx, "order-7")
	if err != nil {
		log.Fatal(err)
	}

	histories := []workflowtest.History{history}
	fmt.Println(len(workflowtest.Replay(ctx, []workflow.Definition{old}, histories)))
	for _, d := range workflowtest.Replay(ctx, []workflow.Definition{changed}, histories) {
		fmt.Println(d)
	}
	// Output:
	// 0
	// order v1: the history of order-7: the done run made no call discount#0 (run), which the code now makes: a change to the calls of a version needs a new version
}
