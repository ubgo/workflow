package contracttest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Two terminals ask the same question. docs/concepts/inline.md says that the first answer
// counts and a later one is dropped. So the later yes to the first bill must not pay the
// second one, which nobody was asked about yet.
func TestALateAnswerIsNotOneToTheNextQuestion(t *testing.T) {
	ok := workflow.NewSignal[bool]("ok")
	var paid []string
	pay := workflow.Define("bills", func(ctx workflow.Ctx, bills []string) (string, error) {
		for _, b := range bills {
			yes, err := workflow.Wait(ctx, "ok", ok)
			if err != nil {
				return "", err
			}
			if !yes {
				continue
			}
			if _, err := workflow.Run(ctx, "pay-"+b, func(context.Context) (bool, error) {
				paid = append(paid, b)
				return true, nil
			}); err != nil {
				return "", err
			}
		}
		return "over", nil
	}, workflow.Accepts(ok))

	st := journal.NewMemoryJournal()
	terminal := func(answer func(key string) ([]byte, error)) error {
		_, err := workflow.RunInline(context.Background(), pay, []string{"rent", "yacht"},
			workflow.Store(st), workflow.RunIDOf("march"),
			workflow.Answers(func(_ context.Context, w workflow.Waiting) ([]byte, error) { return answer(w.Key) }))
		return err
	}

	var first []string // what the first terminal was asked
	var second []string
	err := terminal(func(key string) ([]byte, error) { // the slow person
		first = append(first, key)
		if key != "ok#0" {
			return nil, workflow.ErrWaiting
		}
		inner := terminal(func(key string) ([]byte, error) { // the quick one, while the slow one thinks
			second = append(second, key)
			if key != "ok#0" {
				return nil, workflow.ErrWaiting
			}
			return []byte("true"), nil
		})
		if !errors.Is(inner, workflow.ErrWaiting) {
			t.Errorf("setting: the second terminal ended with %v", inner)
		}
		return []byte("true"), nil
	})

	if !slices.Equal(second, []string{"ok#0", "ok#1"}) || len(first) == 0 || first[0] != "ok#0" {
		t.Fatalf("setting: the terminals were asked %v and %v", first, second)
	}
	if got := fmt.Sprint(paid); got != "[rent]" {
		t.Errorf("paid %s, and nobody said yes to the second bill (asked: %v and %v)", got, first, second)
	}
	if !errors.Is(err, workflow.ErrWaiting) {
		t.Errorf("the run should wait for the answer to ok#1, and ended with %v", err)
	}
}
