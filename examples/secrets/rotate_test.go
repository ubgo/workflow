package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// A subscription lives through the change of the key. Its month under both keys needs
// the old one still, and the month after does not. The input it was started with is
// never written again, so a program without the old key cannot show that one.
func TestARunLivesThroughTheChangeOfTheKey(t *testing.T) {
	month := workflow.NewSignal[string]("month")
	self := workflow.Ref[Letter, string]("letters")
	letters := workflow.Define("letters", func(ctx workflow.Ctx, l Letter) (string, error) {
		if _, err := workflow.Run(ctx, "print", func(context.Context) (string, error) { return "printed for " + l.To, nil }); err != nil {
			return "", err
		}
		last, err := workflow.Wait(ctx, "month", month)
		if err != nil {
			return "", err
		}
		if last == "last" {
			return "the last letter went to " + l.To, nil
		}
		return "", self.ContinueAsNew(ctx, l)
	}, workflow.Accepts(month))

	first, second, hash := newKey("seal-1"), newKey("seal-2"), []codec.Key{newKey("hash-1")}
	dir := t.TempDir()
	// goOn is one program with its keys. It hears of the months it is given, and no more.
	goOn := func(seal []codec.Key, months ...string) (string, error) {
		t.Helper()
		s, err := store(dir, codec.Keys{Seal: seal, Hash: hash})
		if err != nil {
			t.Fatal(err)
		}
		return workflow.RunInline(t.Context(), letters, Letter{To: "maria"}, workflow.Store(s), workflow.RunIDOf("letters-1"),
			workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
				if len(months) == 0 {
					return nil, workflow.ErrWaiting
				}
				m := months[0]
				months = months[1:]
				return json.Marshal(m)
			}))
	}

	if _, err := goOn([]codec.Key{first}); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("before the change: %v", err)
	}
	var missing *journal.MissingKeyError
	if _, err := goOn([]codec.Key{second}, "next"); !errors.As(err, &missing) {
		t.Fatalf("the month began under the old key, and a program without it says: %v", err)
	}
	if _, err := goOn([]codec.Key{second, first}, "next"); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("with both keys: %v", err)
	}
	if out, err := goOn([]codec.Key{second}, "last"); err != nil || out != "the last letter went to maria" {
		t.Fatalf("the month after, without the old key: %q, %v", out, err)
	}
}
