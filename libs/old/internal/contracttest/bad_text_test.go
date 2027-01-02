package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What JSON would change without a word is refused where it is saved, and the real
// replacement character is a character like any other.
func TestTextThatIsNotUTF8IsNeverChangedInSilence(t *testing.T) {
	const bad, good = "caf\xe9", "caf\uFFFD"
	yes := workflow.NewSignal[string]("yes")
	run := func(fn func(workflow.Ctx) (string, error), opts ...workflow.InlineOption) (string, error) {
		return workflow.RunInline(bg, workflow.Define("f", func(ctx workflow.Ctx, _ int) (string, error) { return fn(ctx) }, workflow.Accepts(yes)), 0, opts...)
	}
	for name, x := range map[string]struct {
		fn   func(workflow.Ctx, string) (string, error)
		want error // nil: any error
	}{
		"the message of an Event": {func(ctx workflow.Ctx, s string) (string, error) { return "", workflow.Event(ctx, "e", s) }, workflow.ErrMisuse},
		"an attribute of an Event": {func(ctx workflow.Ctx, s string) (string, error) {
			return "", workflow.Event(ctx, "e", "m", workflow.Attrs(slog.Group("g", slog.String("k", s))))
		}, workflow.ErrMisuse},
		"a Progress": {func(ctx workflow.Ctx, s string) (string, error) { return "", workflow.Progress(ctx, s) }, nil},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := run(func(ctx workflow.Ctx) (string, error) { return x.fn(ctx, bad) })
			if err == nil || !strings.Contains(err.Error(), "not valid UTF-8") || x.want != nil && !errors.Is(err, x.want) {
				t.Errorf("%v, want it to say what is not UTF-8, and %v", err, x.want)
			}
			if _, err := run(func(ctx workflow.Ctx) (string, error) { return x.fn(ctx, good) }); err != nil {
				t.Errorf("a real replacement character: %v", err)
			}
		})
	}
	t.Run("an answer", func(t *testing.T) {
		wait := func(ctx workflow.Ctx) (string, error) { return workflow.Wait(ctx, "w", yes) }
		answer := func(s string) workflow.InlineOption {
			return workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"` + s + `"`), nil })
		}
		if _, err := run(wait, answer(bad)); !errors.Is(err, workflow.ErrDecode) {
			t.Errorf("%v, want ErrDecode", err)
		}
		if _, err := run(wait, answer(`\ud83d`)); !errors.Is(err, workflow.ErrDecode) {
			t.Errorf("half of an emoji: %v, want ErrDecode", err)
		}
		if got, err := run(wait, answer(good)); err != nil || got != good {
			t.Errorf("%q, %v", got, err)
		}
	})
	// The work was done, so its answer is not lost for half of an emoji in it.
	t.Run("raw JSON in a result", func(t *testing.T) {
		const half = `{"note":"hi \ud83d"}`
		got, err := run(func(ctx workflow.Ctx) (string, error) {
			raw, err := workflow.Run(ctx, "read", func(context.Context) (json.RawMessage, error) { return json.RawMessage(half), nil })
			return string(raw), err
		})
		if err != nil || got != half {
			t.Errorf("the flow read %s, %v; want %s as it was sent", got, err, half)
		}
	})
	// The text of an error is for people, and a provider's may hold any byte.
	t.Run("the error in an attribute", func(t *testing.T) {
		var saved string
		if _, err := run(func(ctx workflow.Ctx) (string, error) {
			return "", workflow.Event(ctx, "e", "m", workflow.Attrs(slog.Any("err", errors.New(bad))))
		}, workflow.Observe(func(o workflow.Observed) {
			if o.Record.Kind == journal.KindEvent {
				saved = string(o.Record.Output)
			}
		})); err != nil || !strings.Contains(saved, good) && !strings.Contains(saved, `caf\ufffd`) {
			t.Errorf("%v, saved %s", err, saved)
		}
	})
}
