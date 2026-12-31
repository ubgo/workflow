package contracttest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
)

// An action that runs a flow with RunInline is tried again after the flow charged a card.
// The charge is made once only when the inner run has both an id of the work and a store
// that stays. With one of them missing, the second try is another run and sends another
// key, as the doc of RunInline and the page about inline runs say.
func TestAFlowInsideAnActionNeedsAnIDAndAStore(t *testing.T) {
	id, store := workflow.RunIDOf("invoice-7"), func(t *testing.T) workflow.InlineOption { return workflow.Store(filestore.Dir(t.TempDir())) }
	for name, c := range map[string]struct {
		opts func(t *testing.T) []workflow.InlineOption
		keys int // that the provider sees
		ran  int // how often the inner charge ran
	}{
		"nothing":        {func(*testing.T) []workflow.InlineOption { return nil }, 2, 2},
		"an id alone":    {func(*testing.T) []workflow.InlineOption { return []workflow.InlineOption{id} }, 2, 2},
		"a store alone":  {func(t *testing.T) []workflow.InlineOption { return []workflow.InlineOption{store(t)} }, 2, 2},
		"an id, a store": {func(t *testing.T) []workflow.InlineOption { return []workflow.InlineOption{id, store(t)} }, 1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			opts, tries := c.opts(t), 0
			var keys []string
			inner := workflow.Define("inner", func(ctx workflow.Ctx, v string) (string, error) {
				return workflow.Do(ctx, "charge", keyedAct("charge", func(ctx context.Context, _ string) (string, error) {
					key, _ := workflow.CallKey(ctx)
					keys = append(keys, key)
					return "paid", nil
				}), v)
			})
			outer := workflow.Define("outer", func(ctx workflow.Ctx, v string) (string, error) {
				return workflow.Do(ctx, "bill", keyedAct("bill", func(ctx context.Context, v string) (string, error) {
					out, err := workflow.RunInline(ctx, inner, v, opts...)
					if tries++; tries == 1 && err == nil {
						return "", errors.New("the connection broke")
					}
					return out, err
				}), v, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}))
			})
			if out, err := workflow.RunInline(bg, outer, "x"); err != nil || out != "paid" || tries != 2 {
				t.Fatalf("setting: %q, %v after %d tries", out, err, tries)
			}
			if len(keys) != c.ran {
				t.Errorf("the charge ran %d times, want %d", len(keys), c.ran)
			}
			slices.Sort(keys)
			if n := len(slices.Compact(keys)); n != c.keys {
				t.Errorf("the provider saw %d keys, want %d", n, c.keys)
			}
		})
	}
}
