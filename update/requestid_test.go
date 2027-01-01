package update_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/update"
)

// What the doc of Request.ID says a request made by hand can be named.
func TestTheIDOfARequestMadeByHand(t *testing.T) {
	for id, fits := range map[string]bool{
		"1":                      true,
		"Click._-:@+=1":          true,
		strings.Repeat("x", 122): true,
		strings.Repeat("x", 123): false,
		"click 1":                false,
		"click/1":                false,
		"klick-é":                false,
	} {
		fl := workflow.Define("named", func(ctx workflow.Ctx, n int) (int, error) {
			return update.Reply(ctx, update.Request[int]{ID: id, Body: n}, func(_ context.Context, n int) (int, error) { return n + 1, nil })
		})
		got, err := workflow.RunInline(t.Context(), fl, 2)
		if fits && (err != nil || got != 3) || !fits && !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("the ID %q: %d, %v; want it taken: %v", id, got, err, fits)
		}
	}
}
