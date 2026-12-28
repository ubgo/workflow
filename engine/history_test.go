package engine_test

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// many saves n calls.
var many = workflow.Define("hist", func(ctx workflow.Ctx, v in) (out, error) {
	for i := range 6 {
		if _, err := workflow.Run(ctx, "step"+strconv.Itoa(i), func(context.Context) (int, error) { return i, nil }); err != nil {
			return out{}, err
		}
	}
	return out{N: 6}, nil
})

// engine.History bounds a generation's history: a run that would grow past
// it stops, under the bound it ends done.
func TestHistoryLimit(t *testing.T) {
	small := newRig(t, engine.History(3, 1<<20))
	small.worker(small.eng, defs(many))
	h, err := many.Start(small.ctx, small.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(small.ctx); err == nil || !strings.Contains(err.Error(), "past its limit") {
		t.Fatalf("over the limit: %v, want the history limit error", err)
	}
	big := newRig(t, engine.History(10, 1<<20))
	big.worker(big.eng, defs(many))
	h, err = many.Start(big.ctx, big.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if o, err := h.Result(big.ctx); err != nil || o.N != 6 {
		t.Fatalf("under the limit: %v %v", o, err)
	}
}
