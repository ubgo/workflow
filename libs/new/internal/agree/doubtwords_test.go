package agree_test

import (
	"context"

	"github.com/ubgo/workflow"
)

// refund is a refund that ends with err.
type refund struct{ err error }

func (refund) Name() string { return "refund" }
func (refund) Keyed() bool  { return true }
func (r refund) Run(ctx context.Context, _ string) (string, error) {
	_, _ = workflow.CallKey(ctx)
	return "back", r.err
}
