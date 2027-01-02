package lives

import (
	"context"
	"errors"
	"math/rand"

	"github.com/ubgo/workflow"
)

// provider makes an action, with a key or without.
type provider struct {
	keyed bool
	fn    func(ctx context.Context, in string) (string, error)
}

func (a provider) Name() string                                       { return "act" }
func (a provider) Keyed() bool                                        { return a.keyed }
func (a provider) Run(ctx context.Context, in string) (string, error) { return a.fn(ctx, in) }

func callKey(ctx context.Context) string { k, _ := workflow.CallKey(ctx); return k }

var errLost, errNo = errors.New("the reply was lost"), workflow.Permanent(errors.New("declined"))

func pick[T any](r *rand.Rand, of ...T) T { return of[r.Intn(len(of))] }
