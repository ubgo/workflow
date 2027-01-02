package contracttest

import (
	"context"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
)

// funcAct is an action made of a function, for the tests that care for what one
// does and not for its type.
type funcAct[In, Out any] struct {
	name  string
	keyed bool
	fn    func(context.Context, In) (Out, error)
}

func (a funcAct[In, Out]) Name() string                                { return a.name }
func (a funcAct[In, Out]) Keyed() bool                                 { return a.keyed }
func (a funcAct[In, Out]) Run(ctx context.Context, in In) (Out, error) { return a.fn(ctx, in) }

// keyedAct declares that its provider dedupes by the call's key.
func keyedAct[In, Out any](name string, fn func(context.Context, In) (Out, error)) funcAct[In, Out] {
	return funcAct[In, Out]{name, true, fn}
}

// plainAct declares no key.
func plainAct[In, Out any](name string, fn func(context.Context, In) (Out, error)) funcAct[In, Out] {
	return funcAct[In, Out]{name, false, fn}
}

// echoAct returns its input, and declares no key.
func echoAct[T any](name string) funcAct[T, T] {
	return plainAct(name, func(_ context.Context, in T) (T, error) { return in, nil })
}

// tryAct is an action whose tries end as run says, whatever the input.
func tryAct(keyed bool, run func(context.Context) (string, error)) funcAct[string, string] {
	return funcAct[string, string]{"try.act", keyed, func(ctx context.Context, _ string) (string, error) { return run(ctx) }}
}

func callKey(ctx context.Context) string { k, _ := workflow.CallKey(ctx); return k }

var errLost, errNo = errors.New("the reply was lost"), workflow.Permanent(errors.New("declined"))

// recordingT is a test that keeps what it is told, and goes on after a Fatalf.
type recordingT struct {
	all  []string // every line
	errs []string // those that fail a test
}

func (*recordingT) Helper()                   {}
func (b *recordingT) Logf(f string, a ...any) { b.all = append(b.all, fmt.Sprintf(f, a...)) }
func (b *recordingT) Errorf(f string, a ...any) {
	b.Logf(f, a...)
	b.errs = append(b.errs, fmt.Sprintf(f, a...))
}
func (b *recordingT) Fatalf(f string, a ...any) { b.Errorf(f, a...) }
