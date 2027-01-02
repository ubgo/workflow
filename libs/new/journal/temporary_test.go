package journal

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// passes is an error that says of itself whether it may pass.
type passes bool

func (e passes) Error() string   { return fmt.Sprintf("temporary: %v", bool(e)) }
func (e passes) Temporary() bool { return bool(e) }

// Of joined errors each is asked whether it is temporary, in whatever order they stand.
func TestEachOfJoinedErrorsIsAskedIfItIsTemporary(t *testing.T) {
	plain := errors.New("no")
	for _, c := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{plain, false},
		{passes(true), true},
		{passes(false), false},
		{errors.Join(passes(false), passes(true)), true},
		{errors.Join(passes(true), passes(false)), true},
		{fmt.Errorf("%w and %w", passes(false), fmt.Errorf("x: %w", passes(true))), true},
		{errors.Join(passes(false), plain), false},
		{errors.Join(passes(false), context.DeadlineExceeded), true},
	} {
		if got := Temporary(c.err); got != c.want {
			t.Errorf("%v: %v, want %v", c.err, got, c.want)
		}
	}
}
