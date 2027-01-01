package dbx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
)

// TestFreshSendsAgainForALeftDeadlineAlone: only a deadline that is not ctx's own is a
// reason to send a statement again, and not for ever.
func TestFreshSendsAgainForALeftDeadlineAlone(t *testing.T) {
	left := fmt.Errorf("timeout: %w", os.ErrDeadlineExceeded)
	over, cancel := context.WithCancel(t.Context())
	cancel()
	for name, c := range map[string]struct {
		ctx   context.Context
		errs  []error // of each try; the last one of all that follow
		tries int
		want  error
	}{
		"none":              {t.Context(), []error{nil}, 1, nil},
		"one, then none":    {t.Context(), []error{left, nil}, 2, nil},
		"one, then another": {t.Context(), []error{left, errOther}, 2, errOther},
		"another":           {t.Context(), []error{errOther}, 1, errOther},
		"ctx has ended":     {over, []error{left}, 1, left},
		"each time":         {t.Context(), []error{left}, freshTries, left},
		"the deadline of a ctx": {
			t.Context(), []error{context.DeadlineExceeded}, 1, context.DeadlineExceeded,
		},
	} {
		tries := 0
		err := Fresh(c.ctx, func() error {
			tries++
			return c.errs[min(tries, len(c.errs))-1]
		})
		if tries != c.tries || !errors.Is(err, c.want) {
			t.Errorf("%s: %d tries, %v; want %d, %v", name, tries, err, c.tries, c.want)
		}
		if end := c.ctx.Err(); end != nil && !errors.Is(err, end) {
			t.Errorf("%s: %v does not say that ctx ended", name, err)
		}
	}
}

// TestFreshTakesASlowFailureForItsOwn: a deadline that took its time is of this call, as one
// that the app gives its connections. Waiting for it eight times would hold the caller up.
func TestFreshTakesASlowFailureForItsOwn(t *testing.T) {
	tries := 0
	err := fresh(t.Context(), 0, func() error { tries++; return os.ErrDeadlineExceeded })
	if tries != 1 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("%d tries, %v; want one, and its error", tries, err)
	}
}

var errOther = errors.New("another failure")
