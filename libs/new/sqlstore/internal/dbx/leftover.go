package dbx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
)

const (
	// freshTries is how often Fresh sends a statement: several connections of a pool may
	// have an error left on them.
	freshTries = 8

	// freshWithin is how long Fresh goes on. A deadline that was left is there at once; a
	// failure that took longer is of this call: a deadline that the app gives its
	// connections, or a login that got no answer.
	freshWithin = time.Second
)

// Fresh calls send, and again while it fails at once for a deadline that is not ctx's. That
// is mostly the deadline of an earlier call on the connection: when a statement takes long to
// send, pgx reads on in the background, and a call that is cancelled just as it ends may
// leave its deadline there, for the next call to read. The driver closes a connection that
// fails so, and the next try has another. The statement may have run: send is for what does no
// harm twice, a BEGIN or a read.
func Fresh(ctx context.Context, send func() error) error { return fresh(ctx, freshWithin, send) }

func fresh(ctx context.Context, within time.Duration, send func() error) (err error) {
	began := time.Now()
	for range freshTries {
		if err = send(); !errors.Is(err, os.ErrDeadlineExceeded) {
			return err
		}
		if end := ctx.Err(); end != nil {
			if !errors.Is(err, end) {
				err = fmt.Errorf("%w: %w", end, err)
			}
			return err
		}
		if time.Since(began) >= within {
			return err
		}
	}
	return err
}
