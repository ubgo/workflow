package sqlstore

import (
	"context"
	"errors"
	"testing"
)

// TestTheLastTryWaitsForNoOther: the ctx ends in the last try of a transaction. No other
// try comes, so nothing waits, and the error is that of the try alone.
func TestTheLastTryWaitsForNoOther(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	tries := 0
	err := retry(ctx, uniqueViolation, func() error {
		if tries++; tries == maxTxAttempts {
			cancel()
		}
		return refusedKey{}
	})
	if tries != maxTxAttempts || !errors.Is(err, refusedKey{}) || errors.Is(err, context.Canceled) {
		t.Errorf("after %d tries: %v; want the error of try %d alone", tries, err, maxTxAttempts)
	}
}
