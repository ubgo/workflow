package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net"
	"os"
	"testing"
)

// TestCutShortNamesTheContext: a transaction that database/sql rolled back
// because the caller's ctx ended reports that ctx's error, not only that the
// transaction is over. Any other error, and any error under a live ctx, is
// left as it is.
func TestCutShortNamesTheContext(t *testing.T) {
	live := t.Context()
	ended, cancel := context.WithCancel(live)
	cancel()
	other := errors.New("a unique key")
	for _, c := range []struct {
		name  string
		ctx   context.Context
		err   error
		names bool // the ctx's error is in it
	}{
		{"rolled back", ended, sql.ErrTxDone, true},
		{"its connection closed", ended, driver.ErrBadConn, true},
		{"its statement was still being sent", ended, &net.OpError{Op: "write", Err: os.ErrDeadlineExceeded}, true},
		{"another error", ended, other, false},
		{"rolled back with the ctx alive", live, sql.ErrTxDone, false},
		{"no error", ended, nil, false},
	} {
		got := cutShort(c.ctx, c.err)
		if !errors.Is(got, c.err) {
			t.Errorf("%s: %v no longer says %v", c.name, got, c.err)
		}
		if errors.Is(got, context.Canceled) != c.names {
			t.Errorf("%s: %v; names the ctx: want %v", c.name, got, c.names)
		}
	}
}
