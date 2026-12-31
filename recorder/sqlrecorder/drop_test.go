package sqlrecorder

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// Only an error of the write timeout names the option that raises it. A dial
// that ran into the driver's own limit matches context.DeadlineExceeded too, and
// so does a ctx of the caller that ended.
func TestOnlyTheWriteTimeoutAsksForMoreTime(t *testing.T) {
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	slow := fmt.Errorf("prune run a: %w (%w)", dbconn.ErrSlow, context.DeadlineExceeded)
	_, dial := (&net.Dialer{Timeout: time.Nanosecond}).Dial("tcp", "127.0.0.1:1") // over before it begins
	if !errors.Is(dial, context.DeadlineExceeded) {
		t.Fatalf("a dial that ran into its limit: %v", dial)
	}
	for name, c := range map[string]struct {
		ctx  context.Context
		err  error
		hint bool
	}{
		"the write timeout":            {t.Context(), slow, true},
		"after the caller's ctx":       {ended, slow, false},
		"a limit of the driver":        {t.Context(), fmt.Errorf("prune run a: %w", dial), false},
		"an earlier limit of a caller": {t.Context(), fmt.Errorf("prune run a: %w", context.DeadlineExceeded), false},
	} {
		got := tooSlow(c.ctx, c.err)
		if !errors.Is(got, c.err) || strings.Contains(got.Error(), "WithWriteTimeout") != c.hint {
			t.Errorf("%s: %v", name, got)
		}
	}
	if err := tooSlow(t.Context(), nil); err != nil {
		t.Error(err)
	}
}
