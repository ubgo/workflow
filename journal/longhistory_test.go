package journal_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// A run whose history grows long gets one line on its page that says so, by its
// records or by the bytes of its results, long before it stops at its limit
// (design 5.4).
func TestALongHistoryIsSaidOnce(t *testing.T) {
	for _, c := range []struct {
		name        string
		calls, size int
		lines       int
	}{
		{"short", 1_999, 2, 0},
		{"many calls", 2_100, 2, 1},
		{"big results", 5, 1 << 20, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, s := context.Background(), journal.NewMemoryJournal()
			b, err := s.Begin(ctx, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`1`), InputFP: "1", Now: time.Now()})
			if err != nil {
				t.Fatal(err)
			}
			out := []byte(`"` + strings.Repeat("x", c.size-2) + `"`)
			for i := range c.calls {
				r := journal.Record{Key: fmt.Sprintf("c%d#0", i), ID: fmt.Sprintf("c%d", i), Kind: journal.KindRun, Status: journal.StatusDone, Attempt: 1, Output: out}
				if err := s.Put(ctx, "r", b.Lease, r); err != nil {
					t.Fatal(err)
				}
			}
			v, err := s.View(ctx, "r")
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			for _, l := range v.Page {
				if strings.Contains(string(l.Output), "the history is getting long") {
					n++
				}
			}
			if n != c.lines {
				t.Errorf("%d lines about the history, want %d: %+v", n, c.lines, v.Page)
			}
		})
	}
}
