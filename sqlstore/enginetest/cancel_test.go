package enginetest_test

import (
	"context"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestCancelledWritesFreeTheStore cancels writes at random moments from
// many goroutines; afterwards a write must still go through at once. A
// write cut short by its caller's ctx must never leave the database locked.
func TestCancelledWritesFreeTheStore(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		be := e.Open(t, e.Loc(t)).Backend()
		var wg sync.WaitGroup
		for g := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range 150 {
					ctx, cancel := context.WithCancel(context.Background())
					// The ctx ends at some moment inside the write.
					go func() { time.Sleep(time.Duration(rand.IntN(400)) * time.Microsecond); cancel() }()
					_, _ = be.Create(ctx, engine.NewRun{ID: journal.NewRunID(), Flow: "f", Key: "", Instance: journal.NewInstanceID(), Writer: "w", Version: 1, Codec: "json", InputFP: "sha256:0"})
					_ = g
					_ = i
					cancel()
				}
			}()
		}
		wg.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := be.Create(ctx, engine.NewRun{ID: journal.NewRunID(), Flow: "f", Instance: journal.NewInstanceID(), Writer: "w", Version: 1, Codec: "json", InputFP: "sha256:0"}); err != nil {
			t.Fatalf("a write after the cancelled ones: %v", err)
		}
	})
}
