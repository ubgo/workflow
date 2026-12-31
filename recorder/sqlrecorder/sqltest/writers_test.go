package sqltest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// Writers on several connections that all create one run end with one row.
func TestConcurrentWriters(t *testing.T) {
	t.Parallel()
	each(t, func(t *testing.T, open func(t *testing.T) *sqlrecorder.Store) {
		s, ctx := open(t), context.Background()
		var wg sync.WaitGroup
		errs := make(chan error, 32)
		for i := range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w := at.Add(time.Duration(i) * time.Second)
				errs <- s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "r1", Flow: "f", Status: workflow.StatusRunning, At: w, Labels: map[string]string{"n": fmt.Sprint(i)}}})
				errs <- s.PutCalls(ctx, "r1", []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusRunning, At: w}})
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		r, err := s.Run(ctx, "r1")
		if err != nil || len(r.Calls) != 1 || len(r.Labels) != 1 || !r.At.Equal(at.Add(15*time.Second)) {
			t.Fatalf("run %+v %v", r, err)
		}
	})
}

// Writers on different runs never stand in each other's way: every write
// lands with no retry at all, so none can use its retries up.
func TestWritersOnDifferentRuns(t *testing.T) {
	t.Parallel()
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		s, err := sqlrecorder.New(r.db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithRetries(0))
		if err != nil {
			t.Fatal(err)
		}
		const writers, runs = 4, 800
		var wg sync.WaitGroup
		errs := make(chan error, 2*runs)
		for w := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := w; i < runs; i += writers {
					id := workflow.RunID(fmt.Sprintf("r%04d", i))
					errs <- s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: id, Flow: "f", Status: workflow.StatusRunning, At: at, Created: at,
						Labels: map[string]string{"n": fmt.Sprint(i % 7)}}})
					errs <- s.PutCalls(ctx, id, []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: at}})
				}
			}()
		}
		wg.Wait()
		close(errs)
		lost := 0
		for err := range errs {
			if err != nil {
				lost++
				t.Log(err)
			}
		}
		if lost > 0 {
			t.Fatalf("%d writes lost", lost)
		}
	})
}
