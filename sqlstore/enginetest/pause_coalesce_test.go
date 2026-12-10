package enginetest

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore"
)

// pausedCoalesce starts one client with a paused Workflow.Coalesce
// (KeepLast) workflow "rebuild" that records each payload it runs, plus a
// busy unpaused workflow "noise" whose runs and keys share the tables, as
// in an app where other work goes on while one workflow is held.
func pausedCoalesce(t *testing.T, e engine) (*sqlstore.Client, *sql.DB, func() []string) {
	t.Helper()
	db, prefix := e.open(t)
	c := newClient(t, e, db, prefix)
	var mu sync.Mutex
	var ran []string
	if err := c.Register(workflow.Workflow{
		Name:     "rebuild",
		Coalesce: &workflow.Coalesce{Payload: workflow.CoalesceKeepLast},
		Steps: []workflow.Step{{Name: "a", Run: func(_ context.Context, in []byte) ([]byte, error) {
			mu.Lock()
			ran = append(ran, string(in))
			mu.Unlock()
			return nil, nil
		}}},
	}); err != nil {
		t.Fatalf("Register rebuild: %v", err)
	}
	if err := c.Register(workflow.Workflow{
		Name:  "noise",
		Steps: []workflow.Step{{Name: "a", Run: func(context.Context, []byte) ([]byte, error) { return nil, nil }}},
	}); err != nil {
		t.Fatalf("Register noise: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := c.Pause(ctx, workflow.PauseTarget{Workflow: "rebuild"}); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return c, db, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), ran...)
	}
}

// settle lets the client's dispatcher run several admission passes, the
// moments at which a held run used to leave the queue.
func settle(c *sqlstore.Client) {
	c.Wake()
	time.Sleep(20 * testPoll)
}

// rebuildRuns lists the runs of "rebuild", newest first (one page is
// plenty: the test stores at most a few).
func rebuildRuns(t *testing.T, c *sqlstore.Client) []workflow.RunInfo {
	t.Helper()
	page, err := c.Runs(context.Background(), workflow.RunQuery{Workflow: "rebuild"})
	if err != nil {
		t.Fatalf("Runs: %v", err)
	}
	return page.Runs
}

// TestPausedCoalesceKeepsOneRun: while a Workflow.Coalesce workflow is
// paused, its queued run stays in the queue, so every later enqueue of the
// key folds into it: EnqueueTx twice in one transaction and once more in a
// second, with the dispatcher running admission passes in between, and a
// plain Enqueue, leave exactly one run, which runs once with the last
// payload after Resume. Admission used to ignore the pause: the run was
// admitted (left the queue) while held, and the next enqueue stored a
// second run pending behind it.
func TestPausedCoalesceKeepsOneRun(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			c, db, ran := pausedCoalesce(t, e)
			// Other work holds keys and moves through the queue meanwhile.
			for _, k := range []string{"n1", "n2", "n3"} {
				if _, err := c.Enqueue(ctx, workflow.Job{Workflow: "noise", IdempotencyKey: k}); err != nil {
					t.Fatalf("Enqueue noise: %v", err)
				}
			}
			job := func(p string) workflow.Job {
				return workflow.Job{Workflow: "rebuild", IdempotencyKey: "widgets", Payload: []byte(p)}
			}
			inTx := func(payloads ...string) []workflow.RunRef {
				t.Helper()
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback() }()
				var refs []workflow.RunRef
				for _, p := range payloads {
					ref, err := c.EnqueueTx(ctx, tx, job(p))
					if err != nil {
						t.Fatalf("EnqueueTx %s: %v", p, err)
					}
					refs = append(refs, ref)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
				return refs
			}
			first := inTx(`"p1"`, `"p2"`)
			settle(c)
			second := inTx(`"p3"`)
			settle(c)
			plain, err := c.Enqueue(ctx, job(`"p4"`))
			if err != nil {
				t.Fatalf("Enqueue: %v", err)
			}
			settle(c)
			for i, ref := range append(append(first[1:], second...), plain) {
				if ref != first[0] {
					t.Errorf("enqueue %d while paused named run %+v, want the queued run %+v", i+2, ref, first[0])
				}
			}
			runs := rebuildRuns(t, c)
			if len(runs) != 1 {
				for _, r := range runs {
					t.Logf("run %+v: %s", r.Ref, r.Status)
				}
				t.Fatalf("runs of the key while paused: %d, want 1", len(runs))
			}
			if runs[0].Status != workflow.StatusQueued {
				t.Fatalf("the held run is %s, want %s", runs[0].Status, workflow.StatusQueued)
			}
			if got := ran(); len(got) != 0 {
				t.Fatalf("a paused run executed: %v", got)
			}

			if err := c.Resume(ctx, workflow.PauseTarget{Workflow: "rebuild"}); err != nil {
				t.Fatalf("Resume: %v", err)
			}
			waitStatus(t, c, first[0], workflow.StatusSucceeded)
			settle(c)
			if got := ran(); len(got) != 1 || got[0] != `"p4"` {
				t.Fatalf("payloads run after Resume: %v, want one run with the last payload \"p4\"", got)
			}
			if n := len(rebuildRuns(t, c)); n != 1 {
				t.Fatalf("runs of the key after Resume: %d, want 1", n)
			}
		})
	}
}
