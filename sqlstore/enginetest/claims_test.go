package enginetest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore"
)

// TestHoldClaimsHandsNewWorkToAnotherClient is a deploy that cuts nothing:
// the old client runs a long step when the new one, built WithClaimsHeld,
// starts beside it. The new one takes nothing until it is let go; once the
// old one holds its claims, everything waiting and everything new runs on
// the new one, and the long step ends where it started, on its first
// attempt, longer after the hold than its lease lasts.
func TestHoldClaimsHandsNewWorkToAnotherClient(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			db, prefix := e.open(t)
			type start struct {
				client  string
				run     workflow.RunID
				attempt int
			}
			var mu sync.Mutex
			var starts []start
			seen := func() []start { mu.Lock(); defer mu.Unlock(); return append([]start(nil), starts...) }
			release := make(chan struct{})
			// Both clients register the same workflow; the handler knows its client.
			wf := func(client string) workflow.Workflow {
				return workflow.Workflow{Name: "deploy", Retry: *workflow.RetriesNone(), Steps: []workflow.Step{{Name: "a", Run: func(ctx context.Context, in []byte) ([]byte, error) {
					info, _ := workflow.StepInfoFrom(ctx)
					mu.Lock()
					starts = append(starts, start{client, info.RunID, info.Attempt})
					mu.Unlock()
					if string(in) == "long" {
						select {
						case <-release:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
					return in, nil
				}}}}
			}
			older := newClient(t, e, db, prefix, sqlstore.WithLease(testLease))
			ctx := startWith(t, older, wf("old"))
			long, err := older.Enqueue(ctx, workflow.Job{Workflow: "deploy", Payload: []byte("long")})
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, 5*time.Second, "the long step on the old client", func() bool { return len(seen()) == 1 })

			newer := newClient(t, e, db, prefix, sqlstore.WithClaimsHeld(), sqlstore.WithLease(testLease))
			startWith(t, newer, wf("new"))
			if !newer.ClaimsHeld() || older.ClaimsHeld() {
				t.Fatalf("held: new %v, old %v; want the new one only", newer.ClaimsHeld(), older.ClaimsHeld())
			}
			for range 5 {
				if _, err := newer.Enqueue(ctx, workflow.Job{Workflow: "deploy"}); err != nil {
					t.Fatal(err)
				}
			}
			waitFor(t, 10*time.Second, "five runs on the old client", func() bool { return len(seen()) == 6 })
			for _, s := range seen() {
				if s.client != "old" {
					t.Fatalf("a client built WithClaimsHeld ran %+v", s)
				}
			}

			if err := newer.ResumeClaims(ctx); err != nil {
				t.Fatal(err)
			}
			if err := older.HoldClaims(ctx); err != nil {
				t.Fatal(err)
			}
			for range 5 {
				if _, err := older.Enqueue(ctx, workflow.Job{Workflow: "deploy"}); err != nil {
					t.Fatal(err)
				}
			}
			waitFor(t, 10*time.Second, "five runs on the new client", func() bool { return len(seen()) == 11 })
			time.Sleep(testLease + testLease/2) // the held client still renews its lease
			close(release)
			waitStatus(t, newer, long, workflow.StatusSucceeded)
			got := seen()
			if len(got) != 11 {
				t.Fatalf("%d attempts, want 11: %+v", len(got), got)
			}
			for i, s := range got {
				want := "old"
				if i >= 6 {
					want = "new"
				}
				if s.client != want || s.attempt != 1 {
					t.Fatalf("attempt %d = %+v; want client %s, attempt 1", i, s, want)
				}
			}
		})
	}
}

// TestHoldClaimsReturnsAfterTheClaimInProgress: once HoldClaims returned,
// the number of attempts the client started never grows, whatever claims
// were under way when it was called.
func TestHoldClaimsReturnsAfterTheClaimInProgress(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			db, prefix := e.open(t)
			c := newClient(t, e, db, prefix, sqlstore.WithWorkers(8))
			var mu sync.Mutex
			claimed := 0
			ctx := startWith(t, c, workflow.Workflow{Name: "burst", Steps: []workflow.Step{{Name: "a", Run: func(_ context.Context, in []byte) ([]byte, error) {
				mu.Lock()
				claimed++
				mu.Unlock()
				return in, nil
			}}}})
			for round := range 5 {
				for range 20 {
					if _, err := c.Enqueue(ctx, workflow.Job{Workflow: "burst"}); err != nil {
						t.Fatal(err)
					}
				}
				if err := c.HoldClaims(ctx); err != nil {
					t.Fatal(err)
				}
				time.Sleep(20 * testPoll) // the attempts already claimed end
				mu.Lock()
				before := claimed
				mu.Unlock()
				time.Sleep(20 * testPoll)
				mu.Lock()
				after := claimed
				mu.Unlock()
				if after != before {
					t.Fatalf("round %d: %d attempts started after HoldClaims returned", round, after-before)
				}
				if err := c.ResumeClaims(ctx); err != nil {
					t.Fatal(err)
				}
			}
			waitFor(t, 20*time.Second, "every run", func() bool { mu.Lock(); defer mu.Unlock(); return claimed == 100 })
		})
	}
}
