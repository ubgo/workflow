package enginetest_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestCancelMatchingTellsThatItStopped: a cancel of all runs works page by page. When the
// second page fails, the answer is the count of the first one and the error: a caller that
// asked for all would take the count alone for all there were.
func TestCancelMatchingTellsThatItStopped(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, limited(t, 2*time.Minute), e, nil)
		const page = 500
		news := make([]backend.NewRun, page+1)
		for i := range news {
			news[i] = planRun()
		}
		if _, err := r.be.Create(r.ctx, news...); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(r.ctx)
		defer cancel()
		var scans atomic.Int32
		be := watchedStore(t, e, r.s, r.loc, &faults{every: func(q string) {
			if strings.Contains(q, "AND cancel_asked = 1 AND (lease_until = 0") && scans.Add(1) == 2 {
				cancel()
			}
		}})
		n, changes, err := be.CancelMatching(ctx, backend.RunQuery{})
		if n != page || len(changes) != page || !errors.Is(err, context.Canceled) {
			t.Errorf("stopped after a page of %d: %d cancelled, %d changes, %v; want the page and the error", page, n, len(changes), err)
		}
	})
}

// TestAPageOfCancelsLocksWhoWaitsForThemFirst (Postgres): the call of a run deeper in another tree
// waits for the end of a run that a page cancels. That end writes the run that waits, so it
// is locked in its turn, the deeper one first: while the page waits for it, it holds nothing
// that a write from there on up could need.
func TestAPageOfCancelsLocksWhoWaitsForThemFirst(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	top := r.running(nil)
	putChildCall(t, r.ctx, r.be, top, "c#0", journal.KindCall)
	kid := childRun(top, "c#0", "kid", 0, 0)
	r.add(kid)
	r.take(kid.ID)
	asked := planRun()
	r.add(asked)
	r.askedBy(asked.ID, kid.ID)
	release := holdRow(t, r.s.DB(), r.loc+"runs", kid.ID)
	defer release()
	done := make(chan error, 1)
	go func() {
		_, _, err := r.be.CancelMatching(r.ctx, backend.RunQuery{Statuses: []journal.RunStatus{journal.RunQueued}})
		done <- err
	}()
	r.blocked(1)
	r.free("a page of cancels that waits for a run below another tree", asked.ID)
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := r.status(asked.ID); got != journal.RunCancelled {
		t.Errorf("the run is %s, want cancelled", got)
	}
}
