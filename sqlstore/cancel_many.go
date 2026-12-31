package sqlstore

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// cancelChunk is how many matching runs one transaction of CancelMatching
// reads and cancels: a cancel of 100,000 runs is 200 short writes, each as
// Cancel does, not one that holds every row (6.9).
const cancelChunk = 500

// CancelMatching implements backend.Querier: up to q.Limit matching runs
// (every one when 0), found by a read, then each cancelled as Cancel does, a
// transaction per cancelChunk that reads only those runs. A run that ended
// between the two is left alone; flow and labels never change, so a found
// run still matches. Runs with nothing to cancel are not read, so 0 means
// none is left. An error after an earlier transaction committed is not told:
// the answer is what was cancelled, and the next call meets the error again.
func (b *Backend) CancelMatching(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
	total, limit := 0, q.Limit
	var changes []journal.Change
	for {
		q.Limit = cancelChunk
		if limit > 0 {
			q.Limit = min(cancelChunk, limit-total)
		}
		n, next, cs, err := b.cancelPage(ctx, q)
		if err != nil {
			if total > 0 {
				err = nil
			}
			return total, changes, err
		}
		total, changes = total+n, append(changes, cs...)
		if next == "" || limit > 0 && total >= limit {
			return total, changes, nil
		}
		q.After = next
	}
}

// cancelPage cancels one page of matching runs in one transaction and
// returns the id the next page starts after ("" after the last).
func (b *Backend) cancelPage(ctx context.Context, q backend.RunQuery) (n int, next workflow.RunID, changes []journal.Change, err error) {
	var page backend.RunPage
	err = b.s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error { // the scan, outside the write
		now, err := x.now()
		if err != nil {
			return err
		}
		at := strconv.FormatInt(nanos(now), 10)
		notAsked := "NOT (status = 'running' AND cancel_asked = 1 AND (lease_until = 0 OR lease_until > " + at + "))"
		page, err = x.query(q, "status IN "+unendedStatuses, notAsked)
		return err
	})
	if err != nil {
		return 0, "", nil, err
	}
	err = b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		n, changes = 0, nil
		// All of the page in one walk (design 6.5), and the parents its ends go to:
		// a page has runs of any depth, in the order of their ids.
		ids := make([]journal.RunID, len(page.Runs))
		for i, r := range page.Runs {
			ids[i] = r.ID
		}
		up, err := x.byParent(ids)
		if err != nil {
			return err
		}
		if err := x.lockFirst(ids, runIDs(slices.Collect(maps.Keys(up)))); err != nil {
			return err
		}
		for _, r := range page.Runs {
			st, err := x.Run(r.ID) // as it is now, under its row's lock
			if err != nil {
				return err
			}
			x.at = time.Time{} // each run's end is read after the wait for its locks
			now, err := x.now()
			if err != nil {
				return err
			}
			over := x.leaseOver(r.ID, now)
			if st == nil || st.Status.Ended() || st.Status == journal.RunRunning && st.CancelAsked && !over {
				continue
			}
			cs, err := b.s.rules.Cancel(ctx, r.ID, now, over)
			if err != nil {
				return err
			}
			n, changes = n+1, append(changes, cs...)
		}
		return nil
	})
	return n, page.Next, changes, err
}
