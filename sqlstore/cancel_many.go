package sqlstore

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// cancelChunk is how many runs one transaction of CancelMatching cancels: a
// cancel of 100,000 runs is 200 short writes, not one that holds every row.
const cancelChunk = 500

// CancelMatching implements backend.Querier: it cancels up to q.Limit matching
// runs, every one when 0 and none below 0, a page to a transaction. It answers how many; 0 means
// that none is left to cancel. An error after a page that committed comes with what was
// cancelled before it. The runs it cannot read are told, beside the number: they stop none
// of the others.
func (b *Backend) CancelMatching(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
	if q.Limit < 0 {
		return 0, nil, nil
	}
	total, limit := 0, q.Limit
	var changes []journal.Change
	var bad damagedRuns
	for {
		q.Limit = cancelChunk
		if limit > 0 {
			q.Limit = min(cancelChunk, limit-total)
		}
		p, err := b.cancelPage(ctx, q)
		total, changes, bad = total+p.n, append(changes, p.changes...), append(bad, p.bad...)
		if err != nil {
			return total, changes, err
		}
		if p.next == "" || limit > 0 && total >= limit {
			return total, changes, bad.err()
		}
		q.After = p.next
	}
}

// cancelled is what cancelPage did.
type cancelled struct {
	n       int            // the runs it cancelled or asked to stop
	next    workflow.RunID // the next page starts after it; "" after the last
	changes []journal.Change
	bad     damagedRuns // the runs it could not read, or whose parent
}

// cancelPage cancels one page of matching runs, all in one transaction. The page is
// found by a read of its own. When a row it needs cannot be read, a parent's say, each
// run gets a transaction of its own, and only the runs that need that row stay.
func (b *Backend) cancelPage(ctx context.Context, q backend.RunQuery) (out cancelled, err error) {
	var page backend.RunPage
	err = b.s.read(ctx, laneWork, func(x *sqlTx) error { // the scan, outside the write
		now, err := x.now()
		if err != nil {
			return err
		}
		at := strconv.FormatInt(nanos(now), 10)
		notAsked := "NOT (status = 'running' AND cancel_asked = 1 AND (lease_until = 0 OR lease_until > " + at + "))"
		page, out.bad, err = x.query(q, "status IN "+unendedStatuses, notAsked)
		return err
	})
	if err != nil {
		return out, err
	}
	out.next = page.Next
	ids := make([]journal.RunID, len(page.Runs))
	for i, r := range page.Runs {
		ids[i] = r.ID
	}
	n, changes, err := b.cancelRuns(ctx, q, ids)
	if unread := (*unreadableError)(nil); !errors.As(err, &unread) {
		out.n, out.changes = n, changes
		return out, err
	}
	for _, id := range ids {
		n, changes, err := b.cancelRuns(ctx, q, []journal.RunID{id})
		if unread := (*unreadableError)(nil); errors.As(err, &unread) {
			out.bad = append(out.bad, &unreadableError{run: id, err: unread})
			continue
		}
		if err != nil {
			return out, err
		}
		out.n, out.changes = out.n+n, append(out.changes, changes...)
	}
	return out, nil
}

// cancelRuns cancels runs that q found, in one transaction. A run that ended since then,
// or has another status than q asks for, since somebody resumed or reset it, is left
// alone. The rest of q cannot stop to match: a run's flow and labels never change, and
// one with an end time has ended.
func (b *Backend) cancelRuns(ctx context.Context, q backend.RunQuery, ids []journal.RunID) (n int, changes []journal.Change, err error) {
	err = b.s.inTx(ctx, func(x *sqlTx) error {
		n, changes = 0, nil
		// The page has runs of any depth, in the order of their ids: it is locked in
		// one walk with the parents its ends go to and the runs whose calls wait for
		// one of them to end, or two writes could deadlock.
		up, err := x.byParent(ids)
		if err != nil {
			return err
		}
		asked, err := x.askedBy(ids)
		if err != nil {
			return err
		}
		if err := x.lockFirst(ids, append(asked, runIDs(slices.Collect(maps.Keys(up)))...)); err != nil {
			return err
		}
		for _, id := range ids {
			st, err := x.Run(id) // as it is now, under its row's lock
			if err != nil {
				return err
			}
			x.at = time.Time{} // each run's end is read after the wait for its locks
			now, err := x.now()
			if err != nil {
				return err
			}
			over := x.leaseOver(id, now)
			if st == nil || st.Status.Ended() || st.Status == journal.RunRunning && st.CancelAsked && !over {
				continue
			}
			if len(q.Statuses) > 0 && !slices.Contains(q.Statuses, st.Status) {
				continue
			}
			cs, err := b.s.rules.Cancel(x.ctx, id, now, over)
			if err != nil {
				return err
			}
			n, changes = n+1, append(changes, cs...)
		}
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	return n, changes, nil
}
