package memory

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// PutSchedule implements backend.Scheduler: it writes a schedule as code
// declares it, or as an operator changes it. A lower Revision than the row's
// writes nothing, and is no error; the same one with another declaration is
// ErrMisuse: raise the Revision.
func (b *Backend) PutSchedule(_ context.Context, row backend.ScheduleRow, byOperator bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	row = clone(row)
	k := keyOf(row.Def.Flow, row.Def.Name)
	old := b.sched[k]
	row.Writes = 1
	if old != nil {
		row.Writes = old.Writes + 1
	}
	if old != nil && !old.Next.IsZero() && !old.Next.After(b.clock.Now()) {
		row.Next = old.Next // due: the tick is still to fire, or to be passed over by its misfire policy
	}
	switch {
	case old == nil && byOperator: // no hash: code never declared it
		row.Def.Revision, row.Hash = 0, ""
		b.sched[k] = &row
	case old == nil:
		r := row
		b.sched[k] = &r
	case byOperator: // spec, input and options; never the revision or the hash
		row.Def.Revision, row.Hash = old.Def.Revision, old.Hash
		row.Paused, row.LastTick, row.LastRun = old.Paused, old.LastTick, old.LastRun
		*old = row
	case row.Def.Revision > old.Def.Revision || old.Hash == "": // an operator's row is below every declaration
		row.Paused, row.LastTick, row.LastRun = old.Paused, old.LastTick, old.LastRun
		*old = row
	case row.Def.Revision == old.Def.Revision && row.Hash != old.Hash:
		return fmt.Errorf("%w: schedule %s of flow %s is declared otherwise under revision %d: raise its Revision", journal.ErrMisuse, row.Def.Name, row.Def.Flow, row.Def.Revision)
	}
	return nil
}

// DeleteSchedule implements backend.Scheduler; an unknown schedule is
// ErrNotFound. Code that declares it puts it back when it starts.
func (b *Backend) DeleteSchedule(_ context.Context, flow, name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sched[keyOf(flow, name)] == nil {
		return fmt.Errorf("%w: schedule %s of flow %s", journal.ErrNotFound, name, flow)
	}
	delete(b.sched, keyOf(flow, name))
	return nil
}

// ListSchedules implements backend.Scheduler: every schedule, by flow and
// name.
func (b *Backend) ListSchedules(context.Context) ([]backend.ScheduleRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.schedules(func(*backend.ScheduleRow) bool { return true }), nil
}

// schedules are the schedules that keep takes, by flow and name.
func (b *Backend) schedules(keep func(*backend.ScheduleRow) bool) []backend.ScheduleRow {
	var out []backend.ScheduleRow
	for _, r := range b.sched {
		if keep(r) {
			out = append(out, clone(*r))
		}
	}
	slices.SortFunc(out, func(x, y backend.ScheduleRow) int {
		return cmp.Or(cmp.Compare(x.Def.Flow, y.Def.Flow), cmp.Compare(x.Def.Name, y.Def.Name))
	})
	return out
}

// FireDue implements backend.Scheduler: up to n schedules that are due and not
// paused, those that are due longest first. It moves none: Advance does.
func (b *Backend) FireDue(_ context.Context, n int) ([]backend.ScheduleRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	due := func(r *backend.ScheduleRow) bool { return !r.Paused && !r.Next.IsZero() && !r.Next.After(now) }
	out := b.schedules(due)
	slices.SortStableFunc(out, func(x, y backend.ScheduleRow) int { return x.Next.Compare(y.Next) })
	return out[:min(len(out), backend.UpTo(n))], nil
}

// Advance implements backend.Scheduler: it moves a schedule's next fire time from
// that of seen to next. false means that another caller moved it first, that
// PutSchedule wrote it since, or that it is gone.
func (b *Backend) Advance(_ context.Context, seen backend.ScheduleRow, next, tick time.Time, run workflow.RunID) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.sched[keyOf(seen.Def.Flow, seen.Def.Name)]
	if r == nil || !r.Next.Equal(seen.Next) || r.Writes != seen.Writes {
		return false, nil
	}
	r.Next = next
	if !tick.IsZero() {
		r.LastTick, r.LastRun = tick, run
	}
	return true, nil
}

// AsSeen implements backend.Scheduler: whether seen may still start its ticks.
func (b *Backend) AsSeen(_ context.Context, seen backend.ScheduleRow) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.sched[keyOf(seen.Def.Flow, seen.Def.Name)]
	return r != nil && !r.Paused && r.Next.Equal(seen.Next) && r.Writes == seen.Writes, nil
}

// SetSchedulePaused implements backend.Scheduler: it stops the ticks of a
// schedule or lets them go on; an unknown one is ErrNotFound. The next fire
// time stays, so a schedule let go on after it may be due at once.
func (b *Backend) SetSchedulePaused(_ context.Context, flow, name string, paused bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.sched[keyOf(flow, name)]
	if r == nil {
		return fmt.Errorf("%w: schedule %s of flow %s", journal.ErrNotFound, name, flow)
	}
	r.Paused = paused
	return nil
}
