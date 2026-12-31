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

func schedKey(flow, name string) string { return flow + "\x00" + name }

// PutSchedule implements backend.Scheduler.
func (b *Backend) PutSchedule(_ context.Context, row backend.ScheduleRow, byOperator bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	row = clone(row)
	k := schedKey(row.Def.Flow, row.Def.Name)
	old := b.sched[k]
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
		row.Def.Revision, row.Hash, row.Paused, row.LastTick, row.LastRun = old.Def.Revision, old.Hash, old.Paused, old.LastTick, old.LastRun
		*old = row
	case row.Def.Revision > old.Def.Revision || old.Hash == "": // an operator's row is below every declaration
		row.Paused, row.LastTick, row.LastRun = old.Paused, old.LastTick, old.LastRun
		*old = row
	case row.Def.Revision == old.Def.Revision && row.Hash != old.Hash:
		return fmt.Errorf("%w: schedule %s of flow %s is declared otherwise under revision %d: raise its Revision", journal.ErrMisuse, row.Def.Name, row.Def.Flow, row.Def.Revision)
	}
	return nil
}

// DeleteSchedule implements backend.Scheduler.
func (b *Backend) DeleteSchedule(_ context.Context, flow, name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sched[schedKey(flow, name)] == nil {
		return fmt.Errorf("%w: schedule %s of flow %s", journal.ErrNotFound, name, flow)
	}
	delete(b.sched, schedKey(flow, name))
	return nil
}

// ListSchedules implements backend.Scheduler.
func (b *Backend) ListSchedules(context.Context) ([]backend.ScheduleRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.schedules(func(*backend.ScheduleRow) bool { return true }, -1), nil
}

func (b *Backend) schedules(keep func(*backend.ScheduleRow) bool, n int) []backend.ScheduleRow {
	var out []backend.ScheduleRow
	for _, r := range b.sched {
		if keep(r) {
			out = append(out, clone(*r))
		}
	}
	slices.SortFunc(out, func(x, y backend.ScheduleRow) int {
		return cmp.Or(cmp.Compare(x.Def.Flow, y.Def.Flow), cmp.Compare(x.Def.Name, y.Def.Name))
	})
	if n >= 0 && len(out) > n {
		out = out[:n]
	}
	return out
}

// FireDue implements backend.Scheduler.
func (b *Backend) FireDue(_ context.Context, n int) ([]backend.ScheduleRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	return b.schedules(func(r *backend.ScheduleRow) bool { return !r.Paused && !r.Next.IsZero() && !r.Next.After(now) }, n), nil
}

// Advance implements backend.Scheduler.
func (b *Backend) Advance(_ context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.sched[schedKey(flow, name)]
	if r == nil || !r.Next.Equal(prev) {
		return false, nil
	}
	r.Next = next
	if !tick.IsZero() {
		r.LastTick, r.LastRun = tick, run
	}
	return true, nil
}

// SetSchedulePaused implements backend.Scheduler.
func (b *Backend) SetSchedulePaused(_ context.Context, flow, name string, paused bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.sched[schedKey(flow, name)]
	if r == nil {
		return fmt.Errorf("%w: schedule %s of flow %s", journal.ErrNotFound, name, flow)
	}
	r.Paused = paused
	return nil
}
