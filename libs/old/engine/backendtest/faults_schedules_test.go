package backendtest_test

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var scheduleFaults = []fault{
	{"a schedule's input is lost", []string{"schedules/row-keeps-every-field"}, always(on{listed: func(r *backend.ScheduleRow) { r.Def.Input = nil }})},
	{"a schedule's zone is lost", []string{"schedules/row-keeps-every-field", "schedules/a-zone-means-the-same-hours"}, always(on{listed: func(r *backend.ScheduleRow) { r.Def.Spec.Loc = time.UTC }})},
	{"every deploy replaces a schedule", []string{"schedules/revision-rules"}, always(on{schedule: func(r *backend.ScheduleRow) { r.Def.Revision += int(counter.Add(100)) }})},
	{"an operator cannot make a schedule", []string{"schedules/an-operator-makes-one"}, func(b *memory.Backend) on {
		return on{putSchedule: func(ctx context.Context, row backend.ScheduleRow, op bool) error {
			if rows, _ := b.ListSchedules(ctx); op && len(rows) == 0 {
				return journal.ErrNotFound
			}
			return b.PutSchedule(ctx, row, op)
		}}
	}},
	{"every caller moves a schedule on", []string{"schedules/advance-is-compare-and-set", "schedules/advance-records-the-tick"}, func(b *memory.Backend) on {
		return on{advance: func(ctx context.Context, seen backend.ScheduleRow, next, tick time.Time, run workflow.RunID) (bool, error) {
			rows, _ := b.ListSchedules(ctx)
			for _, r := range rows {
				if r.Def.Flow == seen.Def.Flow && r.Def.Name == seen.Def.Name {
					return b.Advance(ctx, r, next, tick, run)
				}
			}
			return false, nil
		}}
	}},
	{"a schedule forgets its last tick", []string{"schedules/advance-records-the-tick"}, func(b *memory.Backend) on {
		return on{advance: func(ctx context.Context, seen backend.ScheduleRow, next, _ time.Time, _ workflow.RunID) (bool, error) {
			return b.Advance(ctx, seen, next, time.Time{}, "")
		}}
	}},
	{"a tick moves a schedule that was changed since", []string{"schedules/a-change-during-a-tick-counts"}, func(b *memory.Backend) on {
		return on{advance: func(ctx context.Context, seen backend.ScheduleRow, next, tick time.Time, run workflow.RunID) (bool, error) {
			rows, _ := b.ListSchedules(ctx)
			for _, r := range rows {
				if r.Def.Flow == seen.Def.Flow && r.Def.Name == seen.Def.Name {
					seen.Writes = r.Writes
				}
			}
			return b.Advance(ctx, seen, next, tick, run)
		}}
	}},
	{"a replaced schedule forgets the tick it owes", []string{"schedules/a-due-row-keeps-its-time"}, func(b *memory.Backend) on {
		return on{putSchedule: func(ctx context.Context, row backend.ScheduleRow, op bool) error {
			_ = b.DeleteSchedule(ctx, row.Def.Flow, row.Def.Name)
			return b.PutSchedule(ctx, row, op)
		}}
	}},
	{"SetSchedulePaused writes nothing", []string{"schedules/firedue-skips-paused-and-not-due"}, always(on{nothing: "SetSchedulePaused"})},
	{"FireDue returns every schedule", []string{"schedules/firedue-skips-paused-and-not-due"}, func(b *memory.Backend) on {
		return on{fire: func(ctx context.Context, _ int) ([]backend.ScheduleRow, error) { return b.ListSchedules(ctx) }}
	}},
	{"FireDue goes by the names", []string{"schedules/firedue-longest-due-first"}, func(b *memory.Backend) on {
		return on{fire: func(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
			got, err := b.FireDue(ctx, 1000)
			slices.SortFunc(got, func(x, y backend.ScheduleRow) int { return strings.Compare(x.Def.Name, y.Def.Name) })
			return got[:min(len(got), n)], err
		}}
	}},
	{"FireDue has no bound", []string{"schedules/firedue-up-to-n"}, func(b *memory.Backend) on {
		return on{fire: func(ctx context.Context, _ int) ([]backend.ScheduleRow, error) { return b.FireDue(ctx, 1000) }}
	}},
	{"FireDue returns the same few for ever", []string{"schedules/firedue-up-to-n"}, func(b *memory.Backend) on {
		var few []backend.ScheduleRow
		return on{fire: func(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
			got, err := b.FireDue(ctx, n)
			if n == 2 && few == nil {
				few = got
			}
			if n == 2 {
				got = few
			}
			return got, err
		}}
	}},
	{"a schedule is always as it was seen", []string{"schedules/as-seen-until-paused-changed-moved-or-gone"}, always(on{
		asSeen: func(context.Context, backend.ScheduleRow) (bool, error) { return true, nil },
	})},
	{"DeleteSchedule writes nothing", []string{"schedules/delete"}, always(on{nothing: "DeleteSchedule"})},
}
