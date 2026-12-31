package backendtest_test

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// query is a fault that changes what Query is given.
func query(change func(*backend.RunQuery)) func(*memory.Backend) on { return always(on{query: change}) }

// snapshot is a fault that changes what Snapshot answers.
func snapshot(change func(*journal.Snapshot)) func(*memory.Backend) on {
	return always(on{snapshot: change})
}

var readFaults = []fault{
	{"nobody is told that a history is long", []string{"view/a-long-history-is-said-once"}, always(on{view: func(v *journal.View) { v.Page = nil }})},
	{"every write says that the history is long", []string{"view/a-long-history-is-said-once"}, always(on{view: func(v *journal.View) {
		for range len(v.Records) {
			v.Page = append(v.Page, journal.Record{Output: []byte("the history is getting long")})
		}
	}})},
	{"a row does not say its key", []string{"get/by-flow-and-key"}, row(func(r *backend.RunRow) { r.Key = "" })},
	{"a query ignores its labels", []string{"query/filters"}, query(func(q *backend.RunQuery) { q.Labels = nil })},
	{"a query ignores its statuses", []string{"query/filters"}, query(func(q *backend.RunQuery) { q.Statuses = nil })},
	{"a query ignores EndedBefore", []string{"query/ended-before"}, query(func(q *backend.RunQuery) { q.EndedBefore = time.Time{} })},
	{"a query ignores its limit", []string{"query/pages"}, query(func(q *backend.RunQuery) { q.Limit = 0 })},
	{"a page says it is the last", []string{"query/pages"}, always(on{page: func(p *backend.RunPage) { p.Next = "" }})},
	{"CancelMatching writes nothing", []string{"query/cancel-matching-counts-what-it-cancels"}, always(on{
		cancels: func(context.Context, backend.RunQuery) (int, []journal.Change, error) { return 0, nil, nil }})},
	{"CancelMatching looks at one page of any runs", []string{"query/cancel-matching-counts-what-it-cancels"}, func(b *memory.Backend) on {
		return on{cancels: func(ctx context.Context, q backend.RunQuery) (n int, cs []journal.Change, err error) {
			p, err := b.Query(ctx, q)
			for _, r := range p.Runs {
				if _, e := b.Cancel(ctx, r.ID); e == nil && !r.CancelAsked {
					n++
				}
			}
			return n, nil, err
		}}
	}},
	{"Prune has no bound", []string{"prune/up-to-n-ended-before-the-cut-off"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, r backend.PruneRequest) (int, error) { r.N = 1000; return b.Prune(ctx, r) }}
	}},
	{"Prune ignores the cut-off", []string{"prune/up-to-n-ended-before-the-cut-off"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, req backend.PruneRequest) (int, error) {
			req.Before = time.Now().Add(1e6 * time.Hour)
			return b.Prune(ctx, req)
		}}
	}},
	{"every caller moves a schedule on", []string{"schedules/advance-is-compare-and-set", "schedules/advance-records-the-tick"}, func(b *memory.Backend) on {
		return on{advance: func(ctx context.Context, flow, name string, _, next, tick time.Time, run workflow.RunID) (bool, error) {
			rows, _ := b.ListSchedules(ctx)
			for _, r := range rows {
				if r.Def.Flow == flow && r.Def.Name == name {
					return b.Advance(ctx, flow, name, r.Next, next, tick, run)
				}
			}
			return false, nil
		}}
	}},
	{"a schedule forgets its last tick", []string{"schedules/advance-records-the-tick"}, func(b *memory.Backend) on {
		return on{advance: func(ctx context.Context, flow, name string, prev, next, _ time.Time, _ workflow.RunID) (bool, error) {
			return b.Advance(ctx, flow, name, prev, next, time.Time{}, "")
		}}
	}},
	{"every deploy replaces a schedule", []string{"schedules/revision-rules"}, always(on{schedule: func(r *backend.ScheduleRow) { r.Def.Revision += int(counter.Add(100)) }})},
	{"SetSchedulePaused writes nothing", []string{"schedules/firedue-skips-paused-and-not-due"}, always(on{nothing: "SetSchedulePaused"})},
	{"DeleteSchedule writes nothing", []string{"schedules/delete"}, always(on{nothing: "DeleteSchedule"})},
	{"FireDue has no bound", []string{"schedules/firedue-up-to-n"}, func(b *memory.Backend) on {
		return on{fire: func(ctx context.Context, _ int) ([]backend.ScheduleRow, error) { return b.FireDue(ctx, 1000) }}
	}},
	{"FireDue returns every schedule", []string{"schedules/firedue-skips-paused-and-not-due"}, func(b *memory.Backend) on {
		return on{fire: func(ctx context.Context, _ int) ([]backend.ScheduleRow, error) { return b.ListSchedules(ctx) }}
	}},
	{"a schedule's input is lost", []string{"schedules/row-keeps-every-field"}, always(on{listed: func(r *backend.ScheduleRow) { r.Def.Input = nil }})},
	{"a schedule's zone is lost", []string{"schedules/row-keeps-every-field"}, always(on{listed: func(r *backend.ScheduleRow) { r.Def.Spec.Loc = time.UTC }})},
	{"a repeated delivery is kept", []string{"journal/deliver-repeat-dropped", "create/first-signal-is-kept"}, always(on{signal: func(r *journal.Record) { r.DeliveryID = "" }})},
	{"a signal to an ended run is dropped in silence", []string{"journal/deliver-to-ended-run"}, always(on{forgives: "Deliver"})},
	{"a signal wakes a stopped run", []string{"journal/signal-to-a-stopped-run"}, func(b *memory.Backend) on {
		return on{deliver: func(ctx context.Context, id workflow.RunID, sig journal.Record) ([]journal.Change, error) {
			_, err := b.Deliver(ctx, id, sig)
			if s := status(ctx, b, id); err == nil && (s == journal.RunFailed || s == journal.RunChanged) {
				return b.Resume(ctx, id)
			}
			return nil, err
		}}
	}},
	{"a signal has no arrival time", []string{"journal/records-in-order-inputs-apart"}, snapshot(func(s *journal.Snapshot) {
		for i := range s.Records {
			s.Records[i].At = time.Time{}
		}
	})},
	{"records read in no order", []string{"journal/records-in-order-inputs-apart"}, snapshot(func(s *journal.Snapshot) { slices.Reverse(s.Records) })},
	{"a record's input is lost", []string{"journal/records-in-order-inputs-apart"}, always(on{nothing: "Input"})},
	{"records are put one by one", []string{"journal/put-all-or-none"}, func(b *memory.Backend) on {
		return on{put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
			for _, r := range recs {
				if err := b.Put(ctx, id, l, r); err != nil {
					return err
				}
			}
			return nil
		}}
	}},
	{"a view has no history", []string{"view/whole-run", "reset/next-attempt-from-a-call"}, always(on{view: func(v *journal.View) { v.Past = nil }})},
}
