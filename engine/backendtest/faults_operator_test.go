package backendtest_test

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// holds are the operator leases a fault gave out, by run.
type holds map[workflow.RunID]journal.Lease

func (h holds) acquire(b *memory.Backend) func(context.Context, workflow.RunID) (journal.Lease, error) {
	return func(ctx context.Context, id workflow.RunID) (journal.Lease, error) {
		l, err := b.AcquireForOperator(ctx, id)
		if err == nil {
			h[id] = l
		}
		return l, err
	}
}

// giveBack ends every lease given out.
func (h holds) giveBack(ctx context.Context, b *memory.Backend) {
	for id, l := range h {
		_, _ = b.Settle(ctx, l, journal.Settlement{Run: id, Abandon: true})
		delete(h, id)
	}
}

// lateOperator takes the lease again for an operator whose lease ended.
func lateOperator(b *memory.Backend) on {
	again := func(ctx context.Context, id workflow.RunID, err error, write func(journal.Lease) error) error {
		if !leaseLost(err) {
			return err
		}
		l, e := b.AcquireForOperator(ctx, id)
		if e != nil {
			return err
		}
		return write(l)
	}
	return on{
		put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
			write := func(l journal.Lease) error { return b.Put(ctx, id, l, recs...) }
			return again(ctx, id, write(l), write)
		},
		reset: func(ctx context.Context, id workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
			write := func(l journal.Lease) error { return errOf(b.Reset(ctx, id, l, req)) }
			return nil, again(ctx, id, write(l), write)
		},
		settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
			write := func(l journal.Lease) error { return errOf(b.Settle(ctx, l, s)) }
			return nil, again(ctx, s.Run, write(l), write)
		},
	}
}

var operatorFaults = []fault{
	{"an operator takes any run", []string{"operator/acquire-refusals"}, always(on{forgives: "AcquireForOperator"})},
	{"an operator does not hold a done run's key", []string{"operator/holds-the-key-of-a-done-run"}, func(b *memory.Backend) on {
		h := holds{}
		return on{acquire: h.acquire(b), create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			h.giveBack(ctx, b)
			return b.Create(ctx, runs...)
		}}
	}},
	{"a cancelled run an operator holds keeps its key", []string{"operator/a-cancelled-run-it-holds-frees-the-key"}, func(b *memory.Backend) on {
		h := holds{}
		return on{acquire: h.acquire(b), create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			for id := range h {
				if r, _ := b.Get(ctx, workflow.RunRef{ID: id}); r.Key == runs[0].Key && r.Status == journal.RunCancelled {
					return []backend.Created{{ID: id, Existing: true, Status: r.Status}}, nil
				}
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a reset of a cancelled run says nothing", []string{"operator/a-cancelled-run-it-holds-frees-the-key"}, always(on{forgives: "Reset"})},
	{"a dead operator holds the key for good", []string{"operator/lease-ends-by-itself"}, func(b *memory.Backend) on {
		h := holds{}
		return on{acquire: h.acquire(b), create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			if r, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key}); err == nil && h[r.ID] != (journal.Lease{}) {
				return []backend.Created{{ID: r.ID, Existing: true, Status: r.Status}}, nil
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a dead operator keeps the key from other runs", []string{"operator/a-dead-ones-key-is-free-for-another-run"}, func(b *memory.Backend) on {
		held := map[string]workflow.RunID{}
		return on{acquire: func(ctx context.Context, id workflow.RunID) (journal.Lease, error) {
			r, _ := b.Get(ctx, workflow.RunRef{ID: id})
			if by := held[r.Key]; r.Key != "" && by != "" && by != id {
				return journal.Lease{}, journal.ErrExists
			}
			held[r.Key] = id
			return b.AcquireForOperator(ctx, id)
		}}
	}},
	{"the key goes with the run a dead operator held", []string{"operator/a-dead-ones-run-goes-alone"}, func(b *memory.Backend) on {
		held := map[string]workflow.RunID{}
		return on{
			acquire: func(ctx context.Context, id workflow.RunID) (journal.Lease, error) {
				if r, err := b.Get(ctx, workflow.RunRef{ID: id}); err == nil && held[r.Key] == "" {
					held[r.Key] = id
				}
				return b.AcquireForOperator(ctx, id)
			},
			row: func(r *backend.RunRow) { // no Get by the key finds it any more
				if id := held[r.Key]; r.Key != "" && id != "" {
					if _, err := b.Get(context.Background(), workflow.RunRef{ID: id}); err != nil {
						r.ID = id
					}
				}
			},
		}
	}},
	{"a late operator still writes", []string{"operator/late-writes-are-refused", "reset/ends-the-lease-it-ran-under"}, lateOperator},
	{"the end of an operator's lease makes the run due", []string{"operator/held-run-is-not-claimed"}, func(b *memory.Backend) on {
		h := holds{}
		var since time.Time
		return on{
			acquire: func(ctx context.Context, id workflow.RunID) (journal.Lease, error) {
				since, _ = b.Now(ctx)
				return h.acquire(b)(ctx, id)
			},
			claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
				if now, _ := b.Now(ctx); !since.IsZero() && now.Sub(since) > 5*time.Minute {
					for id := range h {
						l, _ := b.AcquireForOperator(ctx, id)
						_, _ = b.Reset(ctx, id, l, journal.ResetRequest{From: journal.FromBody})
					}
				}
				return b.Claim(ctx, r)
			},
		}
	}},
	{"an operator's give-back starts the run over", []string{"operator/give-back-leaves-the-run-as-it-was"}, func(b *memory.Backend) on {
		h := holds{}
		return on{acquire: h.acquire(b), settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
			if s.Abandon && h[s.Run] == l && l.Token != "" {
				return b.Reset(ctx, s.Run, l, journal.ResetRequest{From: journal.FromBody})
			}
			return b.Settle(ctx, l, s)
		}}
	}},
	{"only the last run of a key is ever reset", []string{"operator/older-run-of-a-free-key"}, func(b *memory.Backend) on {
		last := map[string]workflow.RunID{}
		return on{newRun: func(r *backend.NewRun) { last[r.Flow+"/"+r.Key] = r.ID }, acquire: func(ctx context.Context, id workflow.RunID) (journal.Lease, error) {
			if r, _ := b.Get(ctx, workflow.RunRef{ID: id}); r.Key != "" && last[r.Flow+"/"+r.Key] != id {
				return journal.Lease{}, journal.ErrExists
			}
			return b.AcquireForOperator(ctx, id)
		}}
	}},
}
