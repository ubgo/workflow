package backendtest_test

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// lateRefused refuses a write of a pass whose lease is over though nobody took the run.
func lateRefused(b *memory.Backend, id workflow.RunID) error {
	r, err := b.Get(context.Background(), workflow.RunRef{ID: id})
	if err != nil {
		return err
	}
	if now, _ := b.Now(context.Background()); !r.LeaseEnd.IsZero() && !r.LeaseEnd.After(now) {
		return journal.ErrLeaseLost
	}
	return nil
}

const lateCase = "claim/a-late-pass-goes-on-when-nobody-took-the-run"

var claimFaults = []fault{
	{"a late put is refused", []string{lateCase}, func(b *memory.Backend) on {
		return on{put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
			if err := lateRefused(b, id); err != nil {
				return err
			}
			return b.Put(ctx, id, l, recs...)
		}}
	}},
	{"a late settle is refused", []string{lateCase}, func(b *memory.Backend) on {
		return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
			if err := lateRefused(b, s.Run); err != nil {
				return nil, err
			}
			return b.Settle(ctx, l, s)
		}}
	}},
	{"a late renewal is refused", []string{lateCase}, func(b *memory.Backend) on {
		return on{renew: func(ctx context.Context, id workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
			if err := lateRefused(b, id); err != nil {
				return false, err
			}
			return b.Renew(ctx, id, l, d)
		}}
	}},
	{"a late admission is refused", []string{lateCase}, func(b *memory.Backend) on {
		return on{admit: func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
			if err := lateRefused(b, a.Run); err != nil {
				return false, nil, err
			}
			return b.Admit(ctx, a)
		}}
	}},
	{"a late start of a child is refused", []string{lateCase}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			if p := runs[0].Parent; p != nil {
				if err := lateRefused(b, p.Run); err != nil {
					return nil, err
				}
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a pause keeps a pass from renewing", []string{"claim/a-pause-lets-a-pass-finish"}, func(b *memory.Backend) on {
		return on{renew: func(ctx context.Context, id workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
			if ts, _ := b.Paused(ctx); len(ts) > 0 {
				return false, journal.ErrLeaseLost
			}
			return b.Renew(ctx, id, l, d)
		}}
	}},
	{"a renewal under a pause does not count", []string{"claim/a-pause-lets-a-pass-finish"}, func(b *memory.Backend) on {
		return on{renew: func(ctx context.Context, id workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
			if ts, _ := b.Paused(ctx); len(ts) > 0 {
				return false, nil
			}
			return b.Renew(ctx, id, l, d)
		}}
	}},
	{"a pause returns before the claims are over", []string{"claim/none-goes-on-after-a-pause"}, func(b *memory.Backend) on {
		var looked atomic.Bool
		var after atomic.Int32 // claims since the case looked which runs had begun
		return on{
			pause: func(context.Context, backend.PauseTarget, bool) error { return nil },
			page:  func(*backend.RunPage) { looked.Store(true) },
			claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
				if looked.Load() && after.Add(1) == 4 {
					_ = b.SetPaused(ctx, backend.PauseTarget{Flow: "pr"}, true)
				}
				return b.Claim(ctx, r)
			},
		}
	}},
	{"a stale settle says nothing", []string{"claim/stale-lease-writes-nothing"}, always(on{forgives: "Settle"})},
	{"two claimers get one run", []string{"claim/two-claimers-race"}, func(b *memory.Backend) on {
		var mu sync.Mutex
		var last []backend.Claimed
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			mu.Lock()
			defer mu.Unlock()
			if last != nil {
				again := last
				last = nil
				return again, nil, nil
			}
			cs, _, err := b.Claim(ctx, r)
			if len(cs) > 0 {
				last = cs
			}
			return cs, nil, err
		}}
	}},
	{"a dead worker's call counts no reclaim", []string{"claim/stalled-lease"}, always(on{snapshot: func(s *journal.Snapshot) {
		for i := range s.Records {
			s.Records[i].Reclaims = 0
		}
	}})},
	{"a lease never ends", []string{"claim/stalled-lease"}, always(on{request: func(r *backend.ClaimRequest) { r.Lease = 24 * time.Hour }})},
	{"a row does not say which node holds the run", []string{"claim/row-holds-the-lease"}, row(func(r *backend.RunRow) { r.Node = "" })},
	{"a row does not say when the lease ends", []string{"claim/row-holds-the-lease"}, row(func(r *backend.RunRow) { r.LeaseEnd = time.Time{} })},
	{"a renewal only checks the token", []string{"claim/renew-moves-the-lease-end"}, always(on{renew: func(context.Context, workflow.RunID, journal.Lease, time.Duration) (bool, error) {
		return false, nil
	}})},
	{"a run's key hash is not asked for", []string{"claim/holds-key-hash-and-needs-key"}, newRun(func(r *backend.NewRun) { r.KeyHash = "sha256" })},
	{"a run given back for a key is claimed without it", []string{"claim/holds-key-hash-and-needs-key", "keys/a-run-given-back-waits-for-its-key"}, always(on{settled: func(s *journal.Settlement) { s.NeedsKey = nil }})},
	{"a claim looks only at the oldest runs", []string{"claim/a-need-nobody-has-hides-no-run"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) (out []backend.Claimed, _ []journal.Change, _ error) {
			has := r.Holds
			r.Holds = func(string) bool { return true }
			cs, ended, err := b.Claim(ctx, r)
			for _, c := range cs {
				if backend.Opens(has, backend.Needs(c.Row.KeyHash, c.Row.NeedsKey)) {
					out = append(out, c)
				} else {
					_, _ = b.Settle(ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Abandon: true})
				}
			}
			return out, ended, err
		}}
	}},
	{"a claim takes from every queue", []string{"claim/queue-filter"}, always(on{request: func(r *backend.ClaimRequest) { r.Queues = nil }})},
	{"a flow's pause is ignored", []string{"claim/paused-queue-and-flow"}, pauses(func(t backend.PauseTarget) bool { return t.Flow == "" })},
	{"priority is ignored", []string{"claim/priority-order", "claim/far-priorities"}, newRun(func(r *backend.NewRun) { r.Priority = 0 })},
	{"a priority is kept in 32 bits", []string{"claim/far-priorities"}, newRun(func(r *backend.NewRun) { r.Priority = int(int32(r.Priority)) })},
	{"the newest run is claimed first", []string{"claim/oldest-due-first"}, newRun(func(r *backend.NewRun) { r.Priority = int(counter.Add(1)) })},
	{"a claim for no runs records no node", []string{"claim/max-0-records-the-node"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			if r.Max == 0 {
				return nil, nil, nil
			}
			return b.Claim(ctx, r)
		}}
	}},
	{"a pass is told its run saved nothing", []string{"claim/begun-says-where-the-run-is"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.Count = 0 }})},
	{"a pass is told its job never tried", []string{"claim/begun-says-where-the-run-is"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.BodyTries = 0 }})},
	{"a dead worker's job counts no reclaim", []string{"claim/job-reclaims"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.BodyReclaims = 0 }})},
	{"a pass is not told how its job's last try ended", []string{"claim/job-reclaims"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.BodyErr = nil }})},
	{"a pass is not told that its job was cut off", []string{"claim/job-reclaims"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.BodyCut = false }})},
	{"a claim that could not look says nothing", []string{"claim/no-silence-beside-a-due-run"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			if ctx.Err() != nil {
				return nil, nil, nil
			}
			return b.Claim(ctx, r)
		}}
	}},
	{"UpgradeFrom is ignored", []string{"claim/body-that-upgrades"}, served(func(v *backend.ServedVersion) { v.UpgradeFrom = 0 })},
}
