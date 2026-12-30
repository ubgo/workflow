package backendtest_test

import (
	"context"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// served is a fault that changes each body a claim declares.
func served(change func(*backend.ServedVersion)) func(*memory.Backend) on {
	return always(on{request: func(r *backend.ClaimRequest) {
		for _, f := range r.Flows {
			for i := range f.Versions {
				change(&f.Versions[i])
			}
		}
	}})
}

var claimFaults = []fault{
	{"a row does not say which node holds the run", []string{"claim/row-holds-the-lease"}, row(func(r *backend.RunRow) { r.Node = "" })},
	{"a row does not say when the lease ends", []string{"claim/row-holds-the-lease"}, row(func(r *backend.RunRow) { r.LeaseEnd = time.Time{} })},
	{"a pass is told its run saved nothing", []string{"claim/begun-says-where-the-run-is"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.Count = 0 }})},
	{"a pass is told its job never tried", []string{"claim/begun-says-where-the-run-is"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.BodyTries = 0 }})},
	{"a dead worker's job counts no reclaim", []string{"claim/job-reclaims"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.BodyReclaims = 0 }})},
	{"a pass is not told how its job's last try ended", []string{"claim/job-reclaims"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.BodyErr = nil }})},
	{"a pass is not told that its job was cut off", []string{"claim/job-reclaims"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.BodyCut = false }})},
	{"a dead worker's call counts no reclaim", []string{"claim/stalled-lease"}, always(on{snapshot: func(s *journal.Snapshot) {
		for i := range s.Records {
			s.Records[i].Reclaims = 0
		}
	}})},
	{"UpgradeFrom is ignored", []string{"claim/body-that-upgrades"}, served(func(v *backend.ServedVersion) { v.UpgradeFrom = 0 })},
	{"ContinueFrom is ignored", []string{"continue/moves-only-to-a-body-that-opted-in"}, served(func(v *backend.ServedVersion) { v.ContinueFrom = 0 })},
	{"every body opted in to continued runs", []string{"continue/moves-only-to-a-body-that-opted-in"}, served(func(v *backend.ServedVersion) { v.ContinueFrom = 1 })},
	{"the newest run is claimed first", []string{"claim/oldest-due-first"}, newRun(func(r *backend.NewRun) { r.Priority = int(counter.Add(1)) })},
	{"priority is ignored", []string{"claim/priority-order"}, newRun(func(r *backend.NewRun) { r.Priority = 0 })},
	{"a claim takes from every queue", []string{"claim/queue-filter"}, always(on{request: func(r *backend.ClaimRequest) { r.Queues = nil }})},
	{"a flow's pause is ignored", []string{"claim/paused-queue-and-flow"}, pauses(func(t backend.PauseTarget) bool { return t.Flow == "" })},
	{"the default queue has no pause", []string{"pause/default-queue"}, pauses(func(t backend.PauseTarget) bool { return t != backend.PauseTarget{} })},
	{"a run's key hash is not asked for", []string{"claim/holds-key-hash-and-needs-key"}, newRun(func(r *backend.NewRun) { r.KeyHash = "sha256" })},
	{"a run given back for a key is claimed without it", []string{"claim/holds-key-hash-and-needs-key"}, always(on{settled: func(s *journal.Settlement) { s.NeedsKey = nil }})},
	{"a claim for no runs records no node", []string{"claim/max-0-records-the-node"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			if r.Max == 0 {
				return nil, nil, nil
			}
			return b.Claim(ctx, r)
		}}
	}},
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
	{"a lease never ends", []string{"claim/stalled-lease"}, always(on{request: func(r *backend.ClaimRequest) { r.Lease = 24 * time.Hour }})},
	{"a renewal only checks the token", []string{"claim/renew-moves-the-lease-end"}, always(on{renew: func(context.Context, workflow.RunID, journal.Lease, time.Duration) (bool, error) {
		return false, nil
	}})},
	{"a dead node is live for ever", []string{"nodes/silent-node-is-not-live", "versions/fleet-follows-the-live-nodes"},
		always(on{request: func(r *backend.ClaimRequest) { r.LiveWithin = 1000 * time.Hour }})},
	{"a renewal does not count as being seen", []string{"nodes/renewal-keeps-a-node-live"}, func(b *memory.Backend) on {
		var claimed time.Time
		return on{
			request: func(*backend.ClaimRequest) { claimed, _ = b.Now(context.Background()) },
			count: func(c *backend.VersionCount) {
				now, _ := b.Now(context.Background())
				c.Served = c.Served && now.Sub(claimed) <= 3*time.Second
			},
		}
	}},
	{"a claim raises the current version to its own", []string{"versions/fleet-version-every-node-runs", "versions/fleet-follows-the-live-nodes"}, func(*memory.Backend) on {
		newest := 0
		return on{
			request: func(r *backend.ClaimRequest) {
				for _, f := range r.Flows {
					for _, v := range f.Versions {
						newest = max(newest, v.Version)
					}
				}
			},
			versions: func(v *backend.FlowVersions) { v.Current = newest },
		}
	}},
}

// pauses is a fault that writes only the pauses keep lets through.
func pauses(keep func(backend.PauseTarget) bool) func(*memory.Backend) on {
	return func(b *memory.Backend) on {
		return on{pause: func(ctx context.Context, t backend.PauseTarget, paused bool) error {
			if !keep(t) {
				return nil
			}
			return b.SetPaused(ctx, t, paused)
		}}
	}
}
