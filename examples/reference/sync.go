package reference

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

// Account is one customer account to sync.
type Account struct {
	ID string `json:"id"`
}

// Day is the day of a sync, "2026-03-01"; the zero one means the day of the
// tick, and a run started by hand must name one.
type Day struct {
	Date string `json:"date,omitempty"`
}

// SyncSummary says how a night went.
type SyncSummary struct {
	Date   string `json:"date"`
	Synced int    `json:"synced"`
	Failed int    `json:"failed"`
	// FailedIDs names the accounts that were not synced. When the night is over, a list of
	// failed runs no longer has them.
	FailedIDs []string `json:"failed_ids,omitempty"`
}

// SyncAccount syncs one account: a plain job, retried as a whole. A try ends
// after five minutes, or one that hangs would stop all later nights. Two limits
// hold at once: one run of an account at a time, also beside a sync somebody
// started by hand, and twenty accounts at a time over all workers.
func SyncAccount(sync func(ctx context.Context, a Account) (int, error)) workflow.Flow[Account, int] {
	return workflow.Define("sync.account", func(ctx workflow.Ctx, a Account) (int, error) {
		within, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		return sync(within, a)
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second})).
		LimitBy(1, func(a Account) string { return "account:" + a.ID }).
		LimitBy(20, func(Account) string { return "sync-accounts" })
}

// NightlySync lists the accounts, syncs each in a run of its own and saves a
// summary. Its history has the same four records for five accounts and
// for five thousand. An account that fails for good is named there and does
// not stop the others.
//
// The list and the summary are saved calls, so a worker that dies in the night
// costs neither a second list nor a second summary.
func NightlySync(
	s *Shop, zone *time.Location, account workflow.Flow[Account, int], active func(ctx context.Context) ([]Account, error),
) workflow.Flow[Day, SyncSummary] {
	save := service(s, "reports.summary", func(SyncSummary, int) bool { return true })
	return workflow.Define("sync.nightly", func(ctx workflow.Ctx, day Day) (SyncSummary, error) {
		if day.Date == "" {
			tick := workflow.Info(ctx).Tick
			if tick.IsZero() {
				return SyncSummary{}, errNoDay
			}
			day.Date = tick.In(zone).Format(time.DateOnly)
		}
		accounts, err := workflow.Run(ctx, "list", active, workflow.ReadOnly(), inTime)
		if err != nil {
			return SyncSummary{}, err
		}
		group, err := workflow.Spawn(ctx, "sync", account, accounts)
		if err != nil {
			return SyncSummary{}, err
		}
		done, err := workflow.Wait(ctx, "synced", group.Done())
		if err != nil {
			return SyncSummary{}, err
		}
		sum := SyncSummary{Date: day.Date, Synced: done.Succeeded, Failed: done.Failed}
		for _, c := range done.Children {
			if c.Status != workflow.StatusDone {
				sum.FailedIDs = append(sum.FailedIDs, accounts[c.Index].ID)
			}
		}
		_, err = workflow.Do(ctx, "summary", save, sum, inTime)
		return sum, err
	})
}

// SyncSchedule runs it at 02:00 in the zone.
func SyncSchedule(fl workflow.Flow[Day, SyncSummary], zone *time.Location) workflow.ScheduleDef {
	return workflow.Schedule(fl, "nightly-sync", at2(zone), Day{})
}
