package backendtest_test

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var promiseFaults = []fault{
	{"a delayed run counts its timeout from its start", []string{"promises/a-delayed-start-counts-its-timeout-from-its-due-time"}, func(b *memory.Backend) on {
		return on{store: &timeoutFromTheStart{Backend: b, made: map[workflow.RunID]time.Time{}}}
	}},
	{"a put ends the pause of a schedule", []string{"promises/a-put-leaves-a-pause-and-the-last-tick"}, func(b *memory.Backend) on {
		return on{store: putUnpauses{b}}
	}},
	{"a pause marks only the runs there are", []string{"promises/a-pause-covers-what-becomes-due-under-it"}, func(b *memory.Backend) on {
		return on{store: &pauseOfThose{Backend: b, under: map[workflow.RunID]bool{}}}
	}},
	{"a slot is offered to the first waiter of each flow", []string{"promises/a-waiter-nobody-serves-hides-no-other"}, func(b *memory.Backend) on {
		return on{store: onePartAFlow{b}}
	}},
	{"a cancel frees a kept key", []string{"promises/a-kept-key-stays-after-a-cancel"}, func(b *memory.Backend) on {
		return on{store: cancelFreesKey{b}}
	}},
	{"a give-back restores the row", []string{"promises/a-signal-under-an-operator-wakes-the-run"}, func(b *memory.Backend) on {
		return on{store: &giveBackRestores{Backend: b, held: map[string]backend.RunRow{}}}
	}},
	{"the choices of a reset are not saved", []string{"promises/a-pass-is-told-the-choices-of-the-reset"}, func(b *memory.Backend) on {
		return on{store: forgetsChoices{b}}
	}},
	{"slow writes and snoozes are not counted", []string{"promises/slow-writes-and-snoozes-are-counted"}, func(b *memory.Backend) on {
		return on{store: forgetsCounts{b}}
	}},
}

// timeoutFromTheStart sets when a delayed run is due and leaves its timeout as the journal
// began it, which is at the start. Nothing in NewRun says that there is more to do.
type timeoutFromTheStart struct {
	*memory.Backend
	mu   sync.Mutex
	made map[workflow.RunID]time.Time
}

func (b *timeoutFromTheStart) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	now, _ := b.Now(ctx)
	cs, err := b.Backend.Create(ctx, runs...)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, nr := range runs {
		if err == nil && nr.DueAt.After(now) {
			b.made[nr.ID] = now
		}
	}
	return cs, err
}

func (b *timeoutFromTheStart) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	cs, ch, err := b.Backend.Claim(ctx, req)
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range cs {
		if at, ok := b.made[cs[i].Row.ID]; ok && cs[i].Begun.Attempt == 1 {
			cs[i].Begun.TimeoutFrom = at
		}
	}
	return cs, ch, err
}

// putUnpauses writes the whole row it is given, whose Paused is false.
type putUnpauses struct{ *memory.Backend }

func (b putUnpauses) PutSchedule(ctx context.Context, row backend.ScheduleRow, byOperator bool) error {
	writes := func() (n int64, paused bool) {
		rows, _ := b.ListSchedules(ctx)
		for _, r := range rows {
			if r.Def.Flow == row.Def.Flow && r.Def.Name == row.Def.Name {
				return r.Writes, r.Paused
			}
		}
		return 0, false
	}
	was, paused := writes()
	err := b.Backend.PutSchedule(ctx, row, byOperator)
	if is, _ := writes(); err == nil && paused && is != was {
		return b.SetSchedulePaused(ctx, row.Def.Flow, row.Def.Name, false)
	}
	return err
}

// pauseOfThose marks the runs there are when a pause is set, and forgets to look for a pause
// when it makes a run.
type pauseOfThose struct {
	*memory.Backend
	mu    sync.Mutex
	under map[workflow.RunID]bool // started under a pause
}

func (b *pauseOfThose) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ts, _ := b.Paused(ctx)
	cs, err := b.Backend.Create(ctx, runs...)
	for i := range cs {
		if !cs[i].Existing && slices.ContainsFunc(ts, func(t backend.PauseTarget) bool {
			return t.Flow == runs[i].Flow || t.Flow == "" && t.Queue == runs[i].Queue
		}) {
			b.under[cs[i].ID] = true
		}
	}
	return cs, err
}

func (b *pauseOfThose) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cs, ch, err := b.Backend.Claim(ctx, req)
	ts, _ := b.Paused(ctx)
	if err != nil || len(b.under) == 0 || len(ts) == 0 || len(cs) >= req.Max {
		return cs, ch, err
	}
	for _, t := range ts {
		_ = b.Backend.SetPaused(ctx, t, false)
	}
	more, _, err := b.Backend.Claim(ctx, req)
	for _, t := range ts {
		_ = b.Backend.SetPaused(ctx, t, true)
	}
	for _, c := range more {
		if b.under[c.Row.ID] {
			cs = append(cs, c)
			continue
		}
		_, _ = b.Settle(ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Abandon: true})
	}
	return cs, ch, err
}

// onePartAFlow offers a free slot to the first waiter of each flow, whoever can claim it:
// while that one is of a queue or needs a key that the worker has not, the others wait.
type onePartAFlow struct{ *memory.Backend }

func (b onePartAFlow) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	serves := func(r backend.RunRow) bool {
		return (len(req.Queues) == 0 || slices.Contains(req.Queues, r.Queue)) && backend.Opens(req.Holds, backend.Needs(r.KeyHash, r.NeedsKey))
	}
	type line struct{ flow, key string }
	first, hidden := map[line]backend.RunRow{}, map[string]bool{}
	page, _ := b.Query(ctx, backend.RunQuery{Statuses: []workflow.RunStatus{journal.RunQueued}})
	rows := slices.DeleteFunc(page.Runs, func(r backend.RunRow) bool { return r.FullKey == "" })
	for _, r := range rows {
		l := line{r.Flow, r.FullKey}
		was, ok := first[l]
		if !ok || cmp.Or(cmp.Compare(was.Priority, r.Priority), r.DueAt.Compare(was.DueAt), r.Created.Compare(was.Created)) < 0 {
			first[l] = r
		}
	}
	for _, r := range rows {
		if serves(r) && !serves(first[line{r.Flow, r.FullKey}]) {
			hidden[r.Flow] = true
		}
	}
	if len(hidden) > 0 {
		flows := map[string]backend.ServedFlow{}
		for name, fl := range req.Flows {
			if !hidden[name] {
				flows[name] = fl
			}
		}
		req.Flows = flows
	}
	return b.Backend.Claim(ctx, req)
}

// cancelFreesKey frees the key of every cancelled run, kept or not.
type cancelFreesKey struct{ *memory.Backend }

func (b cancelFreesKey) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	if len(runs) == 1 && runs[0].Key != "" && !runs[0].LibraryKey {
		r, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key})
		if err == nil && r.Status == journal.RunCancelled && r.KeepKey {
			nr := runs[0]
			nr.Key = ""
			return b.Backend.Create(ctx, nr)
		}
	}
	return b.Backend.Create(ctx, runs...)
}

// giveBackRestores keeps the row of a run that an operator takes, and writes it back when
// the operator changes nothing. The signal that came meanwhile wakes nobody.
type giveBackRestores struct {
	*memory.Backend
	mu   sync.Mutex
	held map[string]backend.RunRow // by the token of the lease
}

func (b *giveBackRestores) AcquireForOperator(ctx context.Context, run workflow.RunID) (journal.Lease, error) {
	was, _ := b.Get(ctx, workflow.RunRef{ID: run})
	l, err := b.Backend.AcquireForOperator(ctx, run)
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil && was.Status == journal.RunWaiting {
		b.held[string(run)+"/"+l.Token] = was
	}
	return l, err
}

func (b *giveBackRestores) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	cs, err := b.Backend.Settle(ctx, l, s)
	b.mu.Lock()
	was, ok := b.held[string(s.Run)+"/"+l.Token]
	b.mu.Unlock()
	now, _ := b.Get(ctx, workflow.RunRef{ID: s.Run})
	if err != nil || !ok || !s.Abandon || now.Status != journal.RunQueued {
		return cs, err
	}
	got, _, _ := b.Claim(ctx, backend.ClaimRequest{Node: "n1", Max: 1, Lease: time.Minute,
		Flows: map[string]backend.ServedFlow{was.Flow: {Versions: []backend.ServedVersion{{Version: was.Pin}}}}})
	for _, c := range got {
		if c.Row.ID == s.Run {
			_, _ = b.Backend.Settle(ctx, c.Lease, journal.Settlement{Run: s.Run, Status: journal.RunWaiting, DueAt: was.DueAt, Waits: was.Waits})
		}
	}
	return cs, err
}

// forgetsChoices does not save KeepDone and DropSignals of a reset.
type forgetsChoices struct{ *memory.Backend }

func (b forgetsChoices) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	cs, ch, err := b.Backend.Claim(ctx, req)
	for i := range cs {
		cs[i].Begun.KeepDone, cs[i].Begun.DropSignals = false, false
	}
	return cs, ch, err
}

// forgetsCounts does not save how often a write was too big, nor how often a job snoozed.
type forgetsCounts struct{ *memory.Backend }

func (b forgetsCounts) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	cs, ch, err := b.Backend.Claim(ctx, req)
	for i := range cs {
		cs[i].Begun.SlowWrites, cs[i].Begun.BodySnoozes = 0, 0
	}
	return cs, ch, err
}
