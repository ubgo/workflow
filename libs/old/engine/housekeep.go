package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/limits"
)

// housekeepEvery is how often a worker prunes and looks for unserved runs. Its first
// round comes at a random time within housekeepFirst: soon, so that a worker that
// lives for a few minutes prunes too, and not at the same moment in every worker
// of a deploy.
const (
	housekeepEvery = 5 * time.Minute
	housekeepFirst = time.Minute
)

// pruneAgain is how long after a round that left old runs behind the worker prunes
// again, or as long as that prune took, if it took longer: a slow database gets half of the
// time to itself. And pruneBehind how long that may go on before it warns.
const (
	pruneAgain  = 10 * time.Second
	pruneBehind = 5 * time.Minute
)

// pruneChunk is how many runs one Prune call deletes; pruneChunks bounds the
// calls of one round, and one lease its time, so neither a backlog nor a slow
// store keeps the reports from their turn. The rest waits for pruneAgain.
const (
	pruneChunk  = 500
	pruneChunks = 20
)

// housekeeping is a worker's periodic work: when it is next due, on the engine's
// clock (the loop's own), and what its rounds reported already (the round's own).
type housekeeping struct {
	next     time.Time // a whole round
	more     time.Time // the rest of a prune, before that; zero: none. Under the worker's mu
	behind   backlog
	unserved map[versionKey]bool
	limits   limitCheck
	lacked   lackedCheck
}

func newHousekeeping(next time.Time) *housekeeping {
	return &housekeeping{next: next, unserved: map[versionKey]bool{}, limits: limitCheck{seen: map[string]bool{}, found: map[string]bool{}}}
}

// backlog is what the rounds know of old runs that they did not get to.
type backlog struct {
	since time.Time // the first round in a row that left some; zero: the last one left none
	told  bool
}

// lackedCheck is what the rounds told of runs that need a key this worker lacks.
type lackedCheck struct {
	told    map[flowNeed]bool // flows and needs warned of, and not over yet
	partial bool              // that the check did not look at everything
}

// limitCheck is the walk over the full limit keys, fullKeysARound of them a round.
type limitCheck struct {
	after string // the last key looked at; "": the walk begins at the first one
	// seen are the keys and holders the walk before this one found, and found those
	// of this one: each was warned of
	seen, found map[string]bool
}

// housekeep starts a round when one is due and none is under way. After a round that
// left old runs behind, one that only prunes is due soon. The round has a
// goroutine of its own, so claims, ticks and heartbeats never wait for it, however
// long the store takes. It ends with ctx.
func (w *Worker) housekeep(ctx context.Context, hk *housekeeping) {
	now := w.e.opt.clock.Now()
	whole := !now.Before(hk.next)
	w.mu.Lock()
	more := !hk.more.IsZero() && !now.Before(hk.more)
	begins := ctx.Err() == nil && !w.state.keeping && (whole || more)
	w.state.keeping = w.state.keeping || begins
	w.mu.Unlock()
	if !begins {
		return
	}
	if whole {
		hk.next = now.Add(housekeepEvery)
	}
	w.rounds.Add(1)
	go w.housekeepingRound(ctx, hk, whole)
}

// housekeepingRound prunes, and, when it is a whole one, reports the runs that wait for
// something no worker has or gives.
func (w *Worker) housekeepingRound(ctx context.Context, hk *housekeeping, whole bool) {
	var more time.Time
	defer func() {
		w.mu.Lock()
		w.state.keeping, hk.more = false, more
		w.looped.notify() // an Idle waits for it
		w.mu.Unlock()
		w.rounds.Done()
	}()
	w.e.lives("housekeeping", func() { w.keepHouse(ctx, hk, whole, &more) }, nil) // a panic skips the round: the next comes as usual
}

// keepHouse is the work of one round. It sets more to when to prune again, before what
// comes after the prune, which may panic.
func (w *Worker) keepHouse(ctx context.Context, hk *housekeeping, whole bool, more *time.Time) {
	began := w.e.opt.clock.Now()
	left, ok := w.prune(ctx)
	if ok { // one that failed says nothing of what is left
		w.reportBehind(left, &hk.behind)
	}
	if left {
		now := w.e.opt.clock.Now()
		*more = now.Add(max(pruneAgain, now.Sub(began)))
	}
	if !whole {
		return
	}
	w.reportUnserved(ctx, hk.unserved)
	w.reportLacked(ctx, &hk.lacked)
	w.reportLimitWaits(ctx, &hk.limits)
}

// prune deletes final runs that ended more than the retention ago, by the
// backend's clock, in chunks; off when no retention is set. left reports that it came to
// its bound of calls, or of time, and more old runs are there to delete; ok that it did
// not fail.
func (w *Worker) prune(ctx context.Context) (left, ok bool) {
	if w.e.opt.retention <= 0 {
		return false, true
	}
	p, err := backend.As[backend.Pruner](w.e.be, backend.CapPrune)
	if err != nil { // begin refused to start without it
		return false, false
	}
	now, err := w.e.now(ctx)
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "prune skipped", "err", err)
		}
		return false, false
	}
	before := now.Add(-w.e.opt.retention)
	req := backend.PruneRequest{Before: before, KeysBefore: w.e.keysBefore(now), N: pruneChunk}
	// all calls together, not each: the reports have their turn soon
	all, cancel := w.e.bounded(ctx)
	defer cancel()
	deleted := 0
	for range pruneChunks {
		n, err := call(all, w.e, "Prune", func(ctx context.Context) (int, error) { return p.Prune(ctx, req) })
		deleted += n
		switch {
		case ctx.Err() != nil:
			return false, false
		case err != nil && all.Err() != nil && deleted > 0: // it had its time, and got on
			return true, true
		case err != nil:
			w.e.logf(slog.LevelWarn, "prune failed", "err", err)
			return false, false
		case n < pruneChunk:
			return false, true
		}
	}
	return true, true
}

// reportBehind warns once when the rounds leave old runs behind for longer than
// pruneBehind, and says when that is over. A prune passes over what another worker holds,
// so with several workers a round may find less than there is, and the row begins again.
func (w *Worker) reportBehind(left bool, b *backlog) {
	now := w.e.opt.clock.Now()
	switch {
	case !left && b.told:
		w.e.logf(slog.LevelInfo, "the prune caught up with the old runs")
		fallthrough
	case !left:
		*b = backlog{}
	case b.since.IsZero():
		b.since = now
	case !b.told && now.Sub(b.since) >= pruneBehind:
		b.told = true
		w.e.logf(slog.LevelWarn, "the prune is behind: more old runs are there than this worker deletes, so the tables grow or shrink slowly; more workers delete more",
			"retention", w.e.opt.retention, "since", b.since)
	}
}

// versionKey names one pinned version of one flow.
type versionKey struct {
	flow string
	pin  int
}

// reportUnserved logs the unserved versions on a round: once when a
// version crosses UnservedAfter, once when it clears. seen holds what the last
// round reported and is updated in place.
func (w *Worker) reportUnserved(ctx context.Context, seen map[versionKey]bool) {
	un, err := call(ctx, w.e, "Versions", func(ctx context.Context) ([]backend.VersionCount, error) { return w.e.Unserved(ctx, w.opt.unserved) })
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "unserved check failed", "err", err)
		}
		return
	}
	now := map[versionKey]bool{}
	for _, v := range un {
		k := versionKey{v.Flow, v.Pin}
		now[k] = true
		if !seen[k] {
			w.logUnserved(v)
		}
	}
	for k := range seen {
		if !now[k] {
			w.e.logf(slog.LevelInfo, "unserved runs cleared", "flow", k.flow, "pin", k.pin)
			delete(seen, k)
		}
	}
	for k := range now {
		seen[k] = true
	}
}

// logUnserved writes the line of one unserved version. The metric it names is one of
// the module otel, and counts the same runs.
func (w *Worker) logUnserved(v backend.VersionCount) {
	w.e.logf(slog.LevelError, "unserved runs: due and no live worker serves their version", "flow", v.Flow, "pin", v.Pin,
		"runs", v.ForWorkers(), "oldest_due", v.OldestDue, "metric", "workflow.runs.unserved")
}

// flowNeed is something that runs of a flow need and this worker lacks.
type flowNeed struct{ flow, need string }

// reportLacked warns of due runs of this worker's flows that need a key it lacks:
// once for each flow and need, and once when that is over. A worker beside it may
// have the key and be busy, so it is no error. A round that failed leaves lc as it
// was. One that was partial says so once, until a full one, and ends nothing: what
// it did not find may be where it did not look.
func (w *Worker) reportLacked(ctx context.Context, lc *lackedCheck) {
	l, err := backend.As[backend.NeedLister](w.e.be, backend.CapNeeds)
	flows := w.bodies.flows()
	if err != nil || len(flows) == 0 { // no flow would ask for all
		return
	}
	page, err := call(ctx, w.e, "Lacked", func(ctx context.Context) (backend.LackedPage, error) {
		return w.e.lacked(ctx, l, w.opt.unserved, flows)
	})
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "the check for runs without a key failed", "err", err)
		}
		return
	}
	now := map[flowNeed]bool{}
	for _, r := range page.Runs {
		k := flowNeed{r.Flow, r.Need}
		now[k] = true
		if !lc.told[k] {
			w.e.logf(slog.LevelWarn, "runs are due that this worker cannot open: its codec lacks a key they need", "flow", r.Flow, "need", r.Need,
				"run", r.Run, "oldest_due", r.OldestDue)
		}
	}
	for k := range lc.told {
		if page.Partial {
			now[k] = true
		} else if !now[k] {
			w.e.logf(slog.LevelInfo, "no run waits for this key any more", "flow", k.flow, "need", k.need)
		}
	}
	if page.Partial && !lc.partial {
		w.e.logf(slog.LevelWarn, "the check for runs without a key did not look at every run: there may be more of them")
	}
	lc.told, lc.partial = now, page.Partial
}

// fullKeysARound is how many full keys one round looks at.
const fullKeysARound = 100

// reportLimitWaits warns of runs that wait for a limit whose holder waits for a
// child: the child, or a run beside it, may need a slot the waiting run holds, and
// then all of them wait for ever. A round goes on behind the last key of the one
// before. Each holder of a key is reported once, until a walk over all keys does
// not find it any more.
func (w *Worker) reportLimitWaits(ctx context.Context, lc *limitCheck) {
	lim, err := backend.As[backend.Limiter](w.e.be, backend.CapLimits)
	if err != nil {
		return
	}
	if err := w.warnLimitWaits(ctx, lim, lc); err != nil && ctx.Err() == nil {
		w.e.logf(slog.LevelWarn, "the check of full limits failed; the next round goes on from there", "after", lc.after, "err", err)
	}
}

// warnLimitWaits is one round of reportLimitWaits. The whole round has the time of
// one lease, as that of prune.
func (w *Worker) warnLimitWaits(ctx context.Context, lim backend.Limiter, lc *limitCheck) error {
	ctx, cancel := w.e.bounded(ctx)
	defer cancel()
	rows, err := call(ctx, w.e, "Waiters", func(ctx context.Context) ([]backend.RunRow, error) { return lim.Waiters(ctx, lc.after, fullKeysARound) })
	if err != nil {
		return err
	}
	for i, row := range rows {
		lw, err := call(ctx, w.e, "LimitWait", func(ctx context.Context) (limits.Wait, error) {
			return limits.WaitOf(ctx, w.e.be, workflow.RunRef{ID: row.ID})
		})
		failed := err != nil && !errors.Is(err, workflow.ErrNotFound) // not found: ended and pruned since it was listed
		if !failed || i == 0 {                                        // a first key that fails each time must not stop every round
			lc.after = row.FullKey
		}
		if failed {
			return err
		}
		w.warnHolders(row, lw, lc)
	}
	if len(rows) < fullKeysARound { // that was the last key
		lc.after, lc.seen, lc.found = "", lc.found, map[string]bool{}
	}
	return nil
}

// warnHolders logs each holder of the limit the run waits for that waits for a
// child, when no warning told of it yet.
func (w *Worker) warnHolders(row backend.RunRow, lw limits.Wait, lc *limitCheck) {
	for _, h := range lw.Holders {
		if h.Child == "" {
			continue
		}
		id := lw.Key + "\x00" + string(h.Ref.ID)
		if !lc.seen[id] && !lc.found[id] {
			level, msg := waitWarning(lw)
			w.e.logf(level, msg, "limit", lw.Key, "run", row.ID, "flow", row.Flow, "holder", h.Ref.ID, "holder_flow", h.Ref.Flow, "child", h.Child)
		}
		lc.found[id] = true
	}
}

// waitWarning is how the log speaks of a wait whose holder waits for a child.
func waitWarning(lw limits.Wait) (slog.Level, string) {
	if lw.Forever() {
		return slog.LevelError, "a run waits for ever: its own parent holds the limit it needs and waits for it; give that limit ReleaseWhileWaiting"
	}
	return slog.LevelWarn, "a run waits for a limit whose holder waits for a child: if that child needs what the run holds, they wait for ever"
}
