package engine

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// fireBatch is how many due schedules one loop step reads, and how many
// missed ticks of one schedule FireAll starts in one step.
const fireBatch = 32

// misfireGrace is how late a tick may fire and still count as on time: a tick
// found within it fires under every policy. On an engine that polls less often
// than that, it is two polls, since a healthy worker finds a tick that late.
const misfireGrace = time.Minute

func (e *Engine) misfireGrace() time.Duration { return max(misfireGrace, 2*e.opt.poll) }

// Schedule adds schedules declared in code; Start writes each to the backend
// under its Revision.
func (w *Worker) Schedule(defs ...workflow.ScheduleDef) error {
	if err := w.e.need(backend.CapSchedules); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state.started {
		return fmt.Errorf("%w: Schedule after Start", workflow.ErrMisuse)
	}
	for _, d := range defs {
		if err := d.Err(); err != nil {
			return err
		}
		if slices.ContainsFunc(w.scheds, func(o workflow.ScheduleDef) bool { return o.Flow == d.Flow && o.Name == d.Name }) {
			return fmt.Errorf("%w: schedule %s of flow %s is declared twice", workflow.ErrMisuse, d.Name, d.Flow)
		}
		w.scheds = append(w.scheds, d)
	}
	return nil
}

// putSchedules writes the worker's schedules: a higher revision replaces the
// row, a lower one writes nothing, an equal one with another declaration
// refuses the start.
func (w *Worker) putSchedules(ctx context.Context) error {
	w.mu.Lock()
	defs := append([]workflow.ScheduleDef(nil), w.scheds...)
	w.mu.Unlock()
	if len(defs) == 0 {
		return nil
	}
	sc, err := w.e.scheduler()
	if err != nil {
		return err
	}
	now, err := w.e.now(ctx)
	if err != nil {
		return err
	}
	for _, d := range defs {
		row, err := scheduleRow(d, now)
		if err != nil {
			return err
		}
		if err := sc.PutSchedule(ctx, row, false); err != nil {
			return err
		}
	}
	return nil
}

// scheduleRow is a declaration as the backend keeps it, its next fire time
// the first tick after now.
func scheduleRow(d workflow.ScheduleDef, now time.Time) (backend.ScheduleRow, error) {
	s, err := cron.Parse(d.Spec.Expr)
	if err != nil {
		return backend.ScheduleRow{}, fmt.Errorf("%w: schedule %s: %w", workflow.ErrMisuse, d.Name, err)
	}
	return backend.ScheduleRow{Def: d, Hash: declHash(d), Next: s.Next(now, zone(d.Spec))}, nil
}

// declHash is the hash of everything code declares of a schedule.
func declHash(d workflow.ScheduleDef) string {
	loc := ""
	if d.Spec.Loc != nil {
		loc = d.Spec.Loc.String()
	}
	b, _ := json.Marshal([]any{d.Flow, d.Name, d.Spec.Expr, loc, d.Input, d.Writer, d.Misfire, d.Window, d.SkipIfRunning, d.Jitter, d.Revision})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func zone(s cron.Spec) *time.Location {
	if s.Loc == nil {
		return time.UTC
	}
	return s.Loc
}

func (e *Engine) scheduler() (backend.Scheduler, error) {
	sc, ok := e.be.(backend.Scheduler)
	if !ok || !e.Has(backend.CapSchedules) {
		return nil, backend.Unsupported(backend.CapSchedules)
	}
	return boundedScheduler{e: e, sc: sc}, nil
}

// fireDue starts the runs of due schedule ticks: for each tick, its run
// first, under the tick key, then the compare-and-set on the next fire time.
// A crash between the two leaves the time where it was; the next caller
// finds the run made. A schedule whose tick failed is tried again at the next
// step. It returns how many schedules it moved, and what
// failed that the next step may do.
func (w *Worker) fireDue(ctx context.Context) (n int, failed error) {
	sc, err := w.e.scheduler()
	if err != nil {
		return 0, nil // no schedules here
	}
	// a schedule whose tick failed stays due and is listed again: ask for that
	// many more, so the others still get their turn
	rows, err := sc.FireDue(ctx, fireBatch+w.stuck)
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "fire due schedules failed", "err", err)
		}
		return 0, err
	}
	w.stuck = 0
	for _, r := range rows {
		moved, err := w.e.fireOne(ctx, sc, r)
		if err != nil {
			w.stuck++
			if !errors.Is(err, workflow.ErrUnsupported) { // that one waits for a deploy, as a run nobody serves does
				failed = errors.Join(failed, err)
			}
			if ctx.Err() == nil {
				w.e.logf(slog.LevelWarn, "schedule tick failed", "flow", r.Def.Flow, "schedule", r.Def.Name, "err", err)
			}
			continue
		}
		if moved {
			n++
		}
	}
	return n, failed
}

// fireOne fires the ticks of one due schedule its misfire policy picks and
// moves its next fire time past them.
func (e *Engine) fireOne(ctx context.Context, sc backend.Scheduler, r backend.ScheduleRow) (bool, error) {
	now, err := e.now(ctx)
	if err != nil {
		return false, err
	}
	ticks, next, err := dueTicks(r, now, e.misfireGrace())
	if err != nil {
		return false, err
	}
	var last time.Time
	var lastRun workflow.RunID
	for _, t := range ticks {
		id, _, err := e.startTick(ctx, r.Def, t)
		var refused *tickRefusal
		if errors.As(err, &refused) { // a tick that starts nothing, as a skipped one
			e.logf(slog.LevelInfo, "schedule tick refused by a start interceptor", "flow", r.Def.Flow, "schedule", r.Def.Name, "tick", t, "err", refused.err)
			err = nil
		}
		if err != nil {
			return false, err
		}
		last, lastRun = t, id
	}
	return sc.Advance(ctx, r.Def.Flow, r.Def.Name, r.Next, next, last, lastRun)
}

// dueTicks are the ticks from the row's next fire time up to now that its
// misfire policy fires, and the next fire time after them. A tick within
// grace of now is on time under every policy; older ones are missed:
// Skip fires none, FireOnce the latest, FireAll each (at most fireBatch per
// step, the rest at the next). A Window drops missed ticks older than it.
func dueTicks(r backend.ScheduleRow, now time.Time, grace time.Duration) ([]time.Time, time.Time, error) {
	s, err := cron.Parse(r.Def.Spec.Expr)
	if err != nil {
		return nil, time.Time{}, err
	}
	loc := zone(r.Def.Spec)
	var missed, onTime []time.Time
	t := r.Next
	for ; !t.IsZero() && !t.After(now); t = s.Next(t, loc) {
		switch {
		case now.Sub(t) <= grace:
			onTime = append(onTime, t)
		case r.Def.Window > 0 && now.Sub(t) > r.Def.Window:
		case r.Def.Misfire == workflow.FireAll:
			missed = append(missed, t)
		case r.Def.Misfire == workflow.FireOnce:
			missed = append(missed[:0], t)
		}
		if len(missed)+len(onTime) >= fireBatch {
			return pick(r.Def.Misfire, missed, onTime), s.Next(t, loc), nil
		}
	}
	return pick(r.Def.Misfire, missed, onTime), t, nil
}

// pick is what fires of the ticks found: FireOnce fires one run for all of
// them, the newest; the others fire every tick they kept.
func pick(p workflow.MisfirePolicy, missed, onTime []time.Time) []time.Time {
	all := append(missed, onTime...)
	if p == workflow.FireOnce && len(all) > 1 {
		return all[len(all)-1:]
	}
	return all
}

// tickRefusal is a tick a start interceptor refused: it starts nothing.
type tickRefusal struct{ err error }

func (r *tickRefusal) Error() string {
	return "engine: a start interceptor refused the tick: " + r.err.Error()
}
func (r *tickRefusal) Unwrap() error { return r.err }

// startTick creates the run of one tick through the start interceptors, as
// every start goes (design 6.4): the schedule made the tick's key, so the
// interceptors read the library's origin, and what they may change is the
// run's labels, source, queue and priority, as for a child. A refusal, or an
// interceptor that returns without calling next, is a *tickRefusal; once
// next is entered the tick's own result stands, whatever the interceptor
// returns after it.
func (e *Engine) startTick(ctx context.Context, d workflow.ScheduleDef, t time.Time) (id workflow.RunID, existing bool, err error) {
	nr, err := e.tickRun(ctx, d, t)
	if err != nil || len(e.opt.startIntercept) == 0 {
		if err != nil {
			return "", false, err
		}
		return e.createTick(ctx, d, t, nr)
	}
	req := workflow.StartRequest{Flow: nr.Flow, Input: d.Input, Writer: nr.Writer, Key: nr.Key, KeepKey: true, At: nr.DueAt,
		Queue: nr.Queue, Priority: nr.Priority, Labels: nr.Labels, Source: nr.Source}
	reached := false
	var made error // the tick's own result, once next is entered
	err = guard("StartInterceptor", func() error {
		_, err := e.intercepted(ctx, req, seal.Library(false), func(ctx context.Context, r workflow.StartRequest, _ seal.Origin) (workflow.RunRef, error) {
			if err := e.reserved(r); err != nil {
				return workflow.RunRef{}, err
			}
			reached = true
			nr.Labels, nr.Source, nr.Queue, nr.Priority = r.Labels, r.Source, r.Queue, r.Priority
			id, existing, made = e.createTick(ctx, d, t, nr)
			return workflow.RunRef{Flow: nr.Flow, ID: id}, made
		})
		return err
	})
	switch {
	case reached:
		return id, existing, made
	case err == nil:
		err = fmt.Errorf("%w: a StartInterceptor returned without calling next for a tick of %s", workflow.ErrMisuse, d.Name)
	}
	return "", false, &tickRefusal{err: err}
}

// tickRun is the run of one tick: under the tick's key, kept, pinned to the
// flow's current version (Version 0). createTick seals its input, once the
// interceptors have settled the labels a codec may pick its key by.
func (e *Engine) tickRun(ctx context.Context, d workflow.ScheduleDef, t time.Time) (nr backend.NewRun, err error) {
	codec := e.opt.codec
	key := d.TickKey(t)
	nr = backend.NewRun{ID: journal.NewRunID(), Flow: d.Flow, Key: key, LibraryKey: true, Instance: journal.NewInstanceID(),
		Writer: d.Writer, Codec: codec.Name(), KeyHash: hostkit.KeyHashScheme(codec), Tick: t, Source: "schedule:" + d.Name,
		DueAt: t.Add(jitter(key, d.Jitter))}
	if nr.InputFP, err = hostkit.Fingerprint(ctx, codec, nr.KeyHash, d.Input); err != nil {
		return backend.NewRun{}, err
	}
	return nr, nil
}

// createTick writes the run of one tick. A tick of a SkipIfRunning schedule
// whose slot is held makes no run.
func (e *Engine) createTick(ctx context.Context, d workflow.ScheduleDef, t time.Time, nr backend.NewRun) (workflow.RunID, bool, error) {
	var err error
	info := journal.CodecInfo{Run: nr.ID, RunKey: nr.Key, Flow: d.Flow, Payload: journal.PayloadInput, Labels: nr.Labels}
	if nr.Input, err = hostkit.Seal(ctx, e.opt.codec, info, d.Input); err != nil {
		return "", false, err
	}
	if d.SkipIfRunning {
		if err := e.limitStart(&nr, []journal.LimitKey{{Key: d.Slot(), Max: 1, SkipWhenFull: true}}); err != nil {
			return "", false, err
		}
	}
	var cs []backend.Created
	err = e.backend(ctx, "Create", func(ctx context.Context) (err error) { cs, err = e.be.Create(ctx, nr); return err })
	if d.SkipIfRunning && errors.Is(err, workflow.ErrSkipped) {
		return e.skippedTick(ctx, d, t, nr.Key)
	}
	if err != nil {
		return "", false, err
	}
	if len(cs) != 1 {
		return "", false, fmt.Errorf("engine: the backend answered one tick with %d runs", len(cs))
	}
	e.noticeCreated([]backend.NewRun{nr}, cs)
	e.wake.Notify()
	return cs[0].ID, cs[0].Existing, nil
}

// skippedTick is a SkipIfRunning tick whose slot is full. The run that holds
// it may be this tick's own, created before a crash stopped the step ahead of
// Advance: then that run is the tick's, and Advance records it.
func (e *Engine) skippedTick(ctx context.Context, d workflow.ScheduleDef, t time.Time, key string) (workflow.RunID, bool, error) {
	var row backend.RunRow
	err := e.backend(ctx, "Get", func(ctx context.Context) (err error) {
		row, err = e.be.Get(ctx, workflow.RunRef{Flow: d.Flow, Key: key})
		return err
	})
	switch {
	case err == nil:
		return row.ID, true, nil
	case !errors.Is(err, workflow.ErrNotFound):
		return "", false, err
	}
	e.logf(slog.LevelInfo, "schedule tick skipped: an earlier tick still runs", "flow", d.Flow, "schedule", d.Name, "tick", t)
	return "", false, nil
}

// jitter is a delay below j fixed by the tick's key, so every worker that
// fires the tick picks the same one.
func jitter(key string, j time.Duration) time.Duration {
	if j <= 0 {
		return 0
	}
	h := sha256.Sum256([]byte(key))
	return time.Duration(binary.BigEndian.Uint64(h[:8]) % uint64(j))
}

// PutSchedule is an operator's change of a schedule's spec, input or
// options; it never changes the revision or the hash code wrote, so a worker
// restarted with the same build keeps the operator's values.
func (e *Engine) PutSchedule(ctx context.Context, d workflow.ScheduleDef) error {
	if err := d.Err(); err != nil {
		return err
	}
	sc, err := e.scheduler()
	if err != nil {
		return err
	}
	now, err := e.now(ctx)
	if err != nil {
		return err
	}
	row, err := scheduleRow(d, now)
	if err != nil {
		return err
	}
	return sc.PutSchedule(ctx, row, true)
}

// Schedules lists every schedule.
func (e *Engine) Schedules(ctx context.Context) ([]backend.ScheduleRow, error) {
	sc, err := e.scheduler()
	if err != nil {
		return nil, err
	}
	return sc.ListSchedules(ctx)
}

// PauseSchedule stops or restarts a schedule's ticks. Ticks missed while
// paused follow the misfire policy when it restarts.
func (e *Engine) PauseSchedule(ctx context.Context, flow, name string, paused bool) error {
	sc, err := e.scheduler()
	if err != nil {
		return err
	}
	return sc.PauseSchedule(ctx, flow, name, paused)
}

// DeleteSchedule removes a schedule; runs it started are left alone.
func (e *Engine) DeleteSchedule(ctx context.Context, flow, name string) error {
	sc, err := e.scheduler()
	if err != nil {
		return err
	}
	return sc.DeleteSchedule(ctx, flow, name)
}

// TriggerSchedule starts a tick of a schedule now, outside its spec, under
// the key of the backend's current time: its next fire time does not move.
func (e *Engine) TriggerSchedule(ctx context.Context, flow, name string) (workflow.RunRef, error) {
	rows, err := e.Schedules(ctx)
	if err != nil {
		return workflow.RunRef{}, err
	}
	now, err := e.now(ctx)
	if err != nil {
		return workflow.RunRef{}, err
	}
	for _, r := range rows {
		if r.Def.Flow == flow && r.Def.Name == name {
			r.Def.Jitter = 0 // now, not somewhere in the spread
			id, existing, err := e.startTick(ctx, r.Def, now)
			var refused *tickRefusal
			if errors.As(err, &refused) {
				err = refused.err // the interceptor's refusal, as a Start returns it
			}
			switch {
			case err == nil && id == "":
				err = fmt.Errorf("%w: schedule %s: an earlier tick still runs", workflow.ErrSkipped, name)
			case err == nil && existing: // a tick at this very instant already started it
				err = fmt.Errorf("%w: schedule %s: run %s already holds the tick at %v", workflow.ErrExists, name, id, now)
			}
			return workflow.RunRef{Flow: flow, ID: id}, err
		}
	}
	return workflow.RunRef{}, fmt.Errorf("%w: schedule %s of flow %s", workflow.ErrNotFound, name, flow)
}
