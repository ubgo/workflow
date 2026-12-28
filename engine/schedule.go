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
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// fireBatch is how many due schedules one loop step reads, and how many
// missed ticks of one schedule FireAll starts in one step.
const fireBatch = 32

// misfireGrace is how late a tick may fire and still count as on time: a tick
// found within it fires under every policy.
const misfireGrace = time.Minute

// Schedule adds schedules declared in code; Start writes each to the backend
// under its Revision (design 6.7).
func (w *Worker) Schedule(defs ...workflow.ScheduleDef) error {
	if err := w.e.need(CapSchedules); err != nil {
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
func scheduleRow(d workflow.ScheduleDef, now time.Time) (ScheduleRow, error) {
	s, err := cron.Parse(d.Spec.Expr)
	if err != nil {
		return ScheduleRow{}, fmt.Errorf("%w: schedule %s: %w", workflow.ErrMisuse, d.Name, err)
	}
	return ScheduleRow{Def: d, Hash: declHash(d), Next: s.Next(now, zone(d.Spec))}, nil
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

func (e *Engine) scheduler() (Scheduler, error) {
	sc, ok := e.be.(Scheduler)
	if !ok || !e.Has(CapSchedules) {
		return nil, unsupported(CapSchedules)
	}
	return boundedScheduler{e: e, sc: sc}, nil
}

// fireDue starts the runs of due schedule ticks: for each tick, its run
// first, under the tick key, then the compare-and-set on the next fire time.
// A crash between the two leaves the time where it was; the next caller
// finds the run made. It returns how many schedules it moved.
func (w *Worker) fireDue(ctx context.Context) int {
	sc, err := w.e.scheduler()
	if err != nil {
		return 0
	}
	rows, err := sc.FireDue(ctx, fireBatch)
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "fire due schedules failed", "err", err)
		}
		return 0
	}
	n := 0
	for _, r := range rows {
		moved, err := w.e.fireOne(ctx, sc, r)
		if err != nil {
			if ctx.Err() == nil {
				w.e.logf(slog.LevelWarn, "schedule tick failed", "flow", r.Def.Flow, "schedule", r.Def.Name, "err", err)
			}
			continue
		}
		if moved {
			n++
		}
	}
	return n
}

// fireOne fires the ticks of one due schedule its misfire policy picks and
// moves its next fire time past them.
func (e *Engine) fireOne(ctx context.Context, sc Scheduler, r ScheduleRow) (bool, error) {
	now, err := e.now(ctx)
	if err != nil {
		return false, err
	}
	ticks, next, err := dueTicks(r, now)
	if err != nil {
		return false, err
	}
	var last time.Time
	var lastRun workflow.RunID
	for _, t := range ticks {
		id, _, err := e.startTick(ctx, r.Def, t)
		if err != nil {
			return false, err
		}
		last, lastRun = t, id
	}
	return sc.Advance(ctx, r.Def.Flow, r.Def.Name, r.Next, next, last, lastRun)
}

// dueTicks are the ticks from the row's next fire time up to now that its
// misfire policy fires, and the next fire time after them. A tick within
// misfireGrace of now is on time under every policy; older ones are missed:
// Skip fires none, FireOnce the latest, FireAll each (at most fireBatch per
// step, the rest at the next). A Window drops missed ticks older than it.
func dueTicks(r ScheduleRow, now time.Time) ([]time.Time, time.Time, error) {
	s, err := cron.Parse(r.Def.Spec.Expr)
	if err != nil {
		return nil, time.Time{}, err
	}
	loc := zone(r.Def.Spec)
	var missed, onTime []time.Time
	t := r.Next
	for ; !t.IsZero() && !t.After(now); t = s.Next(t, loc) {
		switch {
		case now.Sub(t) <= misfireGrace:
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

// startTick creates the run of one tick: under the tick's key, kept, pinned
// to the flow's current version (Version 0), its input the row's. A tick of
// a SkipIfRunning schedule whose slot is held makes no run.
func (e *Engine) startTick(ctx context.Context, d workflow.ScheduleDef, t time.Time) (id workflow.RunID, existing bool, err error) {
	codec := e.opt.codec
	key := d.TickKey(t)
	nr := NewRun{ID: journal.NewRunID(), Flow: d.Flow, Key: key, LibraryKey: true, Instance: journal.NewInstanceID(),
		Writer: d.Writer, Codec: codec.Name(), KeyHash: hostkit.KeyHashScheme(codec), Tick: t, Source: "schedule:" + d.Name,
		DueAt: t.Add(jitter(key, d.Jitter))}
	if nr.InputFP, err = hostkit.Fingerprint(ctx, codec, nr.KeyHash, d.Input); err != nil {
		return "", false, err
	}
	info := journal.CodecInfo{Run: nr.ID, RunKey: key, Flow: d.Flow, Payload: journal.PayloadInput}
	if nr.Input, err = hostkit.Seal(ctx, codec, info, d.Input); err != nil {
		return "", false, err
	}
	if d.SkipIfRunning {
		err := e.admitStart(ctx, &nr, []journal.LimitKey{{Key: d.Slot(), Max: 1, SkipWhenFull: true}})
		if errors.Is(err, workflow.ErrSkipped) {
			return e.skippedTick(ctx, d, t, key)
		}
		if err != nil {
			return "", false, err
		}
	}
	var cs []Created
	err = e.backend(ctx, "Create", func(ctx context.Context) (err error) { cs, err = e.be.Create(ctx, nr); return err })
	if d.SkipIfRunning && errors.Is(err, workflow.ErrSkipped) { // lost the slot to another start after the pre-check
		return e.skippedTick(ctx, d, t, key)
	}
	if err != nil {
		return "", false, err
	}
	if len(cs) != 1 {
		return "", false, fmt.Errorf("engine: the backend answered one tick with %d runs", len(cs))
	}
	e.wake.Notify()
	return cs[0].ID, cs[0].Existing, nil
}

// skippedTick is a SkipIfRunning tick whose slot is full. The run that holds
// it may be this tick's own, created before a crash stopped the step ahead of
// Advance: then that run is the tick's, and Advance records it.
func (e *Engine) skippedTick(ctx context.Context, d workflow.ScheduleDef, t time.Time, key string) (workflow.RunID, bool, error) {
	var row RunRow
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
func (e *Engine) Schedules(ctx context.Context) ([]ScheduleRow, error) {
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
			id, existing, err := e.startTick(ctx, r.Def, now)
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
