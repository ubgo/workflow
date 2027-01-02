package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/ticks"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Schedule gives the worker schedules made with workflow.Schedule. Call it
// before Start, which saves them. After you change a schedule in code, raise its
// Revision: a higher one replaces what is saved, a lower one changes nothing, so
// an old deploy cannot undo a new one. Start returns ErrMisuse for a changed
// schedule under the same Revision.
//
// Schedule returns ErrMisuse after Start and for one declared twice,
// ErrUnsupported when the backend has no schedules (backend.CapSchedules), and
// for a schedule that could not tick the error that PutSchedule has for it. With an
// error none of defs is added. Start checks the input again when the flow was
// registered after its schedule.
func (w *Worker) Schedule(defs ...workflow.ScheduleDef) error {
	if err := w.e.need(backend.CapSchedules); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state.started {
		return fmt.Errorf("%w: Schedule after Start", workflow.ErrMisuse)
	}
	all := slices.Clone(w.scheds)
	for _, d := range defs {
		if err := w.e.checkSchedule(d); err != nil {
			return err
		}
		if slices.ContainsFunc(all, func(o workflow.ScheduleDef) bool { return o.Flow == d.Flow && o.Name == d.Name }) {
			return fmt.Errorf("%w: schedule %s of flow %s is declared twice", workflow.ErrMisuse, d.Name, d.Flow)
		}
		all = append(all, d)
	}
	w.scheds = all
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
	for _, d := range defs { // its flow may be registered only now
		if err := w.e.checkSchedule(d); err != nil {
			return err
		}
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
		row, err := ticks.Row(d, now)
		if err != nil {
			return err
		}
		if err := sc.PutSchedule(ctx, row, false); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) scheduler() (backend.Scheduler, error) {
	sc, err := backend.As[backend.Scheduler](e.be, backend.CapSchedules)
	if err != nil {
		return nil, err
	}
	return boundedScheduler{e: e, sc: sc}, nil
}

// PutSchedule changes a schedule by hand, such as from an admin page: its times,
// input and options. The change stays when a worker with the same code starts
// again, until code with a higher Revision replaces it. A schedule that does not
// exist is made; code that declares its name later replaces that one at any Revision,
// also at 0, since no code has declared it before. It returns the error of a schedule that workflow.Schedule
// refused; ErrMisuse for one with no flow, no name, a misfire policy that does not
// exist, FireAll with SkipIfRunning, an expression that does not parse or that never fires, or a time zone that is time.Local or
// that nobody could load by its name; the error of the flow's body when
// that is registered here and cannot read the input; and ErrUnsupported when the
// backend has no schedules (backend.CapSchedules).
func (e *Engine) PutSchedule(ctx context.Context, d workflow.ScheduleDef) error {
	if err := hostkit.HostCall(ctx, "PutSchedule"); err != nil {
		return err
	}
	if err := e.checkSchedule(d); err != nil {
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
	row, err := ticks.Row(d, now)
	if err != nil {
		return err
	}
	return sc.PutSchedule(ctx, row, true)
}

// checkSchedule refuses a schedule that would show its mistake only at its ticks:
// one built by hand never passed workflow.Schedule. The input is checked by the
// body that checks a start of no version, as a tick is one.
func (e *Engine) checkSchedule(d workflow.ScheduleDef) error {
	names := cmp.Or(hostkit.CheckFlowName(d.Flow), hostkit.CheckScheduleName(d.Name))
	switch {
	case d.Err() != nil:
		return d.Err()
	case d.Flow == "" || d.Name == "":
		return fmt.Errorf("%w: a schedule needs a flow and a name, and has %q and %q", workflow.ErrMisuse, d.Flow, d.Name)
	case names != nil:
		return names
	case d.Misfire != workflow.FireOnce && d.Misfire != workflow.Skip && d.Misfire != workflow.FireAll:
		return fmt.Errorf("%w: schedule %s: there is no misfire policy %d", workflow.ErrMisuse, d.Name, d.Misfire)
	case d.Misfire == workflow.FireAll && d.SkipIfRunning:
		return fmt.Errorf("%w: schedule %s: FireAll with SkipIfRunning: of several missed ticks one would run, and the others be skipped for good", workflow.ErrMisuse, d.Name)
	case d.Window < 0 || d.Jitter < 0:
		return fmt.Errorf("%w: schedule %s: a misfire window of %v and a jitter of %v: neither is below 0", workflow.ErrMisuse, d.Name, d.Window, d.Jitter)
	case d.Spec.Loc == time.Local:
		return fmt.Errorf("%w: schedule %s: time.Local is another zone on another machine: load one by name with cron.LoadZone", workflow.ErrMisuse, d.Name)
	}
	if err := ticks.Check(d); err != nil {
		return err
	}
	if _, err := backend.ZoneOf(d.Spec.Loc).Location(); err != nil { // it could be saved, and not read again
		return fmt.Errorf("%w: schedule %s: %w", workflow.ErrMisuse, d.Name, err)
	}
	if body, ok := e.bodies.toCheck(d.Flow, 0); ok {
		if err := body.CheckInput(d.Input); err != nil {
			return err
		}
		if _, err := limitKeysOf(body, d.Input); hostkit.IsLimitKeyError(err) {
			return fmt.Errorf("schedule %s: %w", d.Name, err)
		}
	}
	return nil
}

// Schedules lists every schedule with its next time, its last tick and whether
// it is paused. It returns ErrUnsupported when the backend has no schedules
// (backend.CapSchedules). When some cannot be read it returns the others, and a
// *backend.DamagedError that names them.
func (e *Engine) Schedules(ctx context.Context) ([]backend.ScheduleRow, error) {
	sc, err := e.scheduler()
	if err != nil {
		return nil, err
	}
	return sc.ListSchedules(ctx)
}

// PauseSchedule stops a schedule until ResumeSchedule. Runs it started continue. A
// tick that a worker is starting at that moment may still start its run, and no other.
// It stays paused when the workers start again. Pausing twice is no error. It
// returns ErrNotFound for a schedule that does not exist, and ErrUnsupported
// when the backend has no schedules (backend.CapSchedules).
func (e *Engine) PauseSchedule(ctx context.Context, flow, name string) error {
	return e.setSchedulePaused(ctx, flow, name, true)
}

// ResumeSchedule lets a paused schedule start runs again. Its misfire policy
// says what becomes of the times it missed while it was paused. Its errors are
// those of PauseSchedule.
func (e *Engine) ResumeSchedule(ctx context.Context, flow, name string) error {
	return e.setSchedulePaused(ctx, flow, name, false)
}

func (e *Engine) setSchedulePaused(ctx context.Context, flow, name string, paused bool) error {
	if err := hostkit.HostCall(ctx, "PauseSchedule or ResumeSchedule"); err != nil {
		return err
	}
	sc, err := e.scheduler()
	if err != nil {
		return err
	}
	return sc.SetSchedulePaused(ctx, flow, name, paused)
}

// DeleteSchedule removes a schedule. Runs it started continue. A tick that a worker is
// starting at that moment may still start its run. A worker whose
// code still declares it makes it again at its next start, so take it out of the
// code too. Its errors are those of PauseSchedule.
func (e *Engine) DeleteSchedule(ctx context.Context, flow, name string) error {
	if err := hostkit.HostCall(ctx, "DeleteSchedule"); err != nil {
		return err
	}
	sc, err := e.scheduler()
	if err != nil {
		return err
	}
	return sc.DeleteSchedule(ctx, flow, name)
}

// TriggerSchedule starts a run of a schedule now, also when it is paused, and
// returns its ref. Its next time stays as it was. It returns ErrNotFound for a
// schedule that does not exist, ErrSkipped when it has SkipIfRunning and an
// earlier run still works or waits, ErrExists when the schedule already started a run in
// the same second, the error of a start interceptor that refused it, and
// ErrUnsupported when the backend has no schedules (backend.CapSchedules).
//
// The body reads the moment of the call as its [workflow.RunInfo] Tick, not the
// planned time of a tick: a trigger does not make up for one that was missed.
//
// A second is the finest instant of a schedule: two calls in one second start one
// run, and a call in the second of a tick that is due takes that tick's place.
// So an action or a Run that triggers and is made again a second later starts a second run.
// Start the flow there in place of the schedule: a start inside a call is made once.
func (e *Engine) TriggerSchedule(ctx context.Context, flow, name string) (workflow.RunRef, error) {
	if err := hostkit.HostCall(ctx, "TriggerSchedule"); err != nil {
		return workflow.RunRef{}, err
	}
	rows, unread := e.Schedules(ctx)
	if damaged := (*backend.DamagedError)(nil); unread != nil && !errors.As(unread, &damaged) {
		return workflow.RunRef{}, unread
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
			case err == nil && existing: // a tick of this very second already started it
				err = fmt.Errorf("%w: schedule %s: run %s already holds the tick at %v", workflow.ErrExists, name, id, now)
			}
			return workflow.RunRef{Flow: flow, ID: id}, err
		}
	}
	if unread != nil { // it may be one of those
		return workflow.RunRef{}, unread
	}
	return workflow.RunRef{}, fmt.Errorf("%w: schedule %s of flow %s", workflow.ErrNotFound, name, flow)
}

// fireBatch is how many due schedules are read at one time, and how many ticks of
// one schedule are started then at most; the rest come right after.
const fireBatch = 32

// misfireGrace is how late a tick may fire and still count as on time, so that Skip
// fires it too. FireOnce makes one run of several, on time or not. On an engine
// that polls less often than that, it is two polls, since a healthy worker finds a
// tick that late.
const misfireGrace = time.Minute

func (e *Engine) misfireGrace() time.Duration { return max(misfireGrace, 2*e.opt.poll) }

// fireSchedules asks for a round that fires the due schedules. A tick calls code of
// the app and waits for the locks of others, so the round has a goroutine of its own,
// and claims and heartbeats never wait for it. There is one at a time: a round asked for
// while one is under way follows it, since that one may have looked before the
// change that woke the loop.
func (w *Worker) fireSchedules(ctx context.Context) {
	if w.e.opt.noScheduler || ctx.Err() != nil {
		return
	}
	sc, err := w.e.scheduler()
	if err != nil {
		return // no schedules here
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state.draining { // what is due waits for the next worker, as the runs do
		return
	}
	if w.state.firing {
		w.state.fireAgain = true
		return
	}
	w.state.firing = true
	w.rounds.Add(1)
	go w.scheduleRounds(ctx, sc)
}

// scheduleRounds fires what is due until nothing more is found and nobody asked for
// another look, or ctx ends.
func (w *Worker) scheduleRounds(ctx context.Context, sc backend.Scheduler) {
	defer w.rounds.Done()
	for goesOn := true; goesOn; {
		var more bool
		var failed error
		err := guard("the due schedules", func() error { more, failed = w.fireDue(ctx, sc); return nil })
		if err != nil {
			w.e.logf(slog.LevelError, "a call panicked; the worker lives on", "where", "schedules", "err", err)
			failed = err
		}
		if more {
			w.e.moves.Add(1) // before the round is over: an Idle looks once more
		}
		w.mu.Lock()
		goesOn = (more || w.state.fireAgain) && ctx.Err() == nil && !w.state.draining
		w.state.firing, w.state.fireAgain, w.state.unfired = goesOn, false, failed
		w.looped.notify() // an Idle and a Drain wait for it
		w.mu.Unlock()
	}
}

// drains reports whether the worker was asked to drain.
func (w *Worker) drains() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.state.draining
}

// scheduleName names one schedule.
type scheduleName struct{ flow, name string }

// stuckTick is a schedule whose tick failed.
type stuckTick struct {
	scheduleName
	writes int64 // ScheduleRow.Writes then: one that was written since may fire now
	again
}

// fireDue starts the runs of due schedule ticks: for each tick, its run
// first, under the tick key, then the compare-and-set on the next fire time.
// A crash between the two leaves the time where it was; the next caller
// finds the run made. A schedule whose tick failed, or panicked in the codec, is
// tried again after a pause (again), behind all others, and those fire all the same. A
// tick that used up its time ends the round, so what became due meanwhile
// waits for one such tick at most. more says that there may be more to do at once: a
// schedule moved, or the round ended before the turn of one that did not fail
// before. failed is what a later round may do.
func (w *Worker) fireDue(ctx context.Context, sc backend.Scheduler) (more bool, failed error) {
	asked := w.asked.Load()
	if w.ticks.waits(asked) {
		return false, w.ticks.err
	}
	// a schedule whose tick failed stays due and is listed again: ask for that
	// many more, so the others still get their turn
	most := fireBatch + len(w.stuck)
	rows, err := sc.FireDue(ctx, most)
	if err != nil {
		if ctx.Err() == nil {
			w.ticks.failed(err, w.e.opt.poll, asked, w.freed.notify)
			w.e.logf(slog.LevelWarn, "fire due schedules failed", "err", err)
		}
		return false, err
	}
	w.ticks.worked()
	turn := func(r backend.ScheduleRow) int {
		return slices.IndexFunc(w.stuck, func(s stuckTick) bool { return s.scheduleName == nameOf(r) })
	}
	slices.SortStableFunc(rows, func(a, b backend.ScheduleRow) int { return turn(a) - turn(b) }) // -1: it did not fail
	isDue, tried := map[scheduleName]bool{}, map[scheduleName]bool{}
	for _, r := range rows {
		isDue[nameOf(r)] = true
	}
	var now []stuckTick // failed in this round
	for i, r := range rows {
		if w.drains() {
			break
		}
		s := stuckTick{scheduleName: nameOf(r), writes: r.Writes}
		if k := turn(r); k >= 0 && w.stuck[k].writes == r.Writes {
			s = w.stuck[k]
		}
		if s.waits(asked) {
			continue
		}
		tried[s.scheduleName] = true
		var moved bool
		err := guard("a schedule tick", func() (err error) { moved, err = w.e.fireOne(ctx, sc, r); return err })
		if err != nil {
			look := w.freed.notify
			if waitsForDeploy(err) {
				look = nil
			}
			s.failed(err, w.e.opt.giveBack, asked, look)
			now = append(now, s)
			if ctx.Err() == nil {
				w.e.logf(slog.LevelWarn, "schedule tick failed; it is tried again", "flow", r.Def.Flow, "schedule", r.Def.Name,
					"tries", s.tries, "next_in", s.wait, "err", err)
			}
		}
		more = more || moved
		if errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil { // the rest has its turn in the next round, before this one
			rest := rows[i+1:]
			more = more || len(rest) > 0 && turn(rest[0]) < 0
			break
		}
	}
	// one that had no turn, or waits, stays; one that is not due any more is forgotten, unless it may be behind the rows read
	w.stuck = slices.DeleteFunc(w.stuck, func(s stuckTick) bool {
		gone := tried[s.scheduleName] || !isDue[s.scheduleName] && len(rows) < most
		if gone {
			s.stop()
		}
		return gone
	})
	w.stuck = append(w.stuck, now...)
	for _, s := range w.stuck {
		if !waitsForDeploy(s.err) {
			failed = errors.Join(failed, s.err)
		}
	}
	return more, failed
}

func nameOf(r backend.ScheduleRow) scheduleName { return scheduleName{r.Def.Flow, r.Def.Name} }

// waitsForDeploy reports whether a tick failed since no worker served the flow yet, as with
// a run that nobody serves: an Idle does not wait for it.
func waitsForDeploy(err error) bool { return errors.Is(err, workflow.ErrUnsupported) }

// fireOne fires the ticks of one due schedule its misfire policy picks and
// moves its next fire time past them. When somebody paused, deleted or changed the
// schedule meanwhile, or another worker was first, it starts no more of them, and those
// that did not start stay due.
func (e *Engine) fireOne(ctx context.Context, sc backend.Scheduler, r backend.ScheduleRow) (bool, error) {
	now, err := e.now(ctx)
	if err != nil {
		return false, err
	}
	due, next, err := ticks.Due(r, now, e.misfireGrace(), fireBatch)
	if err != nil {
		return false, err
	}
	var last time.Time
	var lastRun workflow.RunID
	for _, t := range due {
		asSeen, err := sc.AsSeen(ctx, r)
		if err != nil {
			return false, err
		}
		if !asSeen {
			if last.IsZero() {
				return false, nil
			}
			next = t
			break
		}
		id, err := e.fireTick(ctx, r.Def, t)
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
	return sc.Advance(ctx, r, next, last, lastRun)
}

// fireTick is startTick in the time of one tick: the interceptors, the codec and the
// writes have one lease together, so none of them holds up the other schedules for long.
func (e *Engine) fireTick(ctx context.Context, d workflow.ScheduleDef, t time.Time) (workflow.RunID, error) {
	tctx, cancel := e.bounded(ctx)
	defer cancel()
	id, _, err := e.startTick(tctx, d, t)
	return id, outOfTime(ctx, tctx, err)
}

// tickRefusal is a tick a start interceptor refused: it starts nothing.
type tickRefusal struct{ err error }

func (r *tickRefusal) Error() string {
	return "engine: a start interceptor refused the tick: " + r.err.Error()
}

func (r *tickRefusal) Unwrap() error { return r.err }

// startTick creates the run of one tick through the start interceptors, as
// every start goes: the schedule made the tick's key, so the
// interceptors read the library's origin, and what they may change is the
// run's labels, source, queue and priority, as for a child. A refusal, or an
// interceptor that returns without calling next, is a *tickRefusal. A panic before
// next is none, and neither is what an interceptor answered after ctx had ended, by its
// time or with its worker: the tick is tried again. Once next is entered the tick's own
// result counts, whatever the interceptor returns after it.
func (e *Engine) startTick(ctx context.Context, d workflow.ScheduleDef, t time.Time) (id workflow.RunID, existing bool, err error) {
	nr, err := e.tickRun(ctx, d, t)
	if err != nil {
		return "", false, err
	}
	if len(e.opt.startIntercept) == 0 {
		return e.createTick(ctx, d, t, nr)
	}
	req := madeRequest(&nr, d.Input)
	req.KeepKey = true       // a tick's key is kept, as every key of the library
	made := errStartPanicked // the tick's own result, once next is entered; it stays when the codec or the backend panics there
	reached, err := e.interceptMade(ctx, &nr, req, func(ctx context.Context) (workflow.RunID, error) {
		id, existing, made = e.createTick(ctx, d, t, nr)
		return id, made
	})
	switch {
	case reached && errors.Is(made, errStartPanicked) && err != nil:
		return "", false, err // it says what panicked
	case reached:
		return id, existing, made
	case errors.Is(err, errPanicked):
		return "", false, err
	case ctx.Err() != nil: // no answer in time, whatever it says
		return "", false, cmp.Or(err, ctx.Err())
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
	nr = backend.NewRun{
		ID:         journal.NewRunID(),
		Flow:       d.Flow,
		Key:        key,
		LibraryKey: true,
		Instance:   journal.NewInstanceID(),
		Writer:     d.Writer,
		Codec:      codec.Name(),
		KeyHash:    hostkit.KeyHashScheme(codec),
		Tick:       t,
		Source:     "schedule:" + d.Name,
		DueAt:      t.Add(ticks.Jitter(key, d.Jitter)),
	}
	if nr.InputFP, err = hostkit.Fingerprint(ctx, codec, nr.KeyHash, d.Input); err != nil {
		return backend.NewRun{}, err
	}
	return nr, nil
}

// createTick writes the run of one tick. A tick of a SkipIfRunning schedule
// whose slot is held makes no run.
func (e *Engine) createTick(ctx context.Context, d workflow.ScheduleDef, t time.Time, nr backend.NewRun) (workflow.RunID, bool, error) {
	if err := e.sealInput(ctx, &nr, d.Input); err != nil {
		return "", false, err
	}
	if d.SkipIfRunning {
		if err := e.limitStart(&nr, []journal.LimitKey{{Key: d.Slot(), Max: 1, SkipWhenFull: true}}); err != nil {
			return "", false, err
		}
	}
	cs, err := call(ctx, e, "Create", func(ctx context.Context) ([]backend.Created, error) { return e.be.Create(ctx, nr) })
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
	e.wake.notify()
	return cs[0].ID, cs[0].Existing, nil
}

// skippedTick is a SkipIfRunning tick whose slot is full. The run that holds
// it may be this tick's own, created before a crash stopped the round ahead of
// Advance: then that run is the tick's, and Advance records it.
func (e *Engine) skippedTick(ctx context.Context, d workflow.ScheduleDef, t time.Time, key string) (workflow.RunID, bool, error) {
	row, err := call(ctx, e, "Get", func(ctx context.Context) (backend.RunRow, error) {
		return e.be.Get(ctx, workflow.RunRef{Flow: d.Flow, Key: key})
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
