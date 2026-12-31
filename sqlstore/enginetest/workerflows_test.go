package enginetest_test

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// notThroughAWorker are the cases of FlowSuite that a worker cannot run, each
// with the reason.
var notThroughAWorker = map[string]string{
	// Of RunInline alone: a host has no such option.
	"a dry run is a run of its own":                   "DryRun is an option of RunInline: no start on an engine asks for it",
	"a signal kept before the wait, and one per wait": "it uses Answers, an option of RunInline",
	"Answers are asked with what the run last said":   "it is about Answers, an option of RunInline",
	"a plain job never touches the journal":           "it counts the reads and writes RunInline makes of its store",
	// Two calls of RunInline at once for one run.
	"a stalled worker's writes are refused and its call is the only one that repeats": "the second call is told that the run is held, and a worker is told nothing; a stalled worker is in the backend suite (claim/stalled-lease)",
	"a second pass of a run that a live pass of this process holds is refused":        "as above: a worker is never handed a run another one holds",
	// RunInline resumes and resets a run with the body at hand; an operator of an
	// engine does it without one, so no version is refused.
	"a refused version changes nothing":                    "Engine.Resume names no body, so it refuses none",
	"a reset by a body of another version changes nothing": "Engine.Reset names no body, so it refuses none",
}

// TestFlowsThroughAWorker runs the flow suite the way an app does: every run
// is started on an engine, and a worker claims it, runs its passes and its
// children, over a real database and over the memory backend.
func TestFlowsThroughAWorker(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		flowsThroughAWorker(t, workerHarness(func(_ *testing.T, c *workedCase) workedStore {
			if c.memory == nil { // a store that is opened again is the same one: it lives as long as the program
				c.memory = memory.New(memory.WithClock(c.clock))
			}
			return workedStore{InlineStore: c.memory.Inline(), be: namedMemory{c.memory}, close: func() error { return nil }}
		}))
	})
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		flowsThroughAWorker(t, workerHarness(func(t *testing.T, c *workedCase) workedStore {
			if c.loc == "" {
				c.loc = e.Loc(t)
			}
			s := e.Open(t, c.loc, sqlstore.WithClock(c.clock))
			return workedStore{InlineStore: s, be: namedRuns{s.Backend()}, close: s.DB().Close}
		}))
	})
}

func flowsThroughAWorker(t *testing.T, h journaltest.Harness) {
	used := map[string]bool{}
	h.Hosted.Skip = func(name string) string {
		used[name] = true
		return notThroughAWorker[name]
	}
	journaltest.FlowSuite(t, h)
	if strings.Contains(flag.Lookup("test.run").Value.String(), "/") {
		return // some of the cases only
	}
	for name := range notThroughAWorker {
		if !used[name] && !t.Failed() {
			t.Errorf("notThroughAWorker names %q, which is no case", name)
		}
	}
}

// workerHarness is harness with workers in place of RunInline.
func workerHarness(store func(*testing.T, *workedCase) workedStore) journaltest.Harness {
	cases := map[journal.InlineStore]*workedCase{}
	open := func(t *testing.T, c *workedCase) journal.InlineStore {
		s := store(t, c)
		cases[&s] = c
		return &s
	}
	return journaltest.Harness{
		Reopen: func(t *testing.T, s journal.InlineStore) journal.InlineStore {
			if err := s.(*workedStore).close(); err != nil {
				t.Fatal(err)
			}
			return open(t, cases[s])
		},
		Hosted: &journaltest.Hosted{
			New: func(t *testing.T, c *clock.Fake) journal.InlineStore {
				return open(t, &workedCase{clock: c, bodies: map[string]workflow.Definition{}})
			},
			Host: func(s journal.InlineStore, c *clock.Fake) journaltest.Operated {
				return engine.New(s.(*workedStore).be, engine.Clock(c), engine.Logger(nil))
			},
			Work: func(ctx context.Context, w journaltest.Work) error { return cases[w.Store].work(ctx, w) },
		},
	}
}

// workedCase is one case's place, and the children's bodies its workers met.
type workedCase struct {
	loc    string          // of a database
	memory *memory.Backend // or the store itself
	clock  *clock.Fake
	bodies map[string]workflow.Definition
}

// workedStore gives a pass that a case begins itself, to leave it as a dead
// process does, the lease of a worker's: RunInline's has no end, so no worker
// would ever take the run.
type workedStore struct {
	journal.InlineStore
	be    backend.Backend
	close func() error
}

func (s *workedStore) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	b, err := s.InlineStore.Begin(ctx, req)
	if err == nil && b.Lease != (journal.Lease{}) && !req.Operator {
		_, err = s.be.Renew(ctx, req.Run, b.Lease, 30*time.Second)
	}
	return b, err
}

// namedRuns is a backend that creates a run under the id the ctx gives: the
// suite finds a run again by a name of its own.
type (
	namedRuns   struct{ *sqlstore.Backend }
	namedMemory struct{ *memory.Backend }
)

type runName struct{}

func (n namedRuns) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	return n.Backend.Create(ctx, named(ctx, runs)...)
}

func (n namedMemory) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	return n.Backend.Create(ctx, named(ctx, runs)...)
}

func named(ctx context.Context, runs []backend.NewRun) []backend.NewRun {
	if id, ok := ctx.Value(runName{}).(workflow.RunID); ok {
		runs = slices.Clone(runs)
		runs[0].ID = id
	}
	if len(runs) > 1 { // a claim takes runs due at one time by id, and the cases count on the order of the items
		runs = slices.Clone(runs)
		ids := make([]workflow.RunID, len(runs))
		for i, r := range runs {
			ids[i] = r.ID
		}
		slices.Sort(ids)
		for i := range runs {
			runs[i].ID = ids[i]
		}
	}
	return runs
}

// fleet is the workers of one engine. The suite hands over the flow it starts
// alone, so a flow's children get a worker each when the flow names them, as a
// deploy of the same program would have registered them.
type fleet struct {
	c   *workedCase
	eng *engine.Engine
	ctx context.Context

	mu      sync.Mutex
	serves  map[string]bool
	failed  error
	running sync.WaitGroup
}

func bodyName(d workflow.Definition) string { return fmt.Sprintf("%s@%d", d.Name(), d.Version()) }

// serve starts a worker for d, unless one serves it.
func (f *fleet) serve(d workflow.Definition) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.serves[bodyName(d)] {
		return
	}
	f.serves[bodyName(d)], f.c.bodies[bodyName(d)] = true, d
	w := f.eng.Worker(engine.Slots(1)) // one run at a time, in the order they are due: the cases count on it
	if err := w.Register(learner{d, someBody, f}); err != nil {
		f.failed = errors.Join(f.failed, err)
		return
	}
	f.running.Go(func() {
		if err := w.Start(f.ctx); err != nil && f.ctx.Err() == nil {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.failed = errors.Join(f.failed, err)
		}
	})
}

// has reports whether this program has a body of the flow, of any version, and
// whether one of them runs a run pinned to pin.
func (f *fleet) has(flow string, pin int) (body, takes bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for name := range f.serves {
		if d := f.c.bodies[name]; d.Name() == flow {
			body, takes = true, takes || journal.Takes(pin, d.Version(), d.UpgradeFrom())
		}
	}
	return body, takes
}

// size is how many bodies are served, and what a worker failed with.
func (f *fleet) size() (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.serves), f.failed
}

// learner is a flow that tells the fleet of each child it names.
type learner struct {
	workflow.Definition
	hasBody
	f *fleet
}

// hasBody has learner pass for a flow with a function, which a worker asks for
// and an embedded Definition does not say. Every method the two share is the
// Definition's: it lies less deep.
type hasBody struct{ workflow.Flow[string, string] }

var someBody = hasBody{workflow.Define("some-body", func(workflow.Ctx, string) (string, error) { return "", nil })}

func (d learner) Pass(ctx context.Context, p journal.PassRequest) journal.PassResult {
	p.Starter = learnerStarter{p.Starter, d.f}
	return d.Definition.Pass(ctx, p)
}

type learnerStarter struct {
	journal.Starter
	f *fleet
}

func (s learnerStarter) StartChildren(ctx context.Context, req journal.SpawnRequest) error {
	s.f.serve(req.Child.(workflow.Definition))
	return s.Starter.StartChildren(ctx, req)
}

// DriveChildren implements journal.Driver, which is asked on every pass that
// finds its children started: it runs none, it only learns their flow.
func (s learnerStarter) DriveChildren(_ context.Context, req journal.SpawnRequest) error {
	s.f.serve(req.Child.(workflow.Definition))
	return nil
}

// work implements journaltest.Hosted.
func (c *workedCase) work(ctx context.Context, w journaltest.Work) error {
	opts := []engine.Option{engine.Clock(c.clock), engine.Grace(200 * time.Millisecond), engine.Logger(nil)}
	if w.Codes != nil {
		opts = append(opts, engine.Errors(w.Codes))
	}
	eng := engine.New(w.Store.(*workedStore).be, opts...)
	if err := begin(ctx, eng, w); err != nil {
		return err
	}
	stopping, stop := context.WithCancel(ctx)
	f := &fleet{c: c, eng: eng, ctx: stopping, serves: map[string]bool{}}
	defer f.stopped(ctx)
	defer stop()
	f.serve(w.Flow)
	for {
		before, err := f.size()
		if err == nil {
			err = eng.Idle(ctx)
		}
		if err != nil {
			return err
		}
		if now, err := f.size(); now != before || err != nil {
			continue // a child's worker came while the others went idle
		}
		if more, err := c.moveOn(ctx, f, w); err != nil || !more {
			return err
		}
	}
}

// stopped waits for the workers. Once the case's time is over the clock goes on
// meanwhile: a worker whose write failed tries again on that clock, which nobody
// else moves any more.
func (f *fleet) stopped(ctx context.Context) {
	done := make(chan struct{})
	go func() { f.running.Wait(); close(done) }()
	for {
		select {
		case <-done:
			return
		case <-time.After(time.Second):
			if ctx.Err() != nil {
				f.c.clock.Advance(time.Second)
			}
		}
	}
}

// begin starts the run, or has the one that is there go on, as RunInline does:
// a run with the name and the same input goes on as it stands, one that failed
// at a call or changed is resumed.
func begin(ctx context.Context, eng *engine.Engine, w journaltest.Work) error {
	ref := workflow.RunRef{ID: w.Run}
	row, err := eng.Get(ctx, ref)
	switch {
	case errors.Is(err, workflow.ErrNotFound):
		return w.Start(context.WithValue(ctx, runName{}, w.Run), eng, workflow.Key(string(w.Run)), workflow.KeepKey())
	case err != nil:
		return err
	case row.Key != "" && !row.LibraryKey: // a case may write a run into the store itself, with no key
		if err := w.Start(ctx, eng, workflow.Key(row.Key), workflow.KeepKey()); !errors.Is(err, workflow.ErrExists) || errors.Is(err, workflow.ErrKeyConflict) {
			return err
		}
	}
	if w.ResetFrom != "" {
		return eng.Reset(ctx, ref, journal.ResetRequest{From: w.ResetFrom})
	}
	if row.Status != workflow.StatusFailed && row.Status != workflow.StatusChanged {
		return lookAgain(ctx, eng, w)
	}
	v, err := w.Store.View(ctx, w.Run)
	if err != nil {
		return err
	}
	if row.Status == workflow.StatusFailed && !slices.ContainsFunc(v.Records, journal.Record.RunsOrWaits) {
		return nil // a plain job saved nothing to go on over
	}
	return eng.Resume(ctx, ref)
}

// lookAgain makes a parked run, and each parked run below it, due now, as a
// worker leaves them that took them and stopped before their first call.
// RunInline runs a pass of a parked run each time it is asked, and a worker only
// when something woke it: without this no case would see what new code makes of
// a run that waits.
func lookAgain(ctx context.Context, eng *engine.Engine, w journaltest.Work) error {
	rows, err := withChildren(ctx, eng, w.Store, w.Run)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if r.Status != workflow.StatusWaiting {
			continue
		}
		v, err := w.Store.View(ctx, r.ID)
		if err != nil {
			return err
		}
		now := w.Clock.Now()
		b, err := w.Store.Begin(ctx, journal.BeginRequest{Run: r.ID, Flow: r.Flow, Version: r.Pin, Input: v.StartInput, InputFP: v.StartFP, KeyHash: r.KeyHash, Now: now})
		if err != nil {
			return err
		}
		if b.Lease == (journal.Lease{}) {
			continue
		}
		if _, err := w.Store.Settle(ctx, b.Lease, journal.Settlement{Run: r.ID, Abandon: true, Unbegun: true, Now: now}); err != nil {
			return err
		}
	}
	return nil
}

// moveOn does what an idle fleet needs to go on: a worker for a child of an
// earlier call, or time. It answers false when the run has stopped or only
// somebody outside can move it.
func (c *workedCase) moveOn(ctx context.Context, f *fleet, w journaltest.Work) (bool, error) {
	rows, err := withChildren(ctx, f.eng, w.Store, w.Run)
	if err != nil || rows[0].Status.Stopped() {
		return false, err
	}
	now := c.clock.Now()
	var next time.Time
	var left *backend.RunRow
	again := false
	for i, r := range rows {
		if r.Status == workflow.StatusRunning && r.LeaseEnd.After(now) { // its worker is dead: another takes it when its lease ends
			r.Status, r.DueAt = workflow.StatusQueued, r.LeaseEnd
		}
		if r.Status != workflow.StatusQueued && (r.Status != workflow.StatusWaiting || r.DueAt.IsZero()) {
			continue
		}
		if !r.DueAt.After(now) { // due, and nobody took it
			body, takes := f.has(r.Flow, r.Pin)
			if d, ok := c.bodies[fmt.Sprintf("%s@%d", r.Flow, r.Pin)]; ok && !body {
				f.serve(d)
				again = true
			} else if takes { // the claim passed over it: a reader of the case had its row locked
				again = true
			} else {
				left = &rows[i]
			}
		} else if next.IsZero() || r.DueAt.Before(next) {
			next = r.DueAt
		}
	}
	if again {
		return true, nil
	}
	if left != nil {
		return false, fmt.Errorf("%w: run %s of flow %s version %d is due, and no worker of this program takes it", journal.ErrPinned, left.ID, left.Flow, left.Pin)
	}
	if next.IsZero() {
		return false, nil
	}
	if !w.Still {
		c.clock.Set(next)
		return true, nil
	}
	if rows[0].Status != workflow.StatusQueued {
		return false, nil
	}
	if w.Waits != nil {
		w.Waits()
	}
	t := c.clock.NewTimer(next.Sub(now)) // RunInline stays for a job's next try, however long
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false, context.Cause(ctx)
	case <-t.C():
		return true, nil
	}
}

// withChildren is a run and every run below it.
func withChildren(ctx context.Context, eng *engine.Engine, s journal.InlineStore, id workflow.RunID) ([]backend.RunRow, error) {
	row, err := eng.Get(ctx, workflow.RunRef{ID: id})
	if err != nil {
		return nil, err
	}
	v, err := s.View(ctx, id)
	if err != nil {
		return nil, err
	}
	rows := []backend.RunRow{row}
	for _, k := range v.Children {
		below, err := withChildren(ctx, eng, s, k.Run)
		if err != nil {
			return nil, err
		}
		rows = append(rows, below...)
	}
	return rows, nil
}
