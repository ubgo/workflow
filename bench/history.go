//go:build !v02

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// history is one run whose history grows to the last of -marks. At each mark
// the run is woken -passes times. Each such pass reads the whole history,
// replays every call, takes the signal, saves the next wait and settles;
// medians are printed. The time of a new call at that length is that of the
// last -fresh calls before the mark, which are always made.
//
// Every write of a call reads the run's whole history (sqlstore Put), so
// making 20,000 calls takes hours. With -grow fill the calls before those
// last ones are copies of the run's first saved record, written under an
// operator's lease: a pass reads and replays them like any other.
type history struct {
	common
	marks  ints
	output int
	passes int
	grow   string
	fresh  int
}

// What -grow takes.
const (
	growFill  = "fill"
	growCalls = "calls"
)

func (s *history) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	s.marks = ints{1000, 2000, 10_000, 20_000}
	fs.Var(&s.marks, "marks", "saved calls at which passes are measured, rising")
	fs.IntVar(&s.output, "output", 200, "output of each call in bytes")
	fs.IntVar(&s.passes, "passes", 5, "passes measured at each mark")
	fs.StringVar(&s.grow, "grow", growFill, "fill (all but the last calls before a mark are copies of a saved one) or calls (every one is made)")
	fs.IntVar(&s.fresh, "fresh", 10, "calls made and timed before each mark")
}

func (s *history) check(env) error {
	if s.grow != growFill && s.grow != growCalls {
		return fmt.Errorf("unknown -grow %q", s.grow)
	}
	last := 1 // the first call, made before any mark
	for _, m := range s.marks {
		if m < last+s.fresh {
			return fmt.Errorf("-marks must rise by at least -fresh (%d), the first from 1", s.fresh)
		}
		last = m
	}
	return errors.Join(s.common.check(), atLeast(1, "passes", s.passes), atLeast(1, "fresh", s.fresh))
}

var historyCols = []string{
	"output size", "calls saved", "records read", "read of the history", "bytes read",
	"replay in the body", "whole pass", "one new call", "load start / end",
}

const flowLong = "bench-long" // one run of very many saved calls

// passEnd is one pass of the run, from its start to after its settle.
type passEnd struct {
	start, end time.Time
	status     journal.RunStatus
	left       journal.PassLeft
	err        error
}

// longRun is what the body and the engine tell of the one run.
type longRun struct {
	mu      sync.Mutex
	started time.Time
	target  string          // the wait the next pass is woken for
	reached time.Time       // when the body came to it
	fresh   []time.Duration // the calls made, not replayed, since the last mark
	ends    chan passEnd
}

func (l *longRun) observe(o journal.Observed) {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case o.Left != "":
		l.ends <- passEnd{start: l.started, end: now, status: o.Status, left: o.Left, err: o.Err}
	case o.Status == journal.RunRunning:
		l.started = now
	}
}

func (l *longRun) at(wait string) {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if wait == l.target {
		l.reached = now
	}
}

// flow saves one call and waits. Then for each mark it makes calls up to
// the mark and waits -passes+1 times: once per pass that is measured there,
// and once more while the history is filled up towards the next mark. A run
// is always filled at a wait it has saved, since a new call is refused while
// a saved one is not reached.
func (s *history) flow(l *longRun) workflow.Flow[msg, int] {
	out := strings.Repeat("x", max(s.output-2, 0)) // its JSON has two quotes
	return workflow.Define(flowLong, func(ctx workflow.Ctx, _ msg) (int, error) {
		call := func(i int) error {
			made := false
			start := time.Now()
			_, err := workflow.Run(ctx, longCall(i), func(context.Context) (string, error) { made = true; return out, nil })
			if made && err == nil {
				d := time.Since(start)
				l.mu.Lock()
				l.fresh = append(l.fresh, d)
				l.mu.Unlock()
			}
			return err
		}
		wait := func(id string) error {
			l.at(id)
			_, err := workflow.Wait(ctx, id, goSignal)
			return err
		}
		if err := call(0); err != nil {
			return 0, err
		}
		if err := wait("start"); err != nil {
			return 0, err
		}
		done := 1
		for _, mark := range s.marks {
			for ; done < mark; done++ {
				if err := call(done); err != nil {
					return 0, err
				}
			}
			for k := range s.passes + 1 {
				if err := wait(passWait(mark, k)); err != nil {
					return 0, err
				}
			}
		}
		return done, nil
	}, workflow.Accepts(goSignal))
}

func longCall(i int) string       { return "s" + strconv.Itoa(i) }
func passWait(mark, k int) string { return "at-" + strconv.Itoa(mark) + "-" + strconv.Itoa(k) }

func (s *history) run(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	l := &longRun{ends: make(chan passEnd, 16)}
	fl := s.flow(l)
	b := &timed{Backend: w.store.Backend()}
	// Past the default bounds (20,000 records, 32 MB), which this measures.
	eng := newEngine(b, engine.Observe(l.observe), engine.History(99_999, 1<<30))
	wk, err := startWorker(ctx, eng, 1, fl)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, wk.stop()) }()
	h, err := fl.Start(ctx, eng, msg{K: kindTput})
	if err != nil {
		return res, err
	}
	g := &growing{history: s, w: w, backend: b, eng: eng, long: l, ref: h.Ref(), saved: 1}
	if _, err := g.parked(ctx, "the first call"); err != nil {
		return res, err
	}
	for _, mark := range s.marks {
		row, err := g.measureAt(ctx, mark)
		if err != nil {
			return res, err
		}
		res.rows = append(res.rows, row)
	}
	return res, nil
}

// growing is the one run while it is measured.
type growing struct {
	*history
	w       *wfStore
	backend *timed
	eng     *engine.Engine
	long    *longRun
	ref     workflow.RunRef
	saved   int // calls
}

// parked waits for the next pass to end, which must leave the run waiting.
func (g *growing) parked(ctx context.Context, what string) (passEnd, error) {
	select {
	case p := <-g.long.ends:
		if p.left != journal.PassSettled || p.status != journal.RunWaiting {
			why := errors.Join(errors.New("not parked"), p.err)
			return p, fmt.Errorf("%s: the pass ended %s, the run %s: %w", what, p.left, p.status, why)
		}
		return p, nil
	case <-time.After(g.timeout):
		return passEnd{}, fmt.Errorf("%s: no pass ended within %s", what, g.timeout)
	case <-ctx.Done():
		return passEnd{}, ctx.Err()
	}
}

// measureAt grows the run to mark calls and is the row of its passes there.
func (g *growing) measureAt(ctx context.Context, mark int) ([]cell, error) {
	l0 := loadAverage()
	if err := g.growTo(ctx, mark); err != nil {
		return nil, err
	}
	var (
		reads, replays, passes []time.Duration
		last                   passParts
	)
	for k := range g.passes {
		p, err := g.onePass(ctx, mark, k)
		if err != nil {
			return nil, err
		}
		reads = append(reads, p.read)
		replays = append(replays, p.replay)
		passes = append(passes, p.whole)
		last = p
	}
	if g.w.engine == "sqlite" { // no connection to count on: what is stored of the records
		q := "SELECT coalesce(sum(length(data)), 0) FROM " + prefix + "records WHERE run = " + g.w.mark(1)
		n, err := g.w.count(ctx, q, string(g.ref.ID))
		if err != nil {
			return nil, err
		}
		last.bytes = int64(n)
	}
	if last.records < mark {
		return nil, fmt.Errorf("a pass at %d calls read %d records", mark, last.records)
	}
	fresh, err := g.freshCalls(mark)
	if err != nil {
		return nil, err
	}
	return []cell{
		txt(strconv.Itoa(g.output) + " B"),
		count(mark),
		count(last.records),
		dur(middle(reads)),
		num(float64(last.bytes)/1e6, 2, " MB"),
		dur(middle(replays)),
		dur(middle(passes)),
		dur(middle(fresh)),
		loads(l0),
	}, nil
}

// growTo wakes the run to make its calls up to mark. With -grow fill all but
// the last of them are written into its history before.
func (g *growing) growTo(ctx context.Context, mark int) error {
	if to := mark - g.fresh; g.grow == growFill && to > g.saved {
		if err := fill(ctx, g.w, g.ref.ID, g.saved, to); err != nil {
			return fmt.Errorf("fill to %d calls: %w", to, err)
		}
	}
	g.long.mu.Lock()
	g.long.fresh = nil
	g.long.mu.Unlock()
	if err := workflow.Send(ctx, g.eng, g.ref, goSignal, 1); err != nil {
		return err
	}
	if _, err := g.parked(ctx, fmt.Sprintf("growing to %d calls", mark)); err != nil {
		return err
	}
	g.saved = mark
	return nil
}

// passParts is where the time of one pass went.
type passParts struct {
	read    time.Duration // of the history
	replay  time.Duration // from the read to the wait the pass was woken for
	whole   time.Duration
	records int   // read
	bytes   int64 // read
}

// onePass wakes the run for its k-th wait at mark and times the pass.
func (g *growing) onePass(ctx context.Context, mark, k int) (passParts, error) {
	var p passParts
	g.long.mu.Lock()
	g.long.target, g.long.reached = passWait(mark, k), time.Time{}
	g.long.mu.Unlock()
	g.backend.fromPostgres(&g.w.read)
	if err := workflow.Send(ctx, g.eng, g.ref, goSignal, 1); err != nil {
		return p, err
	}
	pass, err := g.parked(ctx, fmt.Sprintf("a pass at %d calls", mark))
	if err != nil {
		return p, err
	}
	read, ok := g.backend.lastRead()
	g.long.mu.Lock()
	reached := g.long.reached
	g.long.mu.Unlock()
	if !ok || read.start.Before(pass.start) || reached.Before(read.end) {
		return p, fmt.Errorf("a pass at %d calls did not read the history and come to its wait", mark)
	}
	return passParts{
		read:    read.took(),
		replay:  reached.Sub(read.end),
		whole:   pass.end.Sub(pass.start),
		records: read.records,
		bytes:   read.bytes,
	}, nil
}

// freshCalls are the times of the last -fresh calls made before mark.
func (g *growing) freshCalls(mark int) ([]time.Duration, error) {
	g.long.mu.Lock()
	made := g.long.fresh
	g.long.mu.Unlock()
	if len(made) < g.fresh {
		return nil, fmt.Errorf("%d calls were made before %d, want at least %d", len(made), mark, g.fresh)
	}
	return made[len(made)-g.fresh:], nil
}

// fillChunk is how many records one write of fill saves.
const fillChunk = 1000

// fill gives a parked run the saved calls from..to-1 as copies of its call
// 0: the same record under another id and position, as if the run had made
// them. The run then waits, as it did before.
func fill(ctx context.Context, w *wfStore, run workflow.RunID, from, to int) error {
	be := w.store.Backend()
	snap, err := be.Snapshot(ctx, run)
	if err != nil {
		return err
	}
	var tmpl journal.Record
	for _, r := range snap.Records {
		if r.ID == longCall(0) {
			tmpl = r
		}
	}
	if tmpl.Status != journal.StatusDone || !json.Valid(tmpl.Output) || !strings.HasPrefix(tmpl.Key, longCall(0)) {
		return errors.New("the run's first call is not saved as expected")
	}
	lease, err := be.AcquireForOperator(ctx, run)
	if err != nil {
		return err
	}
	for from < to {
		n := min(fillChunk, to-from)
		recs := make([]journal.Record, n)
		for i := range recs {
			r := tmpl
			r.ID = longCall(from + i)
			r.Key = r.ID + strings.TrimPrefix(tmpl.Key, tmpl.ID)
			r.Seq = 0 // the store's to give
			recs[i] = r
		}
		if err := be.Put(ctx, run, lease, recs...); err != nil {
			return err
		}
		from += n
	}
	now, err := be.Now(ctx)
	if err != nil {
		return err
	}
	_, err = be.Settle(ctx, lease, journal.Settlement{Run: run, Now: now, Abandon: true})
	return err
}
