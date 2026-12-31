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
	parked := func(what string) (passEnd, error) {
		select {
		case e := <-l.ends:
			if e.left != journal.PassSettled || e.status != journal.RunWaiting {
				return e, fmt.Errorf("%s: the pass ended %s, the run %s: %w", what, e.left, e.status, errors.Join(errors.New("not parked"), e.err))
			}
			return e, nil
		case <-time.After(s.timeout):
			return passEnd{}, fmt.Errorf("%s: no pass ended within %s", what, s.timeout)
		case <-ctx.Done():
			return passEnd{}, ctx.Err()
		}
	}
	h, err := fl.Start(ctx, eng, msg{K: kindTput})
	if err != nil {
		return res, err
	}
	run := h.Ref()
	if _, err := parked("the first call"); err != nil {
		return res, err
	}
	saved := 1
	for _, mark := range s.marks {
		l0 := loadAverage()
		if to := mark - s.fresh; s.grow == growFill && to > saved {
			if err := fill(ctx, w, run.ID, saved, to); err != nil {
				return res, fmt.Errorf("fill to %d calls: %w", to, err)
			}
		}
		l.mu.Lock()
		l.fresh = nil
		l.mu.Unlock()
		if err := workflow.Send(ctx, eng, run, goSignal, 1); err != nil {
			return res, err
		}
		if _, err := parked(fmt.Sprintf("growing to %d calls", mark)); err != nil {
			return res, err
		}
		saved = mark
		var (
			reads, replays, passes []time.Duration
			records                int
			bytes                  int64
		)
		for k := range s.passes {
			l.mu.Lock()
			l.target, l.reached = passWait(mark, k), time.Time{}
			l.mu.Unlock()
			b.fromPostgres(&w.read)
			if err := workflow.Send(ctx, eng, run, goSignal, 1); err != nil {
				return res, err
			}
			e, err := parked(fmt.Sprintf("a pass at %d calls", mark))
			if err != nil {
				return res, err
			}
			read, ok := b.lastRead()
			l.mu.Lock()
			reached := l.reached
			l.mu.Unlock()
			if !ok || read.start.Before(e.start) || reached.Before(read.end) {
				return res, fmt.Errorf("a pass at %d calls did not read the history and come to its wait", mark)
			}
			reads, replays, passes = append(reads, read.took()), append(replays, reached.Sub(read.end)), append(passes, e.end.Sub(e.start))
			records, bytes = read.records, read.bytes
		}
		if w.engine == "sqlite" { // no connection to count on: what is stored of the records
			n, err := w.count(ctx, "SELECT coalesce(sum(length(data)), 0) FROM "+prefix+"records WHERE run = "+w.mark(1), string(run.ID))
			if err != nil {
				return res, err
			}
			bytes = int64(n)
		}
		if records < mark {
			return res, fmt.Errorf("a pass at %d calls read %d records", mark, records)
		}
		l.mu.Lock()
		fresh := l.fresh
		l.mu.Unlock()
		if len(fresh) < s.fresh {
			return res, fmt.Errorf("%d calls were made before %d, want at least %d", len(fresh), mark, s.fresh)
		}
		fresh = fresh[len(fresh)-s.fresh:]
		res.rows = append(res.rows, []cell{txt(strconv.Itoa(s.output) + " B"), count(mark), count(records), dur(middle(reads)), num(float64(bytes)/1e6, 2, " MB"),
			dur(middle(replays)), dur(middle(passes)), dur(middle(fresh)), loads(l0)})
	}
	return res, nil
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
