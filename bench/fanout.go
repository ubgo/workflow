//go:build !v02

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// fanout is one run that spawns children and waits for them all. Checked, and
// the run fails otherwise: every child ran, once; the parent saw every child
// done, in one Done; no settle took longer than its lease; and the parent took
// at most -max-passes passes.
type fanout struct {
	common
	fleetSize
	items     int
	together  bool
	lease     time.Duration
	maxPasses int
}

func (s *fanout) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	s.fleetSize.flags(fs)
	fs.IntVar(&s.items, "items", 1000, "children of the one Spawn")
	fs.BoolVar(&s.together, "together", false, "every child waits until all run, then all end at once (the workers get the slots for it)")
	fs.DurationVar(&s.lease, "lease", 30*time.Second, "the engines' lease")
	fs.IntVar(&s.maxPasses, "max-passes", 3, "fail when the parent takes more passes")
}

func (s *fanout) check(env) error {
	return errors.Join(s.common.check(), s.fleetSize.check(), atLeast(1, "items", s.items), atLeast(1, "max-passes", s.maxPasses))
}

var fanoutCols = []string{
	"children", "end together", "workers", "slots per worker", "lease", "total time",
	"start of the children", "parent passes", "settles/s", "settle p50", "settle p99",
	"slowest settle", "bytes of the parent's history", "load start / end",
}

const (
	flowParent = "bench-parent" // spawns children and waits for all of them
	flowChild  = "bench-child"
)

// family is what the bodies and the workers tell of the one parent and its
// children.
type family struct {
	together bool
	ran      []atomic.Int32 // how often each child's body ran, by item
	running  atomic.Int64
	once     sync.Once
	open     chan struct{} // closed when all children run, with -together

	passes atomic.Int64 // of the parent
	mu     sync.Mutex
	ends   []string // how the parent's passes ended, in order
}

func newFamily(items int, together bool) *family {
	return &family{
		together: together,
		ran:      make([]atomic.Int32, items),
		open:     make(chan struct{}),
	}
}

func (f *family) observe(o journal.Observed) {
	switch {
	case o.Flow != flowParent:
	case o.Left != "":
		f.mu.Lock()
		f.ends = append(f.ends, string(o.Left))
		f.mu.Unlock()
	case o.Status == journal.RunRunning:
		f.passes.Add(1)
	}
}

// howEnded names the ends of the parent's first ten passes. They say why
// there were more.
func (f *family) howEnded() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.ends[:min(len(f.ends), 10)], ", ")
}

// counts are the children that never ran and those that ran more than once.
func (f *family) counts() (lost, again int) {
	for i := range f.ran {
		switch n := f.ran[i].Load(); {
		case n == 0:
			lost++
		case n > 1:
			again++
		}
	}
	return lost, again
}

func (f *family) childFlow() workflow.Flow[int, int] {
	return workflow.Define(flowChild, func(ctx workflow.Ctx, i int) (int, error) {
		f.ran[i].Add(1)
		if f.together {
			if f.running.Add(1) >= int64(len(f.ran)) {
				f.once.Do(func() { close(f.open) })
			}
			select {
			case <-f.open:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return i, nil
	})
}

// parentFlow spawns n children, waits for all and returns how many it saw
// done.
func parentFlow(child workflow.Flow[int, int]) workflow.Flow[int, int] {
	return workflow.Define(flowParent, func(ctx workflow.Ctx, n int) (int, error) {
		items := make([]int, n)
		for i := range items {
			items[i] = i
		}
		g, err := workflow.Spawn(ctx, "kids", child, items, workflow.CountsOnly())
		if err != nil {
			return 0, err
		}
		all, err := workflow.Wait(ctx, "all", g.Done())
		if err != nil {
			return 0, err
		}
		done := map[workflow.RunID]bool{}
		for _, c := range all.Children {
			if c.Status == workflow.StatusDone {
				done[c.Ref.ID] = true
			}
		}
		return len(done), nil
	})
}

// slots are those of each worker. With -together every child holds a slot
// until the last one runs, so there must be one for each.
func (s *fanout) slots() int {
	if s.together {
		return s.items/s.workers + 100
	}
	return s.conc
}

func (s *fanout) run(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{pool: s.pool, notify: e.system == "postgres"})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	fam := newFamily(s.items, s.together)
	child := fam.childFlow()
	parent := parentFlow(child)
	opts := []engine.Option{engine.Lease(s.lease), engine.Observe(fam.observe)}
	f, err := w.startFleet(ctx, s.workers, s.slots(), opts, parent, child)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, f.stop()) }()
	l0 := loadAverage()
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	start := time.Now()
	h, err := parent.Start(ctx, f.engs[0], s.items)
	if err != nil {
		return res, err
	}
	seen, err := h.Result(ctx)
	total := time.Since(start)
	if err != nil {
		return res, fmt.Errorf("the parent did not end after %s and %d passes (%s): %w",
			total.Round(time.Second), fam.passes.Load(), fam.howEnded(), err)
	}
	saved, err := w.groupRecords(ctx, h.Ref().ID)
	if err != nil {
		return res, err
	}
	took, spawned := f.childSettles(h.Ref().ID)
	if len(took) == 0 {
		return res, errors.New("no child settled")
	}
	each, perSecond := settleTimes(took)
	slowest := each[len(each)-1]
	together := "no"
	if s.together {
		together = "yes"
	}
	res = one(
		count(s.items),
		txt(together),
		count(s.workers),
		count(s.slots()),
		txt(s.lease.String()),
		secs(total),
		secs(spawned.Sub(start)),
		num(float64(fam.passes.Load()), 0, ""),
		num(perSecond, 0, ""),
		dur(percentile(each, 50)),
		dur(percentile(each, 99)),
		dur(slowest),
		num(float64(saved.size), 0, ""),
		loads(l0),
	)
	return res, s.faults(fam, seen, saved.ends, slowest)
}

// faults is an error for each thing that went wrong. seen is how many
// children the parent saw done, ends how many ends of the group it saved.
func (s *fanout) faults(fam *family, seen, ends int, slowest time.Duration) error {
	var bad []error
	fail := func(wrong bool, format string, a ...any) {
		if wrong {
			bad = append(bad, fmt.Errorf(format, a...))
		}
	}
	lost, again := fam.counts()
	passes := fam.passes.Load()
	fail(lost > 0, "%d of %d children never ran", lost, s.items)
	fail(again > 0, "%d children ran more than once", again)
	fail(seen != s.items, "the parent saw %d of %d children done", seen, s.items)
	fail(ends != 1, "the parent's history holds %d ends of the group, want 1", ends)
	fail(slowest >= s.lease, "the slowest settle took %s, past the lease of %s", slowest, s.lease)
	fail(passes > int64(s.maxPasses), "the parent took %d passes, more than %d; they ended: %s", passes, s.maxPasses, fam.howEnded())
	return errors.Join(bad...)
}

// groupSaved is what the parent's history holds.
type groupSaved struct {
	ends int // records of an end of its group
	size int // bytes of all outputs
}

func (w *wfStore) groupRecords(ctx context.Context, parent workflow.RunID) (groupSaved, error) {
	var g groupSaved
	snap, err := w.store.Backend().Snapshot(ctx, parent)
	if err != nil {
		return g, err
	}
	for _, r := range snap.Records {
		g.size += len(r.Output)
		if strings.HasPrefix(r.ID, "~group/") {
			g.ends++
		}
	}
	return g, nil
}

// settleTimes are how long each settle took, sorted, and how many there were
// a second from the start of the first to the end of the last.
func settleTimes(settles []span) (each []time.Duration, perSecond float64) {
	first, last := settles[0].start, settles[0].end
	for _, s := range settles {
		each = append(each, s.took())
		if s.end.After(last) {
			last = s.end
		}
		if s.start.Before(first) {
			first = s.start
		}
	}
	slices.Sort(each)
	return each, float64(len(settles)) / last.Sub(first).Seconds()
}

// childSettles are the settles of every run but the parent's, and when the
// parent's first pass ended.
func (f *fleet) childSettles(parent workflow.RunID) (kids []span, first time.Time) {
	for _, b := range f.backs {
		b.mu.Lock()
		for _, s := range b.settles {
			switch {
			case s.run != parent:
				kids = append(kids, s)
			case first.IsZero() || s.end.Before(first):
				first = s.end
			}
		}
		b.mu.Unlock()
	}
	return kids, first
}
