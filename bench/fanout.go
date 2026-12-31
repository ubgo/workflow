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

const (
	flowParent = "bench-parent" // spawns children and waits for all of them
	flowChild  = "bench-child"
)

// children sees every child's body run.
type children struct {
	ran     []atomic.Int32 // by item
	running atomic.Int64
	open    chan struct{} // closed when all run, with -together
	once    sync.Once
}

func (s *fanout) run(ctx context.Context, e env) (res result, err error) {
	w, err := e.open(ctx, storeOpts{pool: s.pool, notify: e.system == "postgres"})
	if err != nil {
		return res, err
	}
	defer closeAfter(ctx, w, &err)
	slots := s.conc
	if s.together { // every child holds a slot until the last one runs
		slots = s.items/s.workers + 100
	}
	kids := &children{ran: make([]atomic.Int32, s.items), open: make(chan struct{})}
	var (
		parentPasses atomic.Int64
		endsMu       sync.Mutex
		ends         []string // how the parent's passes ended, in order
	)
	howEnded := func() string { // the first ten say why there are more
		endsMu.Lock()
		defer endsMu.Unlock()
		return strings.Join(ends[:min(len(ends), 10)], ", ")
	}
	child := workflow.Define(flowChild, func(ctx workflow.Ctx, i int) (int, error) {
		kids.ran[i].Add(1)
		if s.together {
			if kids.running.Add(1) >= int64(s.items) {
				kids.once.Do(func() { close(kids.open) })
			}
			select {
			case <-kids.open:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return i, nil
	})
	parent := workflow.Define(flowParent, func(ctx workflow.Ctx, n int) (int, error) {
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
	opts := []engine.Option{engine.Lease(s.lease),
		engine.Observe(func(o journal.Observed) {
			switch {
			case o.Flow != flowParent:
			case o.Left != "":
				endsMu.Lock()
				ends = append(ends, string(o.Left))
				endsMu.Unlock()
			case o.Status == journal.RunRunning:
				parentPasses.Add(1)
			}
		})}
	f, err := w.startFleet(ctx, s.workers, slots, opts, parent, child)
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
		return res, fmt.Errorf("the parent did not end after %s and %d passes (%s): %w", total.Round(time.Second), parentPasses.Load(), howEnded(), err)
	}
	snap, err := w.store.Backend().Snapshot(ctx, h.Ref().ID)
	if err != nil {
		return res, err
	}
	dones, size := 0, 0
	for _, r := range snap.Records {
		size += len(r.Output)
		if strings.HasPrefix(r.ID, "~group/") {
			dones++
		}
	}
	took, spawned := f.childSettles(h.Ref().ID)
	if len(took) == 0 {
		return res, errors.New("no child settled")
	}
	first, last := took[0].start, took[0].end
	var each []time.Duration
	for _, c := range took {
		each = append(each, c.took())
		if c.end.After(last) {
			last = c.end
		}
		if c.start.Before(first) {
			first = c.start
		}
	}
	slices.Sort(each)
	slowest := each[len(each)-1]
	together := "no"
	if s.together {
		together = "yes"
	}
	res = one(count(s.items), txt(together), count(s.workers), count(slots), txt(s.lease.String()), secs(total), secs(spawned.Sub(start)), num(float64(parentPasses.Load()), 0, ""),
		num(float64(len(took))/last.Sub(first).Seconds(), 0, ""), dur(percentile(each, 50)), dur(percentile(each, 99)), dur(slowest), num(float64(size), 0, ""), loads(l0))
	lost, again := 0, 0
	for i := range kids.ran {
		switch n := kids.ran[i].Load(); {
		case n == 0:
			lost++
		case n > 1:
			again++
		}
	}
	var bad []error
	fail := func(wrong bool, format string, a ...any) {
		if wrong {
			bad = append(bad, fmt.Errorf(format, a...))
		}
	}
	fail(lost > 0, "%d of %d children never ran", lost, s.items)
	fail(again > 0, "%d children ran more than once", again)
	fail(seen != s.items, "the parent saw %d of %d children done", seen, s.items)
	fail(dones != 1, "the parent's history holds %d ends of the group, want 1", dones)
	fail(slowest >= s.lease, "the slowest settle took %s, past the lease of %s", slowest, s.lease)
	fail(parentPasses.Load() > int64(s.maxPasses), "the parent took %d passes, more than %d; they ended: %s", parentPasses.Load(), s.maxPasses, howEnded())
	return res, errors.Join(bad...)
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
