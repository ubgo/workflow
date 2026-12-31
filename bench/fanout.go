//go:build !v02

package main

import (
	"context"
	"errors"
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

// scenarioFanout: one run spawns p.items children and waits for them all.
// Checked, and the run fails otherwise: every child ran, once; the parent
// saw every child done, in one Done; no settle took longer than its lease;
// and the parent took at most p.maxPasses passes.
func scenarioFanout(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	w, err := openStore(ctx, p.system, pgs, storeOpts{sqliteDir: p.sqliteDir, pool: p.pool, notify: p.system == "postgres"})
	defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
	if err != nil {
		return res, err
	}
	slots := p.conc
	if p.together { // every child holds a slot until the last one runs
		slots = p.items/p.workers + 100
	}
	kids := &children{ran: make([]atomic.Int32, p.items), open: make(chan struct{})}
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
		if p.together {
			if kids.running.Add(1) >= int64(p.items) {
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
	opts := []engine.Option{engine.Lease(p.lease),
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
	f, err := w.startFleet(ctx, p.workers, slots, opts, parent, child)
	defer func() { err = errors.Join(err, f.stop()) }()
	if err != nil {
		return res, err
	}
	l0 := loadAverage()
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	start := time.Now()
	h, err := parent.Start(ctx, f.engs[0], p.items)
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
	for _, s := range took {
		each = append(each, s.took())
		if s.end.After(last) {
			last = s.end
		}
		if s.start.Before(first) {
			first = s.start
		}
	}
	slices.Sort(each)
	slowest := each[len(each)-1]
	together := "no"
	if p.together {
		together = "yes"
	}
	res = one(count(p.items), txt(together), count(p.workers), count(slots), txt(p.lease.String()), secs(total), secs(spawned.Sub(start)), num(float64(parentPasses.Load()), 0, ""),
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
	fail(lost > 0, "%d of %d children never ran", lost, p.items)
	fail(again > 0, "%d children ran more than once", again)
	fail(seen != p.items, "the parent saw %d of %d children done", seen, p.items)
	fail(dones != 1, "the parent's history holds %d ends of the group, want 1", dones)
	fail(slowest >= p.lease, "the slowest settle took %s, past the lease of %s", slowest, p.lease)
	fail(parentPasses.Load() > int64(p.maxPasses), "the parent took %d passes, more than %d; they ended: %s", parentPasses.Load(), p.maxPasses, howEnded())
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
