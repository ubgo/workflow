//go:build !v02

package main

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// under calls fn from n frames below its caller.
//
//go:noinline
func under(n int, fn func() error) error {
	if n <= 1 {
		return fn()
	}
	err := under(n-1, fn)
	if err != nil { // work after the call, so no frame can be reused
		return fmt.Errorf("frame %d: %w", n, err)
	}
	return nil
}

// deepFlow runs calls saved calls, all from frames below its body, and says
// when it has.
func deepFlow(rec *recorder, calls, frames int, ended func()) workflow.Flow[msg, int] {
	return workflow.Define(flowCalls, func(ctx workflow.Ctx, m msg) (int, error) {
		err := under(frames, func() error {
			for i := range calls {
				if _, err := workflow.Run(ctx, "c"+strconv.Itoa(i), func(context.Context) (int, error) { return i, nil }); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
		rec.handle(m)
		ended()
		return 0, nil
	})
}

// scenarioGoroutines: the CPU time this process spends per saved call with
// engine.CheckGoroutines off and on, for each depth of -frames, beside the
// time of one journal write of the same runs. The check is work of the
// process alone, the same on every backend: -system memory shows it without
// the noise of a database driver, and postgres what it is beside a write.
func scenarioGoroutines(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	for _, frames := range p.frames {
		l0 := loadAverage()
		off, _, err := p.callCPU(ctx, pgs, frames, false)
		if err != nil {
			return res, fmt.Errorf("%d frames, check off: %w", frames, err)
		}
		on, write, err := p.callCPU(ctx, pgs, frames, true)
		if err != nil {
			return res, fmt.Errorf("%d frames, check on: %w", frames, err)
		}
		one, share := na(), na()
		if write > 0 {
			one, share = micros(write), num(100*float64(on-off)/float64(write), 1, " %")
		}
		res.rows = append(res.rows, []cell{count(p.runs), count(p.calls), count(frames), micros(off), micros(on), micros(on - off), one, share, loads(l0)})
	}
	return res, nil
}

// callCPU runs the flow p.runs times on storage of its own and returns the
// CPU time of this process per call, and the median journal write.
func (p params) callCPU(ctx context.Context, pgs *pgServer, frames int, check bool) (perCall, write time.Duration, err error) {
	var (
		be backend.Backend
		tb *timed
	)
	if p.system == "memory" {
		be = memory.New()
	} else {
		var w *wfStore
		w, err = p.open(ctx, pgs)
		defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
		if err != nil {
			return 0, 0, err
		}
		tb = &timed{Backend: w.store.Backend()}
		be = tb
	}
	var opts []engine.Option
	if check {
		opts = append(opts, engine.CheckGoroutines())
	}
	rec := newRecorder(p.runs)
	// At most a few runs per slot are open at once: what a long queue costs
	// is not what is measured, and the memory backend walks every open run.
	open := make(chan struct{}, 4*p.conc)
	fl := deepFlow(rec, p.calls, frames, func() { <-open })
	eng := newEngine(be, opts...)
	wk, err := startWorker(ctx, eng, p.conc, fl)
	if err != nil {
		return 0, 0, err
	}
	defer func() { err = errors.Join(err, wk.stop()) }()
	start := func(ctx context.Context, m msg) error {
		select {
		case open <- struct{}{}:
			return starter(fl, eng)(ctx, m)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := warmup(ctx, start, rec, p.warm, p.payload, p.timeout); err != nil {
		return 0, 0, fmt.Errorf("warm-up: %w", err)
	}
	runtime.GC() // what the run before left is not this one's
	before, err := ownCPU()
	if err != nil {
		return 0, 0, err
	}
	if _, err := throughput(ctx, start, rec, p.runs, p.producers, p.payload, p.timeout); err != nil {
		return 0, 0, err
	}
	after, err := ownCPU()
	if err != nil {
		return 0, 0, err
	}
	if tb != nil {
		tb.mu.Lock()
		write = middle(tb.puts)
		tb.mu.Unlock()
	}
	return (after - before) / time.Duration(p.runs*p.calls), write, nil
}
