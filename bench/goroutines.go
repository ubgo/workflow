//go:build !v02

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"runtime"
	"strconv"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// goroutines is the CPU time this process spends per saved call with
// engine.CheckGoroutines off and on, for each depth of -frames, beside the
// time of one journal write of the same runs. The check is work of the
// process alone, the same on every backend: -system memory shows it without
// the noise of a database driver, and postgres what it is beside a write.
type goroutines struct {
	common
	runs   int
	calls  int
	frames ints
}

func (s *goroutines) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	runsFlag(fs, &s.runs)
	callsFlag(fs, &s.calls)
	s.frames = ints{10, 200}
	fs.Var(&s.frames, "frames", "stack frames between the body and its calls")
}

func (s *goroutines) check(env) error {
	return errors.Join(s.common.check(), atLeast(1, "runs", s.runs), atLeast(1, "calls", s.calls))
}

var goroutinesCols = []string{
	"runs", "calls per run", "frames", "CPU per call, check off", "check on", "the check",
	"one journal write", "the check against the write", "load start / end",
}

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

func (s *goroutines) run(ctx context.Context, e env) (res result, err error) {
	for _, frames := range s.frames {
		l0 := loadAverage()
		off, _, err := s.callCPU(ctx, e, frames, false)
		if err != nil {
			return res, fmt.Errorf("%d frames, check off: %w", frames, err)
		}
		on, write, err := s.callCPU(ctx, e, frames, true)
		if err != nil {
			return res, fmt.Errorf("%d frames, check on: %w", frames, err)
		}
		one, share := na(), na()
		if write > 0 {
			one, share = micros(write), num(100*float64(on-off)/float64(write), 1, " %")
		}
		res.rows = append(res.rows, []cell{
			count(s.runs),
			count(s.calls),
			count(frames),
			micros(off),
			micros(on),
			micros(on - off),
			one,
			share,
			loads(l0),
		})
	}
	return res, nil
}

// callCPU runs the flow -runs times on storage of its own and returns the
// CPU time of this process per call, and the median journal write.
func (s *goroutines) callCPU(ctx context.Context, e env, frames int, check bool) (perCall, write time.Duration, err error) {
	var (
		be backend.Backend
		tb *timed
	)
	if e.system == "memory" {
		be = memory.New()
	} else {
		w, openErr := e.open(ctx, storeOpts{}) // not err: the one that is returned takes the error of the close
		if openErr != nil {
			return 0, 0, openErr
		}
		defer closeAfter(ctx, w, &err)
		tb = &timed{Backend: w.store.Backend()}
		be = tb
	}
	var opts []engine.Option
	if check {
		opts = append(opts, engine.CheckGoroutines())
	}
	rec := newRecorder(s.runs)
	// At most a few runs per slot are open at once: what a long queue costs
	// is not what is measured, and the memory backend walks every open run.
	open := make(chan struct{}, 4*s.conc)
	fl := deepFlow(rec, s.calls, frames, func() { <-open })
	eng := newEngine(be, opts...)
	wk, err := startWorker(ctx, eng, s.conc, fl)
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
	l := s.load(start, rec)
	if err := l.warmup(ctx); err != nil {
		return 0, 0, err
	}
	runtime.GC() // what the run before left is not this one's
	before, err := ownCPU()
	if err != nil {
		return 0, 0, err
	}
	if _, err := l.throughput(ctx, s.runs); err != nil {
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
	return (after - before) / time.Duration(s.runs*s.calls), write, nil
}
