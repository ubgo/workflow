//go:build !v02

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// flowWake parks on one signal, whose value is when it was sent.
const flowWake = "bench-wake"

var wakeSignal = workflow.NewSignal[int64]("wake")

func (w *wakes) observe(o journal.Observed) {
	if o.Status != journal.RunRunning || o.Left != "" {
		return
	}
	w.begins(string(o.Run))
}

// scenarioWake: p.parked runs wait for a signal; another process, this
// program started again, sends each its signal, one after another. The time
// is from just before Send there to the start of the pass that takes the
// signal here, before the pass reads its history. Both processes read the
// one clock of the machine.
func scenarioWake(ctx context.Context, p params, pgs *pgServer) (res result, err error) {
	w, err := openStore(ctx, p.system, pgs, storeOpts{sqliteDir: p.sqliteDir, quiet: p.wake == wakePoll, notify: p.wake == wakeNotify})
	defer func() { err = errors.Join(err, closeIf(ctx, w)) }()
	if err != nil {
		return res, err
	}
	seen := newWakes(p.parked)
	fl := workflow.Define(flowWake, func(ctx workflow.Ctx, _ msg) (int, error) {
		sent, err := workflow.Wait(ctx, "w", wakeSignal)
		if err != nil {
			return 0, err
		}
		seen.signalled(string(workflow.Info(ctx).Ref.ID), sent)
		return 0, nil
	}, workflow.Accepts(wakeSignal))
	const poll = time.Second // the engine's default
	eng := w.newEngine(engine.Observe(seen.observe), engine.Poll(poll))
	wk, err := startWorker(ctx, eng, p.conc, fl)
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, wk.stop()) }()
	var (
		mu  sync.Mutex
		ids []string
	)
	start := func(ctx context.Context, m msg) error {
		h, err := fl.Start(ctx, eng, m)
		if err != nil {
			return err
		}
		mu.Lock()
		ids = append(ids, string(h.Ref().ID))
		mu.Unlock()
		return nil
	}
	if _, err := enqueueAll(ctx, start, p.parked, p.producers, p.payload, kindWarm); err != nil {
		return res, fmt.Errorf("parked runs: %w", err)
	}
	if err := w.waitParked(ctx, flowWake, p.parked, p.timeout); err != nil {
		return res, err
	}
	heard := w.woken.Load()
	l0 := loadAverage()
	if err := p.sendFromAnother(ctx, w.dbName, w.dir, ids); err != nil {
		return res, err
	}
	return p.measureWakes(ctx, seen, l0, poll, func() bool { return w.woken.Load() > heard })
}

// sendMain is the sending process: it sends each run named on stdin the time
// just before its Send.
func sendMain(ctx context.Context, args []string, ids io.Reader) (err error) {
	var w wfStore
	fs := flag.NewFlagSet("bench sender", flag.ContinueOnError)
	fs.StringVar(&w.engine, "system", "", "")
	fs.StringVar(&w.dbName, "db", "", "")
	fs.StringVar(&w.dir, "dir", "", "")
	pgEnv := fs.String("pg-env", "", "")
	how := fs.String("wake", "", "")
	gap := fs.Duration("send-gap", 0, "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	w.pg = &pgServer{admin: os.Getenv(*pgEnv)}
	w.opts.quiet = *how == wakePoll
	if w.store, err = w.connect(); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, w.db().Close()) }() // the storage is the parent's to remove
	if _, err := w.store.Now(ctx); err != nil {               // the first connection is not part of the first signal's time
		return err
	}
	eng := w.newEngine(engineStartOnly()...)
	return sendEach(ctx, ids, *gap, func(ctx context.Context, id string, sent int64) error {
		return workflow.Send(ctx, eng, workflow.RunRef{Flow: flowWake, ID: workflow.RunID(id)}, wakeSignal, sent)
	})
}
