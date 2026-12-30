package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// What -wake takes.
const (
	wakeNotify = "notify"
	wakePoll   = "poll"
)

// flowWake parks on one signal, whose value is when it was sent.
const flowWake = "bench-wake"

var wakeSignal = workflow.NewSignal[int64]("wake")

// envSender, when set, makes the program the process that sends the signals.
const envSender = "BENCH_SENDER"

// wakeTarget is the target of design 13.6, with LISTEN/NOTIFY.
const wakeTarget = 100 * time.Millisecond

// wakes are the pass starts and what the bodies took.
type wakes struct {
	mu      sync.Mutex
	started map[workflow.RunID]time.Time // the latest pass of each run
	took    []time.Duration
	seen    map[workflow.RunID]bool
	twice   int
	want    int
	all     chan struct{}
}

func (w *wakes) observe(o journal.Observed) {
	if o.Status != journal.RunRunning || o.Left != "" {
		return
	}
	now := time.Now()
	w.mu.Lock()
	w.started[o.Run] = now
	w.mu.Unlock()
}

// signalled is called by the body that took the signal: its pass is the
// latest one of its run.
func (w *wakes) signalled(run workflow.RunID, sent int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.seen[run] {
		w.twice++
		return
	}
	w.seen[run] = true
	w.took = append(w.took, w.started[run].Sub(time.Unix(0, sent)))
	if len(w.took) == w.want {
		close(w.all)
	}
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
	seen := &wakes{started: map[workflow.RunID]time.Time{}, seen: map[workflow.RunID]bool{}, want: p.parked, all: make(chan struct{})}
	fl := workflow.Define(flowWake, func(ctx workflow.Ctx, _ msg) (int, error) {
		sent, err := workflow.Wait(ctx, "w", wakeSignal)
		if err != nil {
			return 0, err
		}
		seen.signalled(workflow.Info(ctx).Ref.ID, sent)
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
	l0 := load()
	if err := w.sendFromAnother(ctx, p, ids); err != nil {
		return res, err
	}
	select {
	case <-seen.all:
	case <-time.After(p.timeout):
		seen.mu.Lock()
		defer seen.mu.Unlock()
		return res, fmt.Errorf("%d of %d signals started a pass within %s", len(seen.took), p.parked, p.timeout)
	case <-ctx.Done():
		return res, ctx.Err()
	}
	if p.wake == wakeNotify && w.woken.Load() == heard {
		return res, errors.New("no notification was heard: the worker polled")
	}
	seen.mu.Lock()
	defer seen.mu.Unlock()
	if seen.twice > 0 {
		return res, fmt.Errorf("%d signals were taken by two passes", seen.twice)
	}
	took := seen.took
	slices.Sort(took)
	quick, _ := slices.BinarySearch(took, wakeTarget)
	by := map[string]string{wakeNotify: "LISTEN/NOTIFY", wakePoll: "polling only"}[p.wake]
	return one(txt(by), count(p.parked), txt(poll.String()), txt(p.sendGap.String()), dur(percentile(took, 50)), dur(percentile(took, 95)), dur(percentile(took, 99)),
		dur(took[len(took)-1]), num(100*float64(quick)/float64(len(took)), 1, " %"), loads(l0)), nil
}

// sendFromAnother runs this program again as the sender and waits for it to
// end. The ids go through its stdin, and the DSN through the environment.
func (w *wfStore) sendFromAnother(ctx context.Context, p params, ids []string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, exe, "-system", w.engine, "-pg-env", p.pgEnv, "-db", w.dbName, "-dir", w.dir, "-wake", p.wake, "-send-gap", p.sendGap.String())
	cmd.Env = append(os.Environ(), envSender+"=1")
	cmd.Stdin = strings.NewReader(strings.Join(ids, "\n"))
	var said strings.Builder
	cmd.Stdout, cmd.Stderr = &said, &said
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("the sending process: %w: %s", err, strings.TrimSpace(said.String()))
	}
	return nil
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
	const phases = 10 // pauses of 0.5 to 1.4 times the gap, so sends fall on every part of a poll
	lines := bufio.NewScanner(ids)
	for i := 0; lines.Scan(); i++ {
		time.Sleep(*gap/2 + *gap*time.Duration(i*7%phases)/phases)
		if err := workflow.Send(ctx, eng, workflow.RunRef{Flow: flowWake, ID: workflow.RunID(lines.Text())}, wakeSignal, time.Now().UnixNano()); err != nil {
			return fmt.Errorf("signal %d: %w", i, err)
		}
	}
	return lines.Err()
}
