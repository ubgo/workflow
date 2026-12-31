package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// This file is what the scenarios of both programs share: the benchmark of
// this tree, and with the build tag v02 the one of the last v0.2 release
// (v02.go). What is timed, and how, is written here once.

// engineLog receives the engine's own log lines (warnings such as a failed
// admission) when -engine-log names a file; nil discards them.
var engineLog io.Writer

// dbCPU is the CPU time the Postgres server has used so far, an error on
// SQLite, which runs inside this process.
func (p params) dbCPU(ctx context.Context, pgs *pgServer) (time.Duration, error) {
	if p.system == "sqlite" {
		return 0, errors.New("no database server")
	}
	return pgs.cpu(ctx)
}

// measureInsert times p.jobs starts, after an untimed warm-up.
func (p params) measureInsert(ctx context.Context, enqueue enqueueFunc) (res result, err error) {
	if _, err := enqueueAll(ctx, enqueue, p.warm, p.producers, p.payload, kindWarm); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := loadAverage()
	d, err := enqueueAll(ctx, enqueue, p.jobs, p.producers, p.payload, kindTput)
	if err != nil {
		return res, err
	}
	return one(count(p.jobs), count(p.producers), secs(d), num(float64(p.jobs)/d.Seconds(), 0, ""), loads(l0)), nil
}

// measureE2E is the warm-up, the timed jobs and the pickup probes of a
// system whose worker runs; check reads the backlog left.
func (p params) measureE2E(ctx context.Context, pgs *pgServer, enqueue enqueueFunc, rec *recorder, seeded time.Duration, check func() (string, error)) (res result, err error) {
	if err := warmup(ctx, enqueue, rec, p.warm, p.payload, p.timeout); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := loadAverage()
	cpu0, dbErr := p.dbCPU(ctx, pgs)
	tp, err := throughput(ctx, enqueue, rec, p.jobs, p.producers, p.payload, p.timeout)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	dbCPU, cpuErr := p.dbCPU(ctx, pgs)
	dbErr = errors.Join(dbErr, cpuErr)
	dbCPU -= cpu0
	lat, err := latency(ctx, enqueue, rec, p.probes, p.payload, p.gap, p.span, p.timeout)
	if err != nil {
		return res, fmt.Errorf("latency: %w", err)
	}
	left, cerr := check()
	if n := rec.bad.Load(); n > 0 {
		return res, fmt.Errorf("%d jobs had an unknown phase", n)
	}
	perJob, busy := na(), na()
	if dbErr == nil {
		perJob = micros(dbCPU / time.Duration(p.jobs))
		busy = num(dbCPU.Seconds()/tp.Took.Seconds(), 2, "")
	}
	return one(count(p.backlog), count(p.jobs), count(p.producers), count(p.conc), num(tp.EnqueuePerS, 0, ""), num(tp.E2EPerS, 0, ""),
		dur(lat.P50), dur(lat.P95), dur(lat.P99), dur(lat.Max), perJob, busy, num(float64(tp.Dups), 0, ""), txt(left), secs(seeded), loads(l0)), cerr
}

// inside counts the jobs that run at one moment, over every worker.
type inside struct {
	max            int64
	now, most, bad atomic.Int64
}

// enter counts a job in and returns how it leaves.
func (c *inside) enter() (leave func()) {
	n := c.now.Add(1)
	for {
		m := c.most.Load()
		if n <= m || c.most.CompareAndSwap(m, n) {
			break
		}
	}
	if n > c.max {
		c.bad.Add(1)
	}
	return func() { c.now.Add(-1) }
}

// kindFull is a job of the second phase, which fills the key.
const kindFull = "full"

// capped is the job of the limits scenario.
type capped struct {
	p        params
	rec      *recorder
	in       inside
	fullOnce sync.Once
	full     chan struct{} // closed once the limit is reached in the second phase
	stayed   atomic.Int64
}

func newCapped(p params, rec *recorder) *capped {
	return &capped{p: p, rec: rec, in: inside{max: int64(p.limit)}, full: make(chan struct{})}
}

func (c *capped) run(ctx context.Context, m msg) error {
	defer c.in.enter()()
	if m.K != kindFull {
		time.Sleep(c.p.hold)
		c.rec.handle(m)
		return nil
	}
	if c.in.now.Load() >= c.in.max {
		c.fullOnce.Do(func() { close(c.full) })
	}
	select {
	case <-c.full:
		time.Sleep(c.p.fullHold)
	case <-time.After(c.p.timeout):
	case <-ctx.Done():
		return ctx.Err()
	}
	c.stayed.Add(1)
	return nil
}

// measureLimits runs both phases of the limits scenario.
func (p params) measureLimits(ctx context.Context, enqueue enqueueFunc, rec *recorder, job *capped) (res result, err error) {
	if err := warmup(ctx, enqueue, rec, p.warm, p.payload, p.timeout); err != nil {
		return res, fmt.Errorf("warm-up: %w", err)
	}
	l0 := loadAverage()
	tp, err := throughput(ctx, enqueue, rec, p.runs, p.producers, p.payload, p.timeout)
	if err != nil {
		return res, fmt.Errorf("throughput: %w", err)
	}
	if _, err := enqueueAll(ctx, enqueue, p.full, p.producers, p.payload, kindFull); err != nil {
		return res, fmt.Errorf("jobs that fill the key: %w", err)
	}
	var never error
	for deadline := time.Now().Add(p.timeout); job.stayed.Load() < int64(p.full); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) || ctx.Err() != nil {
			never = fmt.Errorf("%d of %d jobs that fill the key ended", job.stayed.Load(), p.full)
			break
		}
	}
	res = one(count(p.runs), count(p.limit), count(p.workers), count(p.conc), txt(p.hold.String()), num(tp.EnqueuePerS, 0, ""), num(tp.E2EPerS, 0, ""),
		num(float64(job.in.most.Load()), 0, ""), num(float64(job.in.bad.Load()), 0, ""), num(float64(tp.Dups), 0, ""), loads(l0))
	if n := job.in.bad.Load(); n > 0 {
		return res, fmt.Errorf("the limit was passed: %d jobs started with %d at once allowed, %d at the most", n, p.limit, job.in.most.Load())
	}
	if most := job.in.most.Load(); most < job.in.max {
		never = errors.Join(never, fmt.Errorf("the key never held more than %d of %d: the limit was not tried", most, job.in.max))
	}
	return res, never
}

// envSender, when set, makes the program the process that sends the signals.
const envSender = "BENCH_SENDER"

// wakeTarget is the target of design 13.6, with LISTEN/NOTIFY.
const wakeTarget = 100 * time.Millisecond

// What -wake takes.
const (
	wakeNotify = "notify"
	wakePoll   = "poll"
)

// wakes are the pass starts and what the bodies took.
type wakes struct {
	mu      sync.Mutex
	started map[string]time.Time // the latest pass of each run
	took    []time.Duration
	seen    map[string]bool
	twice   int
	want    int
	all     chan struct{}
}

// signalled is called by the body that took the signal: its pass is the
// latest one of its run.
func (w *wakes) signalled(run string, sent int64) {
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

func newWakes(want int) *wakes {
	return &wakes{started: map[string]time.Time{}, seen: map[string]bool{}, want: want, all: make(chan struct{})}
}

// begins notes that a pass of run starts now.
func (w *wakes) begins(run string) {
	now := time.Now()
	w.mu.Lock()
	w.started[run] = now
	w.mu.Unlock()
}

// measureWakes waits for every signal to be taken and is the row of their
// times. heard says whether a notification came since they were sent.
func (p params) measureWakes(ctx context.Context, seen *wakes, l0 float64, poll time.Duration, heard func() bool) (res result, err error) {
	select {
	case <-seen.all:
	case <-time.After(p.timeout):
		seen.mu.Lock()
		defer seen.mu.Unlock()
		return res, fmt.Errorf("%d of %d signals started a pass within %s", len(seen.took), p.parked, p.timeout)
	case <-ctx.Done():
		return res, ctx.Err()
	}
	if p.wake == wakeNotify && !heard() {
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
func (p params) sendFromAnother(ctx context.Context, dbName, dir string, ids []string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, exe, "-system", p.system, "-pg-env", p.pgEnv, "-db", dbName, "-dir", dir, "-wake", p.wake, "-send-gap", p.sendGap.String())
	cmd.Env = append(os.Environ(), envSender+"=1")
	cmd.Stdin = strings.NewReader(strings.Join(ids, "\n"))
	var said strings.Builder
	cmd.Stdout, cmd.Stderr = &said, &said
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("the sending process: %w: %s", err, strings.TrimSpace(said.String()))
	}
	return nil
}

// sendEach sends each run named in ids, one a line, the time just before
// its signal, with pauses around gap.
func sendEach(ctx context.Context, ids io.Reader, gap time.Duration, send func(ctx context.Context, id string, sent int64) error) error {
	const phases = 10 // pauses of 0.5 to 1.4 times the gap, so sends fall on every part of a poll
	lines := bufio.NewScanner(ids)
	for i := 0; lines.Scan(); i++ {
		time.Sleep(gap/2 + gap*time.Duration(i*7%phases)/phases)
		if err := send(ctx, lines.Text(), time.Now().UnixNano()); err != nil {
			return fmt.Errorf("signal %d: %w", i, err)
		}
	}
	return lines.Err()
}

type closer interface{ close(context.Context) error }

// closeIf closes c when it was opened far enough to need it.
func closeIf[C closer](ctx context.Context, c C) error {
	var zero C
	if any(c) == any(zero) {
		return nil
	}
	return c.close(context.WithoutCancel(ctx))
}
