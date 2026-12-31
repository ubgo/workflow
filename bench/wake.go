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
)

// wake is the time from a signal, sent by another process, to the start of the
// pass that takes it. Every run waits for one signal; the other process, this
// program started again, sends them one after another. Both processes read the
// one clock of the machine.
type wake struct {
	common
	how     string // notify or poll
	parked  int
	sendGap time.Duration
}

func (s *wake) flags(fs *flag.FlagSet) {
	s.common.flags(fs)
	fs.StringVar(&s.how, "wake", wakeNotify, "notify (LISTEN/NOTIFY, Postgres only) or poll")
	fs.IntVar(&s.parked, "parked", 1000, "parked runs, each sent one signal")
	fs.DurationVar(&s.sendGap, "send-gap", 50*time.Millisecond, "average pause between two signals")
}

func (s *wake) check(e env) error {
	switch {
	case s.how != wakeNotify && s.how != wakePoll:
		return fmt.Errorf("unknown -wake %q", s.how)
	case s.how == wakeNotify && e.system == "sqlite":
		return errors.New("SQLite sends no notifications: use -wake poll")
	}
	return errors.Join(s.common.check(), atLeast(1, "parked", s.parked))
}

var wakeCols = []string{
	"woken by", "parked runs", "poll", "send gap", "p50", "p95", "p99", "max",
	"under 100 ms", "load start / end",
}

// envSender, when set, makes the program the process that sends the signals.
const envSender = "BENCH_SENDER"

// wakeTarget is what a wake may take with LISTEN/NOTIFY. The table tells how
// many were under it.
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

// measure waits for every signal to be taken and is the row of their
// times. heard says whether a notification came since they were sent.
func (s *wake) measure(ctx context.Context, seen *wakes, l0 float64, poll time.Duration, heard func() bool) (res result, err error) {
	select {
	case <-seen.all:
	case <-time.After(s.timeout):
		seen.mu.Lock()
		defer seen.mu.Unlock()
		return res, fmt.Errorf("%d of %d signals started a pass within %s", len(seen.took), s.parked, s.timeout)
	case <-ctx.Done():
		return res, ctx.Err()
	}
	if s.how == wakeNotify && !heard() {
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
	by := map[string]string{wakeNotify: "LISTEN/NOTIFY", wakePoll: "polling only"}[s.how]
	return one(
		txt(by),
		count(s.parked),
		txt(poll.String()),
		txt(s.sendGap.String()),
		dur(percentile(took, 50)),
		dur(percentile(took, 95)),
		dur(percentile(took, 99)),
		dur(took[len(took)-1]),
		num(100*float64(quick)/float64(len(took)), 1, " %"),
		loads(l0),
	), nil
}

// sendFromAnother runs this program again as the sender and waits for it to
// end. The ids go through its stdin, and the DSN through the environment.
func (s *wake) sendFromAnother(ctx context.Context, e env, dbName, dir string, ids []string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, exe,
		"-system", e.system,
		"-pg-env", e.pgEnv,
		"-db", dbName,
		"-dir", dir,
		"-wake", s.how,
		"-send-gap", s.sendGap.String(),
	)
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
