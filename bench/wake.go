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
	"time"
)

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
