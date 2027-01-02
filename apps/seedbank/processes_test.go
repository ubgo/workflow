package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
)

const (
	serveDir   = "SEED_TEST_DIR"
	serveKeys  = "SEED_TEST_KEYS"
	serveName  = "SEED_TEST_NAME"  // the file that says: the workers are about to run
	serveHangs = "SEED_TEST_HANGS" // after the bank did a request of this kind, this process gets no answer
)

// aheadClock is the real clock and the days that a file adds to it, so that several processes
// jump together. A lease has its real length. Jump only while nothing is at work.
type aheadClock struct {
	clock.Real
	file string
}

func (c aheadClock) Now() time.Time {
	b, err := os.ReadFile(c.file)
	if errors.Is(err, os.ErrNotExist) {
		return time.Now()
	}
	n, perr := strconv.ParseInt(string(b), 10, 64)
	if err := errors.Join(err, perr); err != nil {
		panic(err)
	}
	return time.Now().Add(time.Duration(n))
}

func (c aheadClock) jump(d time.Duration) error {
	to := time.Until(c.Now()) + d
	if err := os.WriteFile(c.file+".new", []byte(strconv.FormatInt(int64(to), 10)), 0o600); err != nil {
		return err
	}
	return os.Rename(c.file+".new", c.file)
}

func aheadConfig(dir string, k Keys) Config {
	return Config{Dir: dir, Keys: k, Clock: aheadClock{file: filepath.Join(dir, "ahead")}, Places: 5,
		Log: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))}
}

// TestServe is the program that TestProcesses runs: the workers of a seed bank.
func TestServe(t *testing.T) {
	dir := os.Getenv(serveDir)
	if dir == "" {
		t.Skip("only as a process of its own")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	b, err := hex.DecodeString(os.Getenv(serveKeys))
	must(err)
	a, err := openApp(ctx, aheadConfig(dir, Keys{b[:32], b[32:64], b[64:]}))
	must(err)
	if hangs := os.Getenv(serveHangs); hangs != "" {
		a.bank.done = func(kind string) {
			if kind == hangs {
				_ = os.WriteFile(filepath.Join(dir, "hangs-"+kind), nil, 0o600)
				select {}
			}
		}
	}
	workers, err := a.workers()
	must(err)
	ended := make(chan error, len(workers))
	for _, w := range workers {
		go func() { ended <- w.Start(context.WithoutCancel(ctx)) }()
	}
	must(os.WriteFile(filepath.Join(dir, os.Getenv(serveName)), nil, 0o600))
	<-ctx.Done()
	limit, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	for _, w := range workers {
		if err := w.Drain(limit); err != nil {
			t.Error(err)
		}
	}
	for range workers {
		if err := <-ended; err != nil {
			t.Error(err)
		}
	}
	must(a.close())
}

// Twelve buyers pay, and each gets a part of the harvest. The process that runs is killed after
// the bank paid one out and before it heard so. Then the weight is corrected downwards, and the
// next process is killed after the bank took a part of that back. Two go on together on the same
// files. Each buyer pays once, is paid once, and gives the difference back once.
func TestProcesses(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	dir, keys := t.TempDir(), newKeys()
	cfg := aheadConfig(dir, keys)
	a, err := openApp(ctx, cfg, engine.StartOnly())
	must(err)
	defer func() {
		if err := a.close(); err != nil {
			t.Error(err)
		}
	}()
	until := func(what string, yes func() bool) {
		t.Helper()
		for !yes() {
			select {
			case <-time.After(50 * time.Millisecond):
			case <-ctx.Done():
				t.Fatalf("%s: %v", what, context.Cause(ctx))
			}
		}
	}
	isThere := func(file string) func() bool {
		return func() bool { _, err := os.Stat(filepath.Join(dir, file)); return err == nil }
	}
	start := func(name, hangs string) *exec.Cmd {
		t.Helper()
		p := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestServe$")
		secret := append(append(append([]byte{}, keys.Seal...), keys.Hash...), keys.Column...)
		p.Env = append(os.Environ(), serveDir+"="+dir, serveKeys+"="+hex.EncodeToString(secret), serveName+"="+name, serveHangs+"="+hangs)
		p.Stdout, p.Stderr = os.Stderr, os.Stderr
		must(p.Start())
		t.Cleanup(func() { _ = p.Process.Kill(); _ = p.Wait() })
		until(name+" has its workers", isThere(name))
		return p
	}
	kill := func(p *exec.Cmd) {
		t.Helper()
		must(p.Process.Kill())
		_ = p.Wait()
	}

	const buyers = 12
	run, _, err := a.openSale(ctx, Sale{Name: "beans", Shares: buyers, Cents: 1000})
	must(err)
	for i := range buyers {
		id := fmt.Sprint("b", i)
		must(a.joinSale(ctx, "beans", "req-"+id, Buyer{ID: id, Name: "Jane Roe", Account: "DE-" + id}))
	}
	moves := func(kind string) (n int) {
		t.Helper()
		all, err := a.bank.Moves(ctx, string(run))
		must(err)
		for _, m := range all {
			if m.Kind == kind {
				n++
			}
		}
		return n
	}
	// quiet is true when every run waits for a time or a signal: only then may the clock jump.
	quiet := func() bool {
		t.Helper()
		rows, err := a.runsOf(ctx, "", nil, workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting)
		must(err)
		for _, r := range rows {
			if r.Status != workflow.StatusWaiting || !r.DueAt.IsZero() && r.DueAt.Before(a.clk.Now().Add(time.Hour)) {
				return false
			}
		}
		return true
	}

	first := start("first", "pay")
	until("all have paid", func() bool { return moves("take") == buyers && quiet() })
	must(a.cfg.Clock.(aheadClock).jump(sellFor + time.Hour))
	must(a.weigh(ctx, "beans", "w1", Weight{Kilos: 120, CentsPerKilo: 100}))
	until("the first process hangs", isThere("hangs-pay"))
	kill(first)

	second := start("second", "take")
	until("all are paid", func() bool { return moves("pay") == buyers && quiet() })
	must(a.weigh(ctx, "beans", "w2", Weight{Kilos: 84, CentsPerKilo: 100}))
	until("the second process hangs", isThere("hangs-take"))
	third, fourth := start("third", ""), start("fourth", "")
	kill(second)
	until("all gave the difference back", func() bool { return moves("take") == 2*buyers && quiet() })
	must(a.cfg.Clock.(aheadClock).jump(correctFor + time.Hour))

	ref := workflow.RunRef{ID: run}
	until("the sale is over", func() bool {
		row, err := a.eng.Get(ctx, ref)
		must(err)
		return row.Status.Ended() || row.Status == workflow.StatusFailed || row.Status == workflow.StatusChanged
	})
	res, err := a.sale.Attach(a.eng, ref).Result(ctx)
	if err != nil || res.State != "shared out" || res.Paid != buyers || len(res.ByHand) != 0 {
		t.Errorf("the sale: %+v, %v", res, err)
	}
	for _, p := range []*exec.Cmd{third, fourth} {
		must(p.Process.Signal(syscall.SIGTERM))
		if err := p.Wait(); err != nil {
			t.Errorf("a process did not end well: %v", err)
		}
	}
	all, err := a.bank.Moves(ctx, string(run))
	must(err)
	got := map[string]int{}
	for _, m := range all {
		got[fmt.Sprintf("%s %s %d", m.Party, m.Kind, m.Cents)]++
	}
	for i := range buyers {
		for _, line := range []string{"take 1000", "pay 1000", "take 300"} {
			if key := fmt.Sprintf("b%d %s", i, line); got[key] != 1 {
				t.Errorf("%s: %d times, want once", key, got[key])
			}
		}
	}
	if len(all) != 3*buyers {
		t.Errorf("the bank has %d lines, want %d: %v", len(all), 3*buyers, got)
	}
	rows, err := a.runsOf(ctx, "", nil, workflow.StatusFailed, workflow.StatusChanged)
	must(err)
	if len(rows) != 0 {
		t.Errorf("%d runs need a person: %+v", len(rows), rows)
	}
}

// Two programs on one file ask for the lab at the same time and without a pause, for five
// minutes. In no minute are there more than 30 calls, and the room is used.
func TestTwoProgramsShareThe30CallsAMinute(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	clk := clock.NewFake(time.Date(2030, 1, 10, 9, 0, 0, 0, time.UTC))
	dir, keys := t.TempDir(), newKeys()
	var apps []*App
	for range 2 {
		a, err := openApp(ctx, Config{Dir: dir, Keys: keys, Clock: clk, Places: 5, Log: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := a.close(); err != nil {
				t.Error(err)
			}
		}()
		apps = append(apps, a)
	}
	var calls []time.Time
	const seconds, askers = 300, 4
	for range seconds {
		var mu sync.Mutex
		var all sync.WaitGroup
		for _, a := range apps {
			for range askers {
				all.Add(1)
				go func() {
					defer all.Done()
					for {
						wait, err := a.limit.TryTake(ctx, labBucket, 1)
						if err != nil {
							t.Error(err)
							return
						}
						if wait > 0 {
							return
						}
						mu.Lock()
						calls = append(calls, clk.Now())
						mu.Unlock()
					}
				}()
			}
		}
		all.Wait()
		clk.Advance(time.Second)
	}
	most := 0
	for i, at := range calls {
		n := 0
		for _, other := range calls[i:] {
			if other.Sub(at) < time.Minute {
				n++
			}
		}
		most = max(most, n)
	}
	if most > 30 || len(calls) < 5*25 {
		t.Errorf("%d calls in the busiest minute and %d in all, want 30 at most, and %d or more", most, len(calls), 5*25)
	}
}
