// Command bench measures sqlstore under the v0.3 engine against River on
// the same Postgres: insert throughput, end-to-end jobs with and without a
// backlog of ready rows, the cost of a claim as the table grows (C5),
// admission and settle with many active runs (C4), flows with saved calls,
// wake latency from another process, a concurrency limit, the cost of the
// goroutine check, a long history and a fan-out. Where River has no such
// thing its row reads n/a. One system and one scenario per invocation;
// run.sh runs the set.
//
// The Postgres DSN is read from the environment variable named by -pg-env
// (default BENCH_PG_DSN) and never printed. Each run creates its own
// database on that server (bench_<what>_<random>) and drops it after.
//
// A check that fails (a limit passed, a child lost, too many passes) makes
// the program exit with status 1 after its row is printed.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := mainErr(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

type runFunc func(context.Context, params, *pgServer) (result, error)

// scenarios are the rows of design 13.6 and the two criteria of the M3 exit
// (C4, C5), by the name -scenario takes.
var scenarios = map[string]scenario{
	"insert": {run: scenarioInsert, cols: []string{"jobs", "producers", "time", "jobs/s", "load start / end"}},
	"e2e": {run: scenarioE2E, cols: []string{"backlog", "jobs", "producers", "workers", "enqueue/s", "end-to-end jobs/s", "pickup p50", "p95", "p99", "max",
		"database CPU per job", "database CPUs busy", "duplicates", "backlog left", "seed time", "load start / end"}},
	"claim": {run: scenarioClaim, noRiver: "River has no claim call of its own to time",
		cols: []string{"backlog kind", "backlog rows", "claims", "runs per claim", "mean", "p50", "p99", "rows per claim", "seed time", "load start / end"}},
	"admission": {run: scenarioAdmission, noRiver: "River's open-source release has no limit per key",
		cols: []string{"active runs", "jobs", "workers", "enqueue/s", "end-to-end jobs/s", "slots held at start", "duplicates", "setup time", "load start / end"}},
	"calls": {run: scenarioCalls, noRiver: "River saves a job's steps when its attempt ends, not each as it finishes",
		cols: []string{"runs", "calls per run", "workers", "runs/s", "calls/s", "record rows written per call", "run rows written per call", "duplicates", "load start / end"}},
	"wake": {run: scenarioWake, noRiver: "a River job does not wait for a signal",
		cols: []string{"woken by", "parked runs", "poll", "send gap", "p50", "p95", "p99", "max", "under 100 ms", "load start / end"}},
	"limits": {run: scenarioLimits, noRiver: "River's open-source release has no limit per key",
		cols: []string{"runs", "limit", "workers", "slots per worker", "job time", "enqueue/s", "end-to-end jobs/s", "most at once", "breaches", "duplicates", "load start / end"}},
	"goroutines": {run: scenarioGoroutines, noRiver: "River has no such check",
		cols: []string{"runs", "calls per run", "frames", "CPU per call, check off", "check on", "the check", "one journal write", "the check against the write", "load start / end"}},
	"history": {run: scenarioHistory, noRiver: "River has no history a job reads back",
		cols: []string{"output size", "calls saved", "records read", "read of the history", "bytes read", "replay in the body", "whole pass", "one new call", "load start / end"}},
	"fanout": {run: scenarioFanout, noRiver: "River's open-source release has no parent and child jobs",
		cols: []string{"children", "end together", "workers", "slots per worker", "lease", "total time", "start of the children", "parent passes", "settles/s", "settle p50", "settle p99", "slowest settle",
			"bytes of the parent's history", "load start / end"}},
}

// params are the flags of one run.
type params struct {
	system    string // postgres, sqlite, river or memory
	jobs      int
	producers int
	conc      int
	backlog   int
	kind      string // claim backlog: other (a flow no worker serves) or same (the claimed flow)
	claims    int
	batch     int
	active    int
	runs      int
	calls     int
	payload   int
	warm      int
	probes    int
	gap, span time.Duration
	timeout   time.Duration
	sqliteDir string
	pgEnv     string

	fetch time.Duration // River's FetchCooldown, 0: its default

	wake      string // notify or poll
	parked    int
	sendGap   time.Duration
	workers   int
	pool      int
	limit     int
	hold      time.Duration
	full      int
	fullHold  time.Duration
	frames    ints
	marks     ints
	output    int
	passes    int
	grow      string // calls or fill
	fresh     int
	items     int
	together  bool
	lease     time.Duration
	maxPasses int
}

// ints is a flag of several numbers, "1000,2000".
type ints []int

func (l *ints) String() string {
	return strings.Trim(strings.ReplaceAll(fmt.Sprint([]int(*l)), " ", ","), "[]")
}

func (l *ints) Set(s string) error {
	*l = nil
	for f := range strings.SplitSeq(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n < 1 {
			return errors.New("want numbers of 1 or more, separated by commas")
		}
		*l = append(*l, n)
	}
	return nil
}

func mainErr(ctx context.Context, args []string, w io.Writer) error {
	if os.Getenv(envSender) != "" {
		return sendMain(ctx, args, os.Stdin)
	}
	p := params{frames: ints{10, 200}, marks: ints{1000, 2000, 10_000, 20_000}}
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(w)
	name := fs.String("scenario", "e2e", "insert, e2e, claim, admission, calls, wake, limits, goroutines, history or fanout")
	fs.StringVar(&p.system, "system", "postgres", "postgres or sqlite (sqlstore), river (Postgres), or memory (goroutines only)")
	fs.StringVar(&p.pgEnv, "pg-env", "BENCH_PG_DSN", "environment variable holding the Postgres admin DSN")
	env := fs.Bool("env", false, "print the machine and versions first; alone with -scenario none, only that")
	head := fs.Bool("header", false, "print the table's head first")
	repeats := fs.Int("repeats", 1, "runs of the scenario, each on fresh storage; a number is then the median (lowest to highest)")
	fs.IntVar(&p.jobs, "jobs", 100_000, "insert, e2e, admission: jobs")
	fs.IntVar(&p.producers, "producers", 8, "goroutines enqueuing")
	fs.IntVar(&p.conc, "conc", 16, "slots per worker (sqlstore) or MaxWorkers (River)")
	fs.DurationVar(&p.fetch, "river-fetch", 0, "e2e: River's shortest pause between two fetches (FetchCooldown); 0: its default of 100ms")
	fs.IntVar(&p.backlog, "backlog", 0, "ready rows seeded before the measurement")
	fs.StringVar(&p.kind, "kind", "other", "claim: the backlog is other (a flow no worker serves) or same (the claimed flow)")
	fs.IntVar(&p.claims, "claims", 200, "claim: timed claims")
	fs.IntVar(&p.batch, "batch", 10, "claim: runs per claim")
	fs.IntVar(&p.active, "active", 0, "admission: runs parked holding a slot of the limit key")
	fs.IntVar(&p.runs, "runs", 10_000, "calls, limits, goroutines: runs")
	fs.IntVar(&p.calls, "calls", 10, "calls, goroutines: saved calls per run")
	fs.IntVar(&p.payload, "payload", 256, "payload size in bytes (JSON)")
	fs.IntVar(&p.warm, "warmup", 200, "untimed jobs first")
	fs.IntVar(&p.probes, "probes", 100, "e2e: sequential pickup-latency probes")
	fs.DurationVar(&p.gap, "gap", 10*time.Millisecond, "e2e: shortest idle pause before a probe")
	fs.DurationVar(&p.span, "span", time.Second, "e2e: probe pauses spread over [gap, gap+span)")
	fs.StringVar(&p.wake, "wake", wakeNotify, "wake: notify (LISTEN/NOTIFY, Postgres only) or poll")
	fs.IntVar(&p.parked, "parked", 1000, "wake: parked runs, each sent one signal")
	fs.DurationVar(&p.sendGap, "send-gap", 50*time.Millisecond, "wake: average pause between two signals")
	fs.IntVar(&p.workers, "workers", 8, "limits, fanout: workers, each with an engine and a pool of its own")
	fs.IntVar(&p.pool, "pool", 10, "limits, fanout: Postgres connections per worker")
	fs.IntVar(&p.limit, "limit", 10, "limits: runs of the key at once")
	fs.DurationVar(&p.hold, "hold", 10*time.Millisecond, "limits: how long each job runs")
	fs.IntVar(&p.full, "full", 100, "limits: jobs that follow and fill the key, at least -limit")
	fs.DurationVar(&p.fullHold, "full-hold", 300*time.Millisecond, "limits: how long each of those stays once the key is full")
	fs.Var(&p.frames, "frames", "goroutines: stack frames between the body and its calls")
	fs.Var(&p.marks, "marks", "history: saved calls at which passes are measured, rising")
	fs.IntVar(&p.output, "output", 200, "history: output of each call in bytes")
	fs.IntVar(&p.passes, "passes", 5, "history: passes measured at each mark")
	fs.StringVar(&p.grow, "grow", growFill, "history: fill (all but the last calls before a mark are copies of a saved one) or calls (every one is made)")
	fs.IntVar(&p.fresh, "fresh", 10, "history: calls made and timed before each mark")
	fs.IntVar(&p.items, "items", 1000, "fanout: children of the one Spawn")
	fs.BoolVar(&p.together, "together", false, "fanout: every child waits until all run, then all end at once (the workers get the slots for it)")
	fs.DurationVar(&p.lease, "lease", 30*time.Second, "fanout: the engines' lease")
	fs.IntVar(&p.maxPasses, "max-passes", 3, "fanout: fail when the parent takes more passes")
	fs.DurationVar(&p.timeout, "timeout", 30*time.Minute, "longest wait for one phase")
	fs.StringVar(&p.sqliteDir, "sqlite-dir", "", "directory for SQLite files (default: the temp directory)")
	logPath := fs.String("engine-log", "", "append the engine's own log lines (JSON) to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	out := &report{w: w}
	pgs := &pgServer{admin: os.Getenv(p.pgEnv)}
	if *env {
		printEnv(ctx, out, pgs)
		if *name == "none" {
			return out.err
		}
	}
	s, ok := scenarios[*name]
	if !ok {
		return fmt.Errorf("unknown scenario %q", *name)
	}
	if err := p.check(*name); err != nil {
		return err
	}
	if *repeats < 1 {
		return errors.New("-repeats must be at least 1")
	}
	if *head {
		out.header(s)
	}
	if p.system == "river" && s.noRiver != "" {
		cells := make([]cell, len(s.cols))
		for i := range cells {
			cells[i] = na()
		}
		cells[0] = txt("n/a: " + s.noRiver)
		out.table(*name, p.system, []result{one(cells...)})
		return out.err
	}
	if (p.system == "postgres" || p.system == "river") && pgs.admin == "" {
		return fmt.Errorf("%s is not set", p.pgEnv)
	}
	if *logPath != "" {
		f, err := os.OpenFile(*logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		defer f.Close()
		engineLog = f
		defer func() { engineLog = nil }()
	}
	system := p.system
	if p.system == "river" && p.fetch > 0 {
		system += ", fetch pause " + p.fetch.String()
	}
	var results []result
	for range *repeats {
		res, err := s.run(ctx, p, pgs)
		if len(res.rows) > 0 {
			results = append(results, res)
		}
		if err != nil {
			out.table(*name, system, results)
			return fmt.Errorf("%s on %s: %w", *name, p.system, err)
		}
	}
	out.table(*name, system, results)
	return out.err
}

// check refuses flags no scenario can run with.
func (p params) check(name string) error {
	switch p.system {
	case "postgres", "sqlite", "river":
	case "memory":
		if name != "goroutines" {
			return errors.New("-system memory is for the goroutines scenario")
		}
	default:
		return fmt.Errorf("unknown system %q", p.system)
	}
	for _, n := range []int{p.jobs, p.producers, p.conc, p.probes, p.claims, p.batch, p.runs, p.parked, p.workers, p.pool, p.limit, p.passes, p.fresh, p.items, p.maxPasses} {
		if n < 1 {
			return errors.New("sizes must be at least 1 (warmup, calls, backlog and active at least 0)")
		}
	}
	switch {
	case p.warm < 0 || p.calls < 0 || p.backlog < 0 || p.active < 0:
		return errors.New("warmup, calls, backlog and active must be at least 0")
	case name == "goroutines" && p.calls < 1:
		return errors.New("goroutines needs -calls of 1 or more")
	case p.full < p.limit:
		return errors.New("-full must be at least -limit")
	case p.kind != "other" && p.kind != "same":
		return fmt.Errorf("unknown -kind %q", p.kind)
	case p.wake != wakeNotify && p.wake != wakePoll:
		return fmt.Errorf("unknown -wake %q", p.wake)
	case name == "wake" && p.wake == wakeNotify && p.system == "sqlite":
		return errors.New("SQLite sends no notifications: use -wake poll")
	case p.grow != growFill && p.grow != growCalls:
		return fmt.Errorf("unknown -grow %q", p.grow)
	}
	last := 1 // the first call, made before any mark
	for _, m := range p.marks {
		if m < last+p.fresh {
			return fmt.Errorf("-marks must rise by at least -fresh (%d), the first from 1", p.fresh)
		}
		last = m
	}
	return nil
}

// report prints the output and keeps the first write error.
type report struct {
	w   io.Writer
	err error
}

func (r *report) printf(format string, a ...any) {
	if r.err == nil {
		_, r.err = fmt.Fprintf(r.w, format, a...)
	}
}

func (r *report) println(a ...any) {
	if r.err == nil {
		_, r.err = fmt.Fprintln(r.w, a...)
	}
}
