package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"strings"
	"time"
)

// Two programs are built from this folder: the benchmark of this tree, and
// with the build tag v02 the one of the last v0.2 release (v02.go). The
// scenarios insert, e2e, limits and wake are in both. What they time, and
// how, is written once in the file with their name; how each program sets
// them up is in <name>_engine.go and in v02.go.

// scenario is one benchmark. It holds the flags it reads.
type scenario interface {
	flags(fs *flag.FlagSet)
	// check refuses flags the scenario cannot run with.
	check(e env) error
	// run runs it once. It creates its storage and removes it when it ends,
	// pass or fail.
	run(ctx context.Context, e env) (result, error)
}

// entry is one scenario of a program and how its table looks.
type entry struct {
	name string // what -scenario takes
	scenario
	cols []string // after "scenario" and "system"
	// noRiver says what River lacks that the scenario measures, "" when
	// River is measured too. On River the row then reads n/a.
	noRiver string
	memory  bool // it runs on the memory backend too
}

// find is the entry of that name.
func find(all []entry, name string) (entry, error) {
	for _, s := range all {
		if s.name == name {
			return s, nil
		}
	}
	return entry{}, fmt.Errorf("unknown scenario %q", name)
}

// env is where a scenario runs.
type env struct {
	system     string // postgres, sqlite, river or memory
	pgEnv      string
	pg         *pgServer
	sqliteDir  string
	riverFetch time.Duration // River's FetchCooldown, 0: its default
}

func (e *env) flags(fs *flag.FlagSet) {
	fs.StringVar(&e.system, "system", "postgres", "postgres or sqlite (sqlstore), river (Postgres), or memory (goroutines only)")
	fs.StringVar(&e.pgEnv, "pg-env", "BENCH_PG_DSN", "environment variable holding the Postgres admin DSN")
	fs.StringVar(&e.sqliteDir, "sqlite-dir", "", "directory for SQLite files (default: the temp directory)")
	fs.DurationVar(&e.riverFetch, "river-fetch", 0, "e2e: River's shortest pause between two fetches (FetchCooldown); 0: its default of 100ms")
}

func (e env) check(s entry) error {
	switch e.system {
	case "postgres", "sqlite", "river":
		return nil
	case "memory":
		if !s.memory {
			return errors.New("-system memory is for the goroutines scenario")
		}
		return nil
	}
	return fmt.Errorf("unknown system %q", e.system)
}

// label is the system as its rows name it.
func (e env) label() string {
	l := e.system + systemNote
	if e.system == "river" && e.riverFetch > 0 {
		l += ", fetch pause " + e.riverFetch.String()
	}
	return l
}

// common are the flags every scenario takes.
type common struct {
	producers int
	conc      int
	payload   int
	warm      int
	timeout   time.Duration
}

func (c *common) flags(fs *flag.FlagSet) {
	fs.IntVar(&c.producers, "producers", 8, "goroutines enqueuing")
	fs.IntVar(&c.conc, "conc", 16, "slots per worker (sqlstore) or MaxWorkers (River)")
	fs.IntVar(&c.payload, "payload", 256, "payload size in bytes (JSON)")
	fs.IntVar(&c.warm, "warmup", 200, "untimed jobs first")
	fs.DurationVar(&c.timeout, "timeout", 30*time.Minute, "longest wait for one phase")
}

func (c *common) check() error {
	return errors.Join(atLeast(1, "producers", c.producers), atLeast(1, "conc", c.conc), atLeast(0, "warmup", c.warm))
}

// load is the load these flags ask for, put on by enqueue.
func (c *common) load(enqueue enqueueFunc, rec *recorder) load {
	return load{
		enqueue:   enqueue,
		rec:       rec,
		producers: c.producers,
		size:      c.payload,
		warm:      c.warm,
		timeout:   c.timeout,
	}
}

// fleetSize are the flags of a scenario with several workers.
type fleetSize struct {
	workers int
	pool    int
}

func (f *fleetSize) flags(fs *flag.FlagSet) {
	fs.IntVar(&f.workers, "workers", 8, "workers, each with an engine and a pool of its own")
	fs.IntVar(&f.pool, "pool", 10, "Postgres connections per worker")
}

func (f *fleetSize) check() error {
	return errors.Join(atLeast(1, "workers", f.workers), atLeast(1, "pool", f.pool))
}

// These flags are read by several scenarios, with one default for all.

func jobsFlag(fs *flag.FlagSet, n *int) { fs.IntVar(n, "jobs", 100_000, "jobs") }

func runsFlag(fs *flag.FlagSet, n *int) { fs.IntVar(n, "runs", 10_000, "runs") }

func callsFlag(fs *flag.FlagSet, n *int) { fs.IntVar(n, "calls", 10, "saved calls per run") }

func backlogFlag(fs *flag.FlagSet, n *int) {
	fs.IntVar(n, "backlog", 0, "ready rows seeded before the measurement")
}

func atLeast(least int, name string, n int) error {
	if n < least {
		return fmt.Errorf("-%s must be at least %d", name, least)
	}
	return nil
}

// addFlags gives fs the flags of every scenario, not only of the one that
// runs: run.sh adds the same BENCH_FLAGS to every step, so a scenario must
// accept the flags of the others. The help of a flag starts with the names of
// the scenarios that read it.
func addFlags(fs *flag.FlagSet, all []entry) {
	values := map[string]sharedValue{}
	usage := map[string]string{}
	readBy := map[string][]string{}
	for _, s := range all {
		own := flag.NewFlagSet(s.name, flag.ContinueOnError)
		s.flags(own)
		own.VisitAll(func(f *flag.Flag) {
			values[f.Name] = append(values[f.Name], f.Value)
			usage[f.Name] = f.Usage
			readBy[f.Name] = append(readBy[f.Name], s.name)
		})
	}
	for name, v := range values {
		help := usage[name]
		if len(v) < len(all) {
			help = strings.Join(readBy[name], ", ") + ": " + help
		}
		fs.Var(v, name, help)
	}
}

// sharedValue is one flag of several scenarios. Each has a field of its own
// for it, and all of them are set.
type sharedValue []flag.Value

func (v sharedValue) String() string {
	if len(v) == 0 { // the flag package prints a zero value to learn the default
		return ""
	}
	return v[0].String()
}

func (v sharedValue) Set(text string) error {
	for _, one := range v {
		if err := one.Set(text); err != nil {
			return err
		}
	}
	return nil
}

// IsBoolFlag lets a switch be given without a value.
func (v sharedValue) IsBoolFlag() bool {
	b, ok := v[0].(interface{ IsBoolFlag() bool })
	return ok && b.IsBoolFlag()
}

type closer interface{ close(context.Context) error }

// closeAfter closes what a run opened and adds the error to the run's own.
// It is for defer, and closes after a cancel too, so nothing stays behind.
func closeAfter(ctx context.Context, c closer, err *error) {
	*err = errors.Join(*err, c.close(context.WithoutCancel(ctx)))
}
