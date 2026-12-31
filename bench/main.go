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
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := mainErr(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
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

// options are the flags of one invocation.
type options struct {
	env
	name    string
	showEnv bool
	header  bool
	repeats int
	logPath string
	all     []entry // the scenarios, with their flags read
}

func parse(args []string, w io.Writer) (*options, error) {
	o := &options{all: scenarios()}
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(w)
	fs.StringVar(&o.name, "scenario", "e2e", "insert, e2e, claim, admission, calls, wake, limits, goroutines, history or fanout")
	fs.BoolVar(&o.showEnv, "env", false, "print the machine and versions first; alone with -scenario none, only that")
	fs.BoolVar(&o.header, "header", false, "print the table's head first")
	fs.IntVar(&o.repeats, "repeats", 1, "runs of the scenario, each on fresh storage; a number is then the median (lowest to highest)")
	fs.StringVar(&o.logPath, "engine-log", "", "append the engine's own log lines (JSON) to this file")
	o.env.flags(fs)
	addFlags(fs, o.all)
	unusedFlags(fs)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	o.pg = &pgServer{admin: os.Getenv(o.pgEnv)}
	return o, nil
}

// pick is the scenario to run, once its flags are found good.
func (o *options) pick() (entry, error) {
	s, err := find(o.all, o.name)
	if err != nil {
		return s, err
	}
	return s, errors.Join(o.env.check(s), s.check(o.env), atLeast(1, "repeats", o.repeats))
}

func mainErr(ctx context.Context, args []string, w io.Writer) error {
	if os.Getenv(envSender) != "" {
		return sendMain(ctx, args, os.Stdin)
	}
	o, err := parse(args, w)
	if err != nil {
		return err
	}
	out := &report{w: w}
	if o.showEnv {
		printEnv(ctx, out, o.pg)
		if o.name == "none" {
			return out.err
		}
	}
	s, err := o.pick()
	if err != nil {
		return err
	}
	if o.header {
		out.header(s.cols)
	}
	if o.system == "river" && s.noRiver != "" {
		out.notOnRiver(s)
		return out.err
	}
	if (o.system == "postgres" || o.system == "river") && o.pg.admin == "" {
		return fmt.Errorf("%s is not set", o.pgEnv)
	}
	if o.logPath != "" {
		f, err := os.OpenFile(o.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		defer f.Close()
		engineLog = f
		defer func() { engineLog = nil }()
	}
	return o.measure(ctx, s, out)
}

// measure runs the scenario as often as asked and prints one table of all
// runs, also when one fails: the numbers show why.
func (o *options) measure(ctx context.Context, s entry, out *report) error {
	var results []result
	for range o.repeats {
		res, err := s.run(ctx, o.env)
		if len(res.rows) > 0 {
			results = append(results, res)
		}
		if err != nil {
			out.table(s.name, o.label(), results)
			return fmt.Errorf("%s on %s: %w", s.name, o.system, err)
		}
	}
	out.table(s.name, o.label(), results)
	return out.err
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

// engineLog receives the engine's own log lines (warnings such as a failed
// admission) when -engine-log names a file; nil discards them.
var engineLog io.Writer
