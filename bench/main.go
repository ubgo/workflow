// Command bench measures sqlstore under the v0.3 engine against River on
// the same Postgres: insert throughput, end-to-end jobs with and without a
// backlog of ready rows, the cost of a claim as the table grows (C5),
// admission and settle with many active runs (C4), and flows with saved
// calls. One system and one scenario per invocation; run.sh runs the set.
//
// The Postgres DSN is read from the environment variable named by -pg-env
// (default BENCH_PG_DSN) and never printed. Each run creates its own
// database on that server (bench_<what>_<random>) and drops it after.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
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

var scenarios = map[string]func(context.Context, *report, params, *pgServer) error{
	"insert":    scenarioInsert,
	"e2e":       scenarioE2E,
	"claim":     scenarioClaim,
	"admission": scenarioAdmission,
	"calls":     scenarioCalls,
}

func mainErr(ctx context.Context, args []string, w io.Writer) error {
	var p params
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(w)
	scenario := fs.String("scenario", "e2e", "insert, e2e, claim, admission or calls")
	fs.StringVar(&p.system, "system", "postgres", "postgres or sqlite (sqlstore), or river (Postgres)")
	pgEnv := fs.String("pg-env", "BENCH_PG_DSN", "environment variable holding the Postgres admin DSN")
	env := fs.Bool("env", false, "print the machine and versions first")
	fs.IntVar(&p.jobs, "jobs", 100_000, "jobs inserted or run end to end")
	fs.IntVar(&p.producers, "producers", 8, "goroutines enqueuing")
	fs.IntVar(&p.conc, "conc", 16, "worker slots (sqlstore) or MaxWorkers (River)")
	fs.IntVar(&p.backlog, "backlog", 0, "ready rows seeded before the measurement")
	fs.StringVar(&p.kind, "kind", "other", "claim backlog: other (a flow no worker serves) or same (the claimed flow)")
	fs.IntVar(&p.claims, "claims", 200, "timed claims")
	fs.IntVar(&p.batch, "batch", 10, "runs per claim")
	fs.IntVar(&p.active, "active", 0, "runs parked holding a slot of the limit key")
	fs.IntVar(&p.runs, "runs", 10_000, "runs of the calls flow")
	fs.IntVar(&p.calls, "calls", 10, "saved calls per run of the calls flow")
	fs.IntVar(&p.payload, "payload", 256, "payload size in bytes (JSON)")
	fs.IntVar(&p.warm, "warmup", 200, "untimed jobs first")
	fs.IntVar(&p.probes, "probes", 100, "sequential pickup-latency probes")
	fs.DurationVar(&p.gap, "gap", 10*time.Millisecond, "shortest idle pause before a probe")
	fs.DurationVar(&p.span, "span", time.Second, "probe pauses spread over [gap, gap+span)")
	fs.DurationVar(&p.timeout, "timeout", 30*time.Minute, "longest wait for one phase")
	fs.StringVar(&p.sqliteDir, "sqlite-dir", "", "directory for SQLite files (default: the temp directory)")
	logPath := fs.String("engine-log", "", "append the engine's own log lines (JSON) to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	run, ok := scenarios[*scenario]
	if !ok {
		return fmt.Errorf("unknown scenario %q", *scenario)
	}
	switch p.system {
	case "postgres", "sqlite", "river":
	default:
		return fmt.Errorf("unknown system %q", p.system)
	}
	if p.jobs < 1 || p.producers < 1 || p.conc < 1 || p.probes < 1 || p.claims < 1 || p.batch < 1 || p.runs < 1 || p.calls < 0 || p.warm < 0 {
		return errors.New("sizes must be at least 1 (warmup and calls at least 0)")
	}
	pgs := &pgServer{admin: os.Getenv(*pgEnv)}
	if p.system != "sqlite" && pgs.admin == "" {
		return fmt.Errorf("%s is not set", *pgEnv)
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
	out := &report{w: w}
	if *env {
		printEnv(ctx, out, pgs)
	}
	if err := run(ctx, out, p, pgs); err != nil {
		return fmt.Errorf("%s on %s: %w", *scenario, p.system, err)
	}
	return out.err
}

// printEnv prints what a reader needs to judge the numbers.
func printEnv(ctx context.Context, out *report, pgs *pgServer) {
	out.println("date:", time.Now().UTC().Format(time.RFC3339))
	out.printf("machine: %d CPUs, GOMAXPROCS %d, %s/%s\n", runtime.NumCPU(), runtime.GOMAXPROCS(0), runtime.GOOS, runtime.GOARCH)
	out.println("go:", runtime.Version())
	out.println("load (1, 5, 15 min):", loadLine())
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			for _, want := range []string{"github.com/riverqueue/river", "github.com/jackc/pgx/v5", "modernc.org/sqlite", "github.com/ubgo/sqlb"} {
				if d.Path == want || strings.HasPrefix(d.Path, want+"/") {
					out.printf("lib: %s %s\n", d.Path, d.Version)
				}
			}
		}
	}
	if pgs.admin != "" {
		if v, err := pgs.version(ctx); err == nil {
			out.println("postgres server:", v)
		}
	}
}

// load is the 1-minute load average, -1 when it cannot be read.
func load() float64 {
	f := strings.Fields(loadLine())
	if len(f) == 0 {
		return -1
	}
	v, err := strconv.ParseFloat(f[0], 64)
	if err != nil {
		return -1
	}
	return v
}

func loadLine() string {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return ""
	}
	f := strings.Fields(string(b))
	if len(f) < 3 {
		return ""
	}
	return strings.Join(f[:3], " ")
}

// loads is the load at the start of a measurement and now.
func loads(start float64) string { return fmt.Sprintf("%.0f / %.0f", start, load()) }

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

// ms formats a duration in milliseconds with two decimals.
func ms(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 2, 64) + " ms"
}
