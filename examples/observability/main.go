// Command observability watches a shop's orders with three tools: numbers and
// traces with OpenTelemetry, one message per failed run with Sentry, and a
// history of its own that stays when the engine has pruned the runs. It is the
// code of docs/guides/observability.md.
//
// Nothing leaves the program: the traces, the numbers and the messages are
// kept in memory and printed. The clock is moved by hand.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	sentrygo "github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	_ "modernc.org/sqlite"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/otel"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
	"github.com/ubgo/workflow/sentry"
)

// Bank takes money.
type Bank struct{}

func (Bank) Name() string { return "bank.charge" }
func (Bank) Keyed() bool  { return true }
func (Bank) Run(ctx context.Context, order string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("bank.charge: called outside a flow, so there is no key")
	}
	return request(key, "paid-"+order)
}

// request stands for a request to the bank or the courier, which do the work of
// a key once.
func request(_, answer string) (string, error) { return answer, nil }

// Courier has no driver for order-2.
type Courier struct{}

func (Courier) Name() string { return "courier.book" }
func (Courier) Keyed() bool  { return true }
func (Courier) Run(ctx context.Context, order string) (string, error) {
	if order == "order-2" {
		return "", errors.New("no driver for " + order)
	}
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("courier.book: called outside a flow, so there is no key")
	}
	return request(key, "parcel-"+order)
}

var ship = workflow.Define("order", func(ctx workflow.Ctx, order string) (string, error) {
	if _, err := workflow.Do(ctx, "charge", Bank{}, order); err != nil {
		return "", err
	}
	return workflow.Do(ctx, "courier", Courier{}, order, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Minute}))
})

// snippet:watch
// watchers is what watches the shop's engine. Its parts are made once, when
// the program starts.
type watchers struct {
	otel    *otel.Instrumentation
	sentry  *sentry.Reporter
	history *recorder.Recorder
}

func newWatchers(tp trace.TracerProvider, mp metric.MeterProvider, hub *sentrygo.Hub, history recorder.Store, clk clock.Clock) (w watchers, err error) {
	w.otel, err = otel.New(otel.WithTracerProvider(tp), otel.WithMeterProvider(mp), otel.WithClock(clk))
	if err != nil {
		return w, err
	}
	if w.sentry, err = sentry.New(hub, sentry.WithChanged()); err != nil {
		return w, err
	}
	w.history, err = recorder.New(history, recorder.WithClock(clk))
	return w, err
}

// options puts them on an engine.
func (w watchers) options() []engine.Option {
	return []engine.Option{
		engine.Observe(w.otel.Observer()), engine.Hook(w.otel.Hooks()),
		engine.Observe(w.sentry.Observer()),
		engine.Observe(w.history.Observer()),
	}
}

// snippet:end

// snippet:run
// run does the slow part, the sending and the writing, until ctx ends.
func (w watchers) run(ctx context.Context, eng *engine.Engine, fail func(error)) (wait func(), err error) {
	src, err := recorder.FromEngine(eng)
	if err != nil {
		return nil, err
	}
	month := 30 * 24 * time.Hour
	fill, err := w.history.Reconciler(src, recorder.WithRetention(recorder.Retention{
		Rule: recorder.Rule{Calls: 6 * month, Runs: 24 * month},
	}))
	if err != nil {
		return nil, err
	}
	parts := []func(context.Context) error{w.sentry.Start, w.history.Run, fill.Run}
	done := make(chan error, len(parts))
	for _, part := range parts {
		go func() { done <- part(ctx) }()
	}
	return func() {
		for range parts {
			if err := <-done; err != nil {
				fail(err)
			}
		}
	}, nil
}

// snippet:end

// snippet:stop
// stop sends what is left. Call it after the worker has drained and run's
// parts have ended, and before the providers of otel are shut down.
func (w watchers) stop(ctx context.Context) error {
	var err error
	if !w.sentry.Flush(ctx) {
		err = errors.New("some failures were not sent to sentry")
	}
	return errors.Join(err, w.otel.Shutdown(ctx))
}

// snippet:end

// snippet:unserved
// unserved measures the orders that no worker can take, whichever process they
// were started from. Call it in one process.
func (w watchers) unserved(eng *engine.Engine) error {
	_, err := w.otel.WatchUnserved(func(ctx context.Context) (runs []otel.UnservedRuns) {
		versions, err := eng.Unserved(ctx, 5*time.Minute)
		if err != nil {
			slog.WarnContext(ctx, "which orders have no worker?", "error", err)
		}
		for _, v := range versions {
			runs = append(runs, otel.UnservedRuns{Flow: v.Flow, Version: v.Pin, Runs: v.ForWorkers()})
		}
		return runs
	})
	return err
}

// snippet:end

// openHistory opens the shop's own history.
func openHistory(ctx context.Context, path string) (*sqlrecorder.Store, func() error, error) {
	// snippet:sql
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)")
	if err != nil {
		return nil, nil, err
	}
	history, err := sqlrecorder.New(db, sqlrecorder.SQLite) // or Postgres, or MySQL
	if err != nil {
		return nil, nil, err
	}
	err = history.Migrate(ctx)
	// snippet:end
	return history, db.Close, err
}

// letters is a Sentry that keeps its messages.
type letters struct{ got []*sentrygo.Event }

func (l *letters) SendEvent(e *sentrygo.Event)         { l.got = append(l.got, e) }
func (*letters) Flush(time.Duration) bool              { return true }
func (*letters) FlushWithContext(context.Context) bool { return true }
func (*letters) Configure(sentrygo.ClientOptions)      {}
func (*letters) Close()                                {}
func newHub(tr sentrygo.Transport) (*sentrygo.Hub, error) {
	c, err := sentrygo.NewClient(sentrygo.ClientOptions{Dsn: "https://key@sentry.invalid/1", Transport: tr})
	return sentrygo.NewHub(c, sentrygo.NewScope()), err
}

func run(ctx context.Context, w io.Writer) (err error) {
	dir, err := os.MkdirTemp("", "history-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	history, closeDB, err := openHistory(ctx, filepath.Join(dir, "history.db"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeDB()) }()

	spans, numbers, mail := tracetest.NewInMemoryExporter(), sdkmetric.NewManualReader(), &letters{}
	tp, mp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)), sdkmetric.NewMeterProvider(sdkmetric.WithReader(numbers))
	hub, err := newHub(mail)
	if err != nil {
		return err
	}
	clk := clock.NewFake(time.Date(2027, 1, 7, 9, 0, 0, 0, time.UTC))
	watch, err := newWatchers(tp, mp, hub, history, clk)
	if err != nil {
		return err
	}
	eng := engine.New(memory.New(memory.WithClock(clk)), append(watch.options(), engine.Clock(clk), engine.Logger(nil))...)
	if err := watch.unserved(eng); err != nil {
		return err
	}
	watching, stopWatching := context.WithCancel(ctx)
	defer stopWatching()
	wait, err := watch.run(watching, eng, func(err error) { fmt.Fprintln(w, "watching:", err) })
	if err != nil {
		return err
	}

	worker := eng.Worker()
	if err := worker.Register(ship); err != nil {
		return err
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()
	for _, order := range []string{"order-1", "order-2", "order-3"} {
		if _, err := ship.Start(ctx, eng, order, workflow.Key(order), workflow.Labels(map[string]string{"shop": "lisbon"})); err != nil {
			return err
		}
		if err := eng.Idle(ctx); err != nil {
			return err
		}
		clk.Advance(time.Second)
	}
	clk.Advance(time.Minute) // the second try of order-2
	if err := errors.Join(eng.Idle(ctx), worker.Drain(ctx), <-ended); err != nil {
		return err
	}
	stopWatching()
	wait()
	if err := watch.stop(ctx); err != nil {
		return err
	}
	return errors.Join(showNumbers(ctx, w, numbers), showSpans(w, spans), showMail(w, mail), showHistory(ctx, w, eng, watch, history, clk))
}

// showNumbers prints the counters, sorted.
func showNumbers(ctx context.Context, w io.Writer, r *sdkmetric.ManualReader) error {
	var rm metricdata.ResourceMetrics
	if err := r.Collect(ctx, &rm); err != nil {
		return err
	}
	var lines []string
	for _, m := range rm.ScopeMetrics[0].Metrics {
		sum, ok := m.Data.(metricdata.Sum[int64])
		if !ok || m.Name == otel.MetricRunStatus {
			continue
		}
		for _, p := range sum.DataPoints {
			var attrs []string
			for _, kv := range p.Attributes.ToSlice() {
				attrs = append(attrs, strings.TrimPrefix(string(kv.Key), "workflow.")+"="+kv.Value.Emit())
			}
			lines = append(lines, fmt.Sprintf("%s{%s} %d", m.Name, strings.Join(attrs, ", "), p.Value))
		}
	}
	slices.Sort(lines)
	fmt.Fprintf(w, "== numbers\n%s\n", strings.Join(lines, "\n"))
	return nil
}

// showSpans prints the traces of the order that failed.
func showSpans(w io.Writer, e *tracetest.InMemoryExporter) error {
	fmt.Fprintln(w, "== spans")
	get := func(s tracetest.SpanStub, key string) string {
		for _, kv := range s.Attributes {
			if string(kv.Key) == key {
				return kv.Value.Emit()
			}
		}
		return ""
	}
	all := e.GetSpans()
	var failed string
	for _, s := range all {
		if get(s, otel.AttrErrorCall) != "" {
			failed = get(s, otel.AttrRun)
		}
	}
	for _, pass := range all {
		if get(pass, otel.AttrRun) != failed || pass.Parent.IsValid() {
			continue
		}
		fmt.Fprintf(w, "%s %s, %s\n", pass.StartTime.UTC().Format("15:04"), pass.Name, get(pass, otel.AttrRunStatus))
		for _, try := range all {
			if try.Parent.SpanID() == pass.SpanContext.SpanID() {
				fmt.Fprintf(w, "  %s, try %s: %s\n", try.Name, get(try, otel.AttrCallTry), get(try, otel.AttrCallOutcome))
			}
		}
	}
	return nil
}

// showMail prints what Sentry got.
func showMail(w io.Writer, l *letters) error {
	fmt.Fprintln(w, "== sentry")
	for _, e := range l.got {
		fmt.Fprintf(w, "%s: %s\n", e.Level, e.Exception[len(e.Exception)-1].Value)
		for _, k := range slices.Sorted(maps.Keys(e.Tags)) {
			fmt.Fprintf(w, "  %s = %s\n", k, e.Tags[k])
		}
	}
	return nil
}

// showHistory prunes the engine and asks the history.
func showHistory(ctx context.Context, w io.Writer, eng *engine.Engine, watch watchers, history recorder.Store, clk *clock.Fake) error {
	fmt.Fprintln(w, "== history")
	src, err := recorder.FromEngine(eng)
	if err != nil {
		return err
	}
	fill, err := watch.history.Reconciler(src)
	if err != nil {
		return err
	}
	if _, err := fill.Once(ctx); err != nil { // the run loop does it every 30 seconds
		return err
	}
	clk.Advance(31 * 24 * time.Hour)
	n, err := eng.Prune(ctx, clk.Now(), 100) // Retention does this by itself
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "the engine pruned %d runs\n", n)
	// snippet:query
	page, err := history.Runs(ctx, recorder.Query{Flow: "order", Labels: map[string]string{"shop": "lisbon"}})
	if err != nil {
		return err
	}
	for _, r := range page.Runs {
		full, err := history.Run(ctx, r.ID) // with its calls
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "%s: %s, %d calls\n", r.Key, r.Status, len(full.Calls))
	}
	// snippet:end
	return nil
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
