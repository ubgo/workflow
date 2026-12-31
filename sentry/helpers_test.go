package sentry_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sentry"
)

// transport records events instead of sending them; no network. With block
// set, SendEvent waits until it is closed, as a slow network would: for every
// event, or with holdRun set only for that run's. With came set, each event that
// reaches it is told there first.
type transport struct {
	mu      sync.Mutex
	events  []*sentrygo.Event
	block   chan struct{}
	holdRun string
	came    chan struct{}
}

func (t *transport) Flush(time.Duration) bool              { return true }
func (t *transport) FlushWithContext(context.Context) bool { return true }
func (t *transport) Configure(sentrygo.ClientOptions)      {}
func (t *transport) Close()                                {}
func (t *transport) SendEvent(e *sentrygo.Event) {
	if t.came != nil {
		t.came <- struct{}{}
	}
	if t.block != nil && (t.holdRun == "" || e.Contexts["workflow"]["run_id"] == t.holdRun) {
		<-t.block
	}
	t.mu.Lock()
	t.events = append(t.events, e)
	t.mu.Unlock()
}

func (t *transport) sent() []*sentrygo.Event {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]*sentrygo.Event(nil), t.events...)
}

func newHub(t *testing.T, tr *transport) *sentrygo.Hub {
	t.Helper()
	client, err := sentrygo.NewClient(sentrygo.ClientOptions{Dsn: "https://key@sentry.invalid/1", Transport: tr})
	if err != nil {
		t.Fatal(err)
	}
	return sentrygo.NewHub(client, sentrygo.NewScope())
}

// started is a Reporter over a recording transport. No Start runs, so
// flushed sends every queued failure itself and sees each one sent.
func started(t *testing.T, opts ...sentry.Option) (*sentry.Reporter, *transport) {
	t.Helper()
	tr := &transport{}
	rep, err := sentry.New(newHub(t, tr), opts...)
	if err != nil {
		t.Fatal(err)
	}
	return rep, tr
}

// receive waits for ch, for what the test calls what.
func receive(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: it never happened", what)
	}
}

// byRun is the events by their run id.
func byRun(ev []*sentrygo.Event) map[string]*sentrygo.Event {
	m := map[string]*sentrygo.Event{}
	for _, e := range ev {
		id, _ := e.Contexts[sentry.ContextName]["run_id"].(string)
		m[id] = e
	}
	return m
}

// flushed flushes rep and returns what was sent.
func flushed(t *testing.T, rep *sentry.Reporter, tr *transport) []*sentrygo.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if !rep.Flush(ctx) {
		t.Fatal("flush timed out")
	}
	return tr.sent()
}

func lastException(e *sentrygo.Event) sentrygo.Exception { return e.Exception[len(e.Exception)-1] }

func failedRun(id string) workflow.Observed {
	return workflow.Observed{Run: workflow.RunID(id), Flow: "f", Version: 1, Status: workflow.StatusFailed, Err: errors.New("boom")}
}

// fixedLabels is a LabelSource that answers these labels for every run.
type fixedLabels map[string]string

func (f fixedLabels) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	return workflow.RunInfo{Labels: f}, nil
}

// gate stops whoever comes to it until it is opened.
type gate struct{ came, open chan struct{} }

func newGate() *gate { return &gate{make(chan struct{}, 1), make(chan struct{})} }

func (g *gate) pass() {
	g.came <- struct{}{}
	<-g.open
}

// slowLabels is a LabelSource whose read stops at a gate, when it has one, and
// answers under a live ctx only; with panics set it panics instead.
type slowLabels struct {
	at     *gate
	panics bool
}

func (s slowLabels) Info(ctx context.Context, _ workflow.RunRef) (workflow.RunInfo, error) {
	if s.panics {
		panic("label store broke")
	}
	if s.at != nil {
		s.at.pass()
	}
	if err := ctx.Err(); err != nil {
		return workflow.RunInfo{}, err
	}
	return workflow.RunInfo{Labels: map[string]string{"tenant": "t1"}}, nil
}

// stuckLabels is a LabelSource that ignores its ctx and returns only when
// release is closed.
type stuckLabels struct{ release <-chan struct{} }

func (s stuckLabels) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	<-s.release
	return workflow.RunInfo{Labels: map[string]string{"tenant": "t1"}}, nil
}

func runInline(t *testing.T, rep *sentry.Reporter) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	fake := clock.NewFake(time.Date(2020, 3, 1, 9, 0, 0, 0, time.UTC))
	if _, err := workflow.RunInline(ctx, charging, card{Number: secret}, workflow.Observe(rep.Observer()), workflow.Clock(fake)); err == nil {
		t.Fatal("the flow did not fail")
	}
}

// runOnEngine starts job on the memory engine with these labels and waits
// for it to fail, with rep's observer on the engine.
func runOnEngine(t *testing.T, opts func(*engine.Engine) []sentry.Option, labels map[string]string) (*sentry.Reporter, *transport) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var rep *sentry.Reporter
	eng := engine.New(memory.New(), engine.Poll(10*time.Millisecond), engine.Observe(func(o workflow.Observed) { rep.Observer()(o) }))
	rep, tr := started(t, opts(eng)...)
	w := eng.Worker()
	if err := w.Register(job); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	h, err := job.Start(ctx, eng, card{Number: secret}, workflow.Labels(labels))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); err == nil {
		t.Fatal("the job did not fail")
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	return rep, tr
}

// onEngine runs fl with in on the memory engine under opts, with obs as its
// observer, and returns the run's error from Result.
func onEngine(t *testing.T, fl workflow.Flow[card, string], in card, obs workflow.Observer, opts ...engine.Option) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	eng := engine.New(memory.New(), append([]engine.Option{engine.Poll(10 * time.Millisecond), engine.Observe(obs)}, opts...)...)
	w := eng.Worker()
	for _, f := range []workflow.Definition{fl, refusing} {
		if err := w.Register(f); err != nil {
			t.Fatal(err)
		}
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	h, err := fl.Start(ctx, eng, in)
	if err != nil {
		t.Fatal(err)
	}
	_, runErr := h.Result(ctx)
	if runErr == nil {
		t.Fatal("the flow did not fail")
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	return runErr
}
