package sentry_test

import (
	"context"
	"sync"
	"testing"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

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
