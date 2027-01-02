package outboxtest

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// shopFault is a bug of the app.
func shopFault() { panic("the interceptor has a bug") }

// oddStack panics as a value whose own Stack panics too.
type oddStack struct{}

func (oddStack) Stack() []byte { panic("and its stack has one") }

// noStack is a value whose Stack knows nothing.
type noStack struct{}

func (noStack) Stack() []byte { return nil }

// TestTheLogSaysWhereAStartPanicked: the log of a relay names the function of the app that
// panicked, in a start interceptor, and in a function that the relay calls itself.
func TestTheLogSaysWhereAStartPanicked(t *testing.T) {
	for name, v := range map[string]any{"a Stack that panics": oddStack{}, "an empty Stack": noStack{}} {
		t.Run(name, func(t *testing.T) { panicsTwice(t, v) })
	}
}

// panicsTwice relays an entry whose start panics, and then OnDead, with v.
func panicsTwice(t *testing.T, v any) {
	r := newRig(t, enginetest.SQLite())
	var log bytes.Buffer
	ob, err := outbox.New(r.st.DB(), r.e.Dialect(), outbox.WithLogger(slog.New(slog.NewTextHandler(&log, nil))))
	if err != nil {
		t.Fatal(err)
	}
	r.ob = ob
	type next = func(context.Context, workflow.StartRequest) (workflow.RunRef, error)
	host := engine.New(r.st.Backend(), engine.InterceptStart(func(context.Context, workflow.StartRequest, next) (workflow.RunRef, error) {
		shopFault()
		return workflow.RunRef{}, nil
	}))
	r.write(t, true, ship, order{Test: t.Name(), ID: "a"})
	relay, err := ob.NewRelay(host, []outbox.Route{outbox.Target(ship)}, outbox.WithMaxAttempts(1),
		outbox.WithOnDead(func(context.Context, outbox.DeadEntry, error) { panic(v) }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := relay.Flush(r.ctx); err != nil {
		t.Fatal(err)
	}
	var stacks []string
	for _, line := range strings.Split(log.String(), "\n") {
		if _, stack, ok := strings.Cut(line, "stack="); ok {
			stacks = append(stacks, stack)
		}
	}
	if len(stacks) != 2 || !strings.Contains(stacks[0], "shopFault") || !strings.Contains(stacks[1], "panicstack_test.go") {
		t.Errorf("the log does not say where the two panics came from:\n%s", log.String())
	}
}
