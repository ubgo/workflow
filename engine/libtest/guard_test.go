package libtest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/lib/guard"
	"github.com/ubgo/workflow/memory"
)

var mail = workflow.Define("guard-mail", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })

var notify = workflow.Define("guard-notify", func(ctx workflow.Ctx, in string) (string, error) {
	return workflow.Call(ctx, "mail", mail, in)
})

// guardRig is an engine whose starts pass before, then
// guard.RequireSource("webhook"), with a worker for flows.
func guardRig(t *testing.T, before workflow.StartInterceptor, flows ...workflow.Definition) (context.Context, *engine.Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	eng := engine.New(memory.New(), engine.Poll(10*time.Millisecond), engine.InterceptStart(before, guard.RequireSource("webhook")))
	w := eng.Worker()
	if err := w.Register(flows...); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	})
	return ctx, eng
}

func passOn(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
	return next(ctx, r)
}

// TestRequireSourceOnAHost: on a real host the guard goes by the origin the
// host sets. A child of Call passes with no source; a direct start with no
// source is refused, even when an interceptor before the guard hands on the
// ctx of a child's start.
func TestRequireSourceOnAHost(t *testing.T) {
	var childCtx context.Context // a child start's; written before the run's Result returns
	ctx, eng := guardRig(t, func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		switch {
		case workflow.StartOrigin(ctx).FromLibrary():
			childCtx = context.WithoutCancel(ctx)
		case r.Key == "lent":
			ctx = childCtx
		}
		return next(ctx, r)
	}, notify, mail)

	ref, err := eng.Start(ctx, workflow.StartRequest{Flow: notify.Name(), Version: notify.Version(), Input: []byte(`"hi"`), Source: "webhook"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := notify.Attach(eng, ref).Result(ctx); err != nil || got != "hi" {
		t.Fatalf("a child of Call with no source: %q, %v; want it to pass", got, err)
	}
	if childCtx == nil || !workflow.StartOrigin(childCtx).FromLibrary() {
		t.Fatal("the child start carried no library origin to lend")
	}
	for _, key := range []string{"plain", "lent"} {
		if _, err := mail.Start(ctx, eng, "x", workflow.Key(key)); !errors.Is(err, guard.ErrSource) {
			t.Fatalf("a direct start (%s) with no source: %v; want ErrSource", key, err)
		}
	}
}

// TestRequireSourceInsideACall: a start made inside a call with no Key is the
// library's and passes with no source; one with its own Key is checked.
func TestRequireSourceInsideACall(t *testing.T) {
	var eng *engine.Engine
	var derived, keyed error // written before the run's Result returns
	starter := workflow.Define("guard-starter", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "start", func(ctx context.Context) (string, error) {
			_, derived = mail.Start(ctx, eng, in)
			_, keyed = mail.Start(ctx, eng, in, workflow.Key("own"))
			return in, nil
		})
	})
	ctx, e := guardRig(t, passOn, starter, mail)
	eng = e
	ref, err := eng.Start(ctx, workflow.StartRequest{Flow: starter.Name(), Version: starter.Version(), Input: []byte(`"hi"`), Source: "webhook"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := starter.Attach(eng, ref).Result(ctx); err != nil {
		t.Fatal(err)
	}
	if derived != nil {
		t.Errorf("a start inside a call with no Key and no source: %v; want it to pass", derived)
	}
	if !errors.Is(keyed, guard.ErrSource) {
		t.Errorf("a start inside a call with its own Key and no source: %v; want ErrSource", keyed)
	}
}

// TestRequireSourceLetsATickPass: a schedule's tick is the library's start,
// so the guard lets it pass although its source, the schedule's, is not one
// of the allowed ones.
func TestRequireSourceLetsATickPass(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	eng := engine.New(memory.New(), engine.Poll(10*time.Millisecond), engine.InterceptStart(guard.RequireSource("webhook")))
	w := eng.Worker()
	if err := w.Register(mail); err != nil {
		t.Fatal(err)
	}
	if err := w.Schedule(workflow.Schedule(mail, "yearly", cron.Spec{Expr: "0 0 1 1 *"}, "tick")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	defer func() { cancel(); <-done }()
	if err := w.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	ref, err := eng.TriggerSchedule(ctx, mail.Name(), "yearly")
	if err != nil {
		t.Fatalf("a schedule's tick: %v; want it to pass", err)
	}
	if got, err := mail.Attach(eng, ref).Result(ctx); err != nil || got != "tick" {
		t.Fatalf("the tick's run: %q, %v", got, err)
	}
}
