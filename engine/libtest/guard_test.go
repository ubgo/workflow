package libtest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/lib/guard"
	"github.com/ubgo/workflow/memory"
)

var mail = workflow.Define("guard-mail", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })

var notify = workflow.Define("guard-notify", func(ctx workflow.Ctx, in string) (string, error) {
	return workflow.Call(ctx, "mail", mail, in)
})

// TestRequireSourceOnAHost: on a real host the guard trusts only the Origin
// the host sets. A child of Call passes with no source; a direct start that
// supplies a library Origin of its own, or copies the one a child start
// carried, is still a start from outside and is refused.
func TestRequireSourceOnAHost(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var copied seal.Origin
	keep := func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		if r.Origin.FromLibrary() {
			copied = r.Origin
		}
		return next(ctx, r)
	}
	eng := engine.New(memory.New(), engine.Poll(20*time.Millisecond), engine.InterceptStart(keep, guard.RequireSource("webhook")))
	w := eng.Worker()
	if err := w.Register(notify, mail); err != nil {
		t.Fatal(err)
	}
	go func() { _ = w.Start(ctx) }()

	ref, err := eng.Start(ctx, workflow.StartRequest{Flow: notify.Name(), Version: notify.Version(), Input: []byte(`"hi"`), Source: "webhook"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := notify.Attach(eng, ref).Result(ctx); err != nil || got != "hi" {
		t.Fatalf("a child of Call with no source: %q, %v; want it to pass", got, err)
	}
	if !copied.FromLibrary() {
		t.Fatal("the child start carried no library Origin to copy")
	}
	for name, o := range map[string]seal.Origin{"supplied": seal.Library(false), "copied": copied} {
		_, err := eng.Start(ctx, workflow.StartRequest{Flow: mail.Name(), Version: mail.Version(), Input: []byte(`"x"`), Key: "spoof-" + name, Origin: o})
		if !errors.Is(err, guard.ErrSource) {
			t.Fatalf("a direct start with a %s library Origin and no source: %v; want ErrSource", name, err)
		}
	}
}
