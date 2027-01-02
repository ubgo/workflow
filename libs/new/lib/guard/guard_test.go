package guard_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/lib/guard"
)

// libraryCtx is the ctx a host hands an interceptor for a start the library
// makes; context.Background carries no origin, as an outside caller's.
var libraryCtx = seal.WithOrigin(context.Background(), seal.Library(false))

func start(t *testing.T, ctx context.Context, i workflow.StartInterceptor, req workflow.StartRequest) (bool, error) {
	t.Helper()
	passed := false
	_, err := i(ctx, req, func(_ context.Context, r workflow.StartRequest) (workflow.RunRef, error) {
		passed = true
		return workflow.RunRef{}, nil
	})
	return passed, err
}

func refused(t *testing.T, ctx context.Context, i workflow.StartInterceptor, req workflow.StartRequest) {
	t.Helper()
	passed, err := start(t, ctx, i, req)
	if passed || !errors.Is(err, guard.ErrSource) || !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("passed %v, err %v: want a refusal matching ErrSource and ErrMisuse", passed, err)
	}
}

func TestRequireSource(t *testing.T) {
	plain := guard.RequireSource()
	refused(t, context.Background(), plain, workflow.StartRequest{Flow: "mail"})
	if ok, err := start(t, context.Background(), plain, workflow.StartRequest{Flow: "mail", Source: "webhook"}); !ok || err != nil {
		t.Fatalf("a start with a source: passed %v, err %v", ok, err)
	}

	listed := guard.RequireSource("webhook", "cli")
	refused(t, context.Background(), listed, workflow.StartRequest{Flow: "mail", Source: "webook"})
	if ok, err := start(t, context.Background(), listed, workflow.StartRequest{Flow: "mail", Source: "cli"}); !ok || err != nil {
		t.Fatalf("an allowed source: passed %v, err %v", ok, err)
	}
}

func TestRequireSourceLetsLibraryStartsPass(t *testing.T) {
	i := guard.RequireSource("webhook")
	if ok, err := start(t, libraryCtx, i, workflow.StartRequest{Flow: "child"}); !ok || err != nil {
		t.Fatalf("a child start: passed %v, err %v", ok, err)
	}
}

// A start is checked whenever its ctx does not say the library makes it: with
// no origin at all, and with the zero origin a host sets for a start from
// outside. Naming a Parent or a Key of its own changes nothing.
func TestRequireSourceChecksAStartWithNoLibraryOrigin(t *testing.T) {
	for name, ctx := range map[string]context.Context{
		"no origin":      context.Background(),
		"outside origin": seal.WithOrigin(libraryCtx, seal.Origin{}),
	} {
		t.Run(name, func(t *testing.T) {
			refused(t, ctx, guard.RequireSource("webhook"), workflow.StartRequest{Flow: "child", Key: "k", Parent: workflow.RunRef{Flow: "top", ID: "r_1"}})
		})
	}
}

func TestRequireSourceRefusesABadAllowList(t *testing.T) {
	i := guard.RequireSource("webhook", "")
	refused(t, context.Background(), i, workflow.StartRequest{Flow: "mail", Source: "webhook"})
	refused(t, libraryCtx, i, workflow.StartRequest{Flow: "child"})
}
