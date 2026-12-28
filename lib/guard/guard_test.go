package guard_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/lib/guard"
)

func start(t *testing.T, i workflow.StartInterceptor, req workflow.StartRequest) (bool, error) {
	t.Helper()
	passed := false
	_, err := i(context.Background(), req, func(_ context.Context, r workflow.StartRequest) (workflow.RunRef, error) {
		passed = true
		return workflow.RunRef{}, nil
	})
	return passed, err
}

func refused(t *testing.T, i workflow.StartInterceptor, req workflow.StartRequest) {
	t.Helper()
	passed, err := start(t, i, req)
	if passed || !errors.Is(err, guard.ErrSource) || !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("passed %v, err %v: want a refusal matching ErrSource and ErrMisuse", passed, err)
	}
}

func TestRequireSource(t *testing.T) {
	plain := guard.RequireSource()
	refused(t, plain, workflow.StartRequest{Flow: "mail"})
	if ok, err := start(t, plain, workflow.StartRequest{Flow: "mail", Source: "webhook"}); !ok || err != nil {
		t.Fatalf("a start with a source: passed %v, err %v", ok, err)
	}

	listed := guard.RequireSource("webhook", "cli")
	refused(t, listed, workflow.StartRequest{Flow: "mail", Source: "webook"})
	if ok, err := start(t, listed, workflow.StartRequest{Flow: "mail", Source: "cli"}); !ok || err != nil {
		t.Fatalf("an allowed source: passed %v, err %v", ok, err)
	}
}

func TestRequireSourceLetsLibraryStartsPass(t *testing.T) {
	i := guard.RequireSource("webhook")
	if ok, err := start(t, i, workflow.StartRequest{Flow: "child", Origin: seal.Library(false)}); !ok || err != nil {
		t.Fatalf("a child start: passed %v, err %v", ok, err)
	}
}

func TestRequireSourceRefusesABadAllowList(t *testing.T) {
	i := guard.RequireSource("webhook", "")
	refused(t, i, workflow.StartRequest{Flow: "mail", Source: "webhook"})
	refused(t, i, workflow.StartRequest{Flow: "child", Origin: seal.Library(false)})
}
