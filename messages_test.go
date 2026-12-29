package workflow_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The texts and names a person reads first.

// The error for a secret says which type holds it, and in which field.
func TestSecretErrorNamesTheField(t *testing.T) {
	type inner struct{ Token apiToken }
	type outer struct{ In []inner }
	for want, v := range map[string]any{
		"saved: a workflow_test.inner holds one in Token: ":         inner{"x"},
		"saved: a workflow_test.outer holds one in In[0].Token: ":   outer{[]inner{{"x"}}},
		"saved: a []workflow_test.inner holds one in [0].Token: ":   []inner{{"x"}},
		"saved: a workflow_test.apiToken is one: pass a reference ": apiToken("x"),
	} {
		_, err := workflow.RunInline(bg, workflow.Define("f", func(workflow.Ctx, any) (string, error) { return "", nil }), v)
		if !errors.Is(err, workflow.ErrSecret) || !strings.Contains(err.Error(), want) {
			t.Errorf("%v, want %q", err, want)
		}
	}
}

// An author recognises a run of another version without the seam package.
func TestErrPinned(t *testing.T) {
	st := journal.NewMemoryJournal()
	v := func(n int) workflow.Flow[string, string] {
		return workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Run(ctx, "a", func(context.Context) (string, error) { return "", errors.New("no") })
		}, workflow.Version(n))
	}
	run := func(n int) error {
		_, err := workflow.RunInline(bg, v(n), "x", workflow.Store(st), workflow.RunIDOf("r"))
		return err
	}
	if err := run(1); err == nil || errors.Is(err, workflow.ErrPinned) {
		t.Fatal(err)
	}
	if err := run(2); !errors.Is(err, workflow.ErrPinned) || !errors.Is(err, journal.ErrPinned) {
		t.Fatal(err)
	}
}
