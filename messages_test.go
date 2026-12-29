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
		"saved: a workflow_test.inner holds one in Token: ":              inner{"x"},
		"saved: a workflow_test.outer holds one in In[0].Token: ":        outer{[]inner{{"x"}}},
		"saved: a []workflow_test.inner holds one in [0].Token: ":        []inner{{"x"}},
		"saved: a workflow_test.apiToken is one: pass a reference ":      apiToken("x"),
		"saved: a map[workflow_test.apiToken]int holds one in (a key): ": map[apiToken]int{"x": 1},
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

// A run stopped by bytes that do not decode says "workflow: " once, and still
// matches both errors.
func TestADecodeErrorHasOnePrefix(t *testing.T) {
	kid := workflow.Define("kid", func(workflow.Ctx, string) (needsPay, error) { return needsPay{}, nil })
	for name, body := range map[string]func(workflow.Ctx) error{
		"a call's result": func(c workflow.Ctx) error {
			_, err := workflow.Run(c, "a", func(context.Context) (needsPay, error) { return needsPay{}, nil })
			return err
		},
		"a child's result": func(c workflow.Ctx) error { _, err := workflow.Call(c, "k", kid, "x"); return err },
	} {
		_, err := workflow.RunInline(bg, workflow.Define("f", func(c workflow.Ctx, _ string) (string, error) { return "", body(c) }), "x")
		if !errors.Is(err, workflow.ErrChanged) || !errors.Is(err, workflow.ErrDecode) || strings.Count(err.Error(), "workflow: ") != 1 ||
			!strings.Contains(err.Error(), "history: saved bytes do not decode into this type: the result of ") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// garbled is a store whose child ends do not decode.
type garbled struct{ journal.InlineStore }

func (g garbled) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	s, err := g.InlineStore.Snapshot(ctx, run)
	for i, r := range s.Records {
		if _, own := journal.AddressOf(r.ID); own && r.Kind == journal.KindSignal {
			s.Records[i].Output = []byte(`7`)
		}
	}
	return s, err
}

func TestAGarbledChildEndHasOnePrefix(t *testing.T) {
	kid := workflow.Define("kid", func(workflow.Ctx, string) (string, error) { return "ok", nil })
	fl := workflow.Define("f", func(c workflow.Ctx, _ string) (string, error) { return workflow.Call(c, "k", kid, "x") })
	_, err := workflow.RunInline(bg, fl, "x", workflow.Store(garbled{journal.NewMemoryJournal()}))
	if !errors.Is(err, workflow.ErrChanged) || !errors.Is(err, workflow.ErrDecode) || strings.Count(err.Error(), "workflow: ") != 1 || !strings.Contains(err.Error(), "the end of child") {
		t.Fatal(err)
	}
}

// needsPay is written as null, which its required field may not be.
type needsPay struct {
	Pay *int `json:"pay" workflow:"required"`
}
