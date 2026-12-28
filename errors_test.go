package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

var errDeclined = errors.New("card declined")

type quotaError struct{ Left int }

func (e *quotaError) Error() string { return fmt.Sprintf("quota: %d left", e.Left) }

// Issue 33: a run that failed on a permanent error is continued once the
// cause is fixed, and what succeeded stays.
func TestIssue33RecoverAPermanentFailure(t *testing.T) {
	st := journal.NewMemoryJournal()
	fixed, envs, builds := false, 0, 0
	fl := workflow.Define("preview", func(ctx workflow.Ctx, _ int) (string, error) {
		env, err := workflow.Run(ctx, "create-env", func(context.Context) (string, error) { envs++; return "env-1", nil })
		if err != nil {
			return "", err
		}
		img, err := workflow.Run(ctx, "build", func(context.Context) (string, error) {
			builds++
			if !fixed {
				return "", workflow.Permanent(errors.New("registry login expired"))
			}
			return "image", nil
		})
		return env + " " + img, err
	})
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
	_, err := workflow.RunInline(bg, fl, 0, opts...)
	if !workflow.IsPermanent(err) {
		t.Fatal(err)
	}
	fixed = true
	v, err := st.View(bg, "r")
	if err != nil {
		t.Fatal(err)
	}
	out, err := workflow.RunInline(bg, fl, 0, append(opts, workflow.ResetFrom(v.Anchor))...)
	if err != nil || out != "env-1 image" || envs != 1 || builds != 2 {
		t.Fatal(out, err, envs, builds)
	}
}

// A failed call is one error on every pass: its text, its codes and its
// registered types, never what only the live error knew.
func TestCallErrorIsTheSameOnEveryPass(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("pay/declined", errDeclined)
	if err := workflow.RegisterErrorType[*quotaError](codes, "api/quota"); err != nil {
		t.Fatal(err)
	}
	unregistered := errors.New("unregistered")
	var seen []string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		fail := func(id string, err error) error {
			_, got := workflow.Run(ctx, id, func(context.Context) (int, error) { return 0, err })
			return got
		}
		a := fail("a", workflow.Permanent(fmt.Errorf("charge: %w", errDeclined)))
		b := fail("b", fmt.Errorf("call: %w", &quotaError{3}))
		c := fail("c", unregistered)
		var q *quotaError
		var ce *workflow.CallError
		seen = append(seen, fmt.Sprintf("%v|%v %v|%v %v %v|%v %v|%v", a, errors.Is(a, errDeclined), workflow.IsPermanent(a), b, errors.As(b, &q) && q.Left == 3, errors.Is(b, errDeclined),
			c, errors.Is(c, unregistered), errors.As(c, &ce) && ce.Code() == ""))
		if err := workflow.Sleep(ctx, "z", 0); err != nil {
			return 0, err
		}
		return 0, a
	})
	_, err := workflow.RunInline(bg, fl, 0, workflow.WithErrors(codes))
	if len(seen) < 1 || seen[len(seen)-1] != seen[0] || seen[0] != "a#0: charge: card declined|true true|b#0: call: quota: 3 left true false|c#0: unregistered false|true" {
		t.Fatalf("%q", seen)
	}
	if !errors.Is(err, errDeclined) || !workflow.IsPermanent(err) {
		t.Fatalf("the run's error lost its codes: %v", err)
	}
	// Another host's table reads the code as plain text, never as its own.
	other := workflow.NewErrorCodes().MustRegister("ship/declined", errors.New("shipping declined"))
	if other.Code(errDeclined) != "" || codes.Code(errDeclined) != "pay/declined" {
		t.Fatal("codes leak between tables")
	}
}

func TestErrorCodeRefusals(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("a/b", errDeclined)
	for _, code := range []string{"", "declined", "permanent", "/x", "x/", "a/b", "a/b+c"} {
		if err := codes.Register(code, errors.New("x")); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("code %q: %v", code, err)
		}
	}
	if !errors.Is(codes.Register("a/c", nil), workflow.ErrMisuse) || !errors.Is(workflow.RegisterErrorType[*quotaError](codes, "a/b"), workflow.ErrMisuse) {
		t.Error("a nil sentinel or a taken code was accepted")
	}
	defer func() {
		if recover() == nil {
			t.Error("MustRegister did not panic")
		}
	}()
	codes.MustRegister("bare", errDeclined)
}

type selfPermanent struct{}

func (selfPermanent) Error() string   { return "no" }
func (selfPermanent) Permanent() bool { return true }

func TestPermanent(t *testing.T) {
	if workflow.Permanent(nil) != nil || workflow.IsPermanent(nil) || workflow.IsPermanent(errDeclined) {
		t.Fatal("permanent without a mark")
	}
	if !workflow.IsPermanent(fmt.Errorf("x: %w", workflow.Permanent(errDeclined))) || !workflow.IsPermanent(selfPermanent{}) || !errors.Is(workflow.Permanent(errDeclined), errDeclined) {
		t.Fatal("a mark was lost")
	}
}

// A run's error that wraps no failed call says where a reset will start.
func TestErrorThatWrapsNoCall(t *testing.T) {
	st := journal.NewMemoryJournal()
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, errDeclined })
		return 0, fmt.Errorf("shop: %v", err) // the mistake: %v
	})
	_, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"))
	v, _ := st.View(bg, "r")
	if v.Anchor != "a#0" || err == nil || err.Error() == "shop: a#0: card declined" {
		t.Fatalf("anchor %q, error %v", v.Anchor, err)
	}
}
