package contracttest

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

func TestActionThatEndsItsGoroutineAfterACancel(t *testing.T) {
	ctx, cancel := context.WithCancel(bg)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Run(ctx, "a", func(c context.Context) (string, error) {
			cancel()
			<-c.Done() // the cancel has reached the pass
			runtime.Goexit()
			return "", nil
		}, workflow.Timeout(time.Hour))
	})
	done := make(chan error, 1)
	go func() { _, err := workflow.RunInline(ctx, fl, "x", workflow.Grace(50*time.Millisecond)); done <- err }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("done")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("RunInline never returns")
	}
}

func TestBranchThatEndsItsGoroutine(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		gone := make(chan struct{})
		workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { defer close(gone); runtime.Goexit(); return "", nil })
		<-gone
		return "done", nil
	})
	_, err := workflow.RunInline(bg, fl, "x")
	if err == nil {
		t.Fatal("a branch that ended its own goroutine is a done run")
	}
}

// A panic in a Go branch fails the run, also when the body ignores the branch's error.
func TestAPanicInABranchFailsTheRun(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (string, error) {
		u := workflow.Go(ctx, func(workflow.Ctx) (int, error) { panic("nil map") })
		_, _ = u.Get(ctx)
		return "ok", nil
	})
	out, err := workflow.RunInline(bg, fl, 0)
	if err == nil {
		t.Fatalf("the branch panicked and the run is done: %q", out)
	}
}

// Go with the outer Ctx inside a call is refused.
func TestABranchStartedInsideACall(t *testing.T) {
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "a", func(context.Context) (int, error) {
			return workflow.Go(ctx, func(c workflow.Ctx) (int, error) { return workflow.Run(c, "b", one) }).Get(ctx)
		})
	})
	if _, err := workflow.RunInline(bg, fl, 1); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("Go with the outer Ctx inside a Run: %v", err)
	}
	alone := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "a", func(context.Context) (int, error) {
			workflow.Go(ctx, func(workflow.Ctx) (int, error) { return 1, nil })
			return 1, nil
		})
	})
	if _, err := workflow.RunInline(bg, alone, 1); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("Go inside a Run, with no Get: %v", err)
	}
	get := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) {
		u := workflow.Go(ctx, func(workflow.Ctx) (int, error) { return 1, nil })
		return workflow.Run(ctx, "a", func(context.Context) (int, error) { return u.Get(ctx) })
	})
	if _, err := workflow.RunInline(bg, get, 1); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("Get inside a Run: %v", err)
	}
}

// A panic in a branch says where it happened, and leaves a point to reset from.
func TestAPanicInABranchHasAResetPoint(t *testing.T) {
	st := journal.NewMemoryJournal()
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, _ = workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, errors.New("x") })
		return workflow.Go(ctx, func(workflow.Ctx) (int, error) { panic("nil map") }).Get(ctx)
	})
	_, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"))
	v, _ := st.View(bg, "r")
	if err == nil || !strings.Contains(err.Error(), "nil map") || !strings.Contains(err.Error(), "branches_test.go") ||
		v.Status != journal.RunFailed || v.Anchor != "a#0" {
		t.Fatalf("%s, anchor %q: %v", v.Status, v.Anchor, err)
	}
}

// An action that ends its goroutine gives its After that, not a park.
func TestAnActionThatEndsItsGoroutine(t *testing.T) {
	var seen []string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) {
			runtime.Goexit()
			return "", nil
		}), "x")
	})
	h := workflow.Hooks{After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
		seen = append(seen, fmt.Sprint(r.Err))
	}}
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Hook(h))
	if len(seen) != 1 || !strings.Contains(seen[0], "ended its own goroutine") {
		t.Fatalf("Afters %v", seen)
	}
}

// Get of a branch that waits for its next try stops the pass there: the code after
// it never sees a result that is not one.
func TestGetOfABranchInBackoffStopsThePass(t *testing.T) {
	tries, passes, after := 0, 0, 0
	fl := workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
		passes++
		f := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			return workflow.Run(ctx, "flaky", func(context.Context) (int, error) {
				if tries++; tries == 1 {
					return 0, errors.New("lost")
				}
				return 7, nil
			}, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}))
		})
		n, err := f.Get(ctx)
		after++
		return n, err
	})
	if out, err := workflow.RunInline(bg, fl, 0); err != nil || out != 7 || passes != 2 || after != 1 {
		t.Fatalf("%d %v: %d passes, the code after Get ran %d times, want 7, 2 passes and once", out, err, passes, after)
	}
}

// A branch taken out of a flow stops the runs that made it, unless the new body
// keeps it for their version.
func TestARemovedBranchIsKeptByVersion(t *testing.T) {
	ok := workflow.NewSignal[string]("ok")
	texts, ships := 0, 0
	text := func(ctx workflow.Ctx) error {
		_, err := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			return workflow.Run(ctx, "text", func(context.Context) (int, error) { texts++; return 1, nil })
		}).Get(ctx)
		return err
	}
	v1 := workflow.Define("order", func(ctx workflow.Ctx, _ int) (string, error) {
		if err := text(ctx); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "ok", ok)
	}, workflow.Accepts(ok))
	for _, keeps := range []bool{false, true} {
		texts, ships = 0, 0
		v2 := workflow.Define("order", func(ctx workflow.Ctx, _ int) (string, error) {
			if keeps && workflow.Info(ctx).Version < 2 {
				if err := text(ctx); err != nil {
					return "", err
				}
			}
			if _, err := workflow.Wait(ctx, "ok", ok); err != nil {
				return "", err
			}
			return workflow.Run(ctx, "ship", func(context.Context) (string, error) { ships++; return "shipped", nil })
		}, workflow.Accepts(ok), workflow.Version(2), workflow.UpgradeFrom(1))
		opts := []workflow.InlineOption{workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r")}
		if _, err := workflow.RunInline(bg, v1, 0, opts...); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(err)
		}
		out, err := workflow.RunInline(bg, v2, 0, append(opts, workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
			return []byte(`"yes"`), nil
		}))...)
		if keeps && (err != nil || out != "shipped" || ships != 1) {
			t.Errorf("the branch kept for version 1: %q %v, shipped %d times", out, err, ships)
		}
		if !keeps && (!errors.Is(err, workflow.ErrChanged) || ships != 0) {
			t.Errorf("the branch taken out: %v, shipped %d times", err, ships)
		}
		if texts != 1 {
			t.Errorf("kept %v: %d texts, want one", keeps, texts)
		}
	}
}
