package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// Hooks (design 4.4): the core runs each try itself, once; a Before may derive
// the try's ctx or refuse it, an After only watches.

var errNoAccess = errors.New("no access")

// A Before that refuses a try runs nothing; the try is saved as failed, and
// its error matches ErrRefused and the hook's error, on every pass.
func TestBeforeThatRefusesATry(t *testing.T) {
	ran := 0
	var seen []workflow.CallResult
	h := workflow.Hooks{
		Before: func(ctx context.Context, c workflow.CallInfo) (context.Context, error) {
			if c.Action == "charge" {
				return nil, workflow.Permanent(errNoAccess)
			}
			return nil, nil
		},
		After: func(_ context.Context, c workflow.CallInfo, r workflow.CallResult) {
			if c.Kind == journal.KindDo {
				seen = append(seen, r)
			}
		},
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) { ran++; return "ok", nil }}, "x")
	})
	st := journal.NewMemoryJournal()
	_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Hook(h))
	if ran != 0 || !errors.Is(err, workflow.ErrRefused) {
		t.Fatalf("a refused charge ran %d times, %v", ran, err)
	}
	v, _ := st.View(bg, "r")
	if r := v.Records[0]; r.Status != journal.StatusFailed || r.Err == nil || !strings.Contains(r.Err.Code, "refused") {
		t.Fatalf("saved %s %+v", r.Status, r.Err)
	}
	if len(seen) != 1 || !errors.Is(seen[0].Err, workflow.ErrRefused) || !errors.Is(seen[0].Err, errNoAccess) {
		t.Fatalf("After saw %+v", seen)
	}
	_, err = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")) // read back from the journal
	if ran != 0 || !errors.Is(err, workflow.ErrRefused) {
		t.Fatalf("on a later pass: ran %d, %v", ran, err)
	}
}

// A Before that snoozes holds the try; it runs once the snooze is over.
func TestBeforeThatSnoozes(t *testing.T) {
	ran, asked := 0, 0
	h := workflow.Hooks{Before: func(ctx context.Context, c workflow.CallInfo) (context.Context, error) {
		if c.Kind != journal.KindDo {
			return ctx, nil
		}
		if asked++; asked == 1 {
			return nil, workflow.Snooze(time.Minute)
		}
		return ctx, nil
	}}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) { ran++; return "ok", nil }}, "x")
	})
	out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(h), workflow.Clock(clock.NewFake(rvT0)))
	if out != "ok" || err != nil || ran != 1 || asked != 2 {
		t.Fatalf("%q %v: ran %d, asked %d", out, err, ran, asked)
	}
}

type hookKey struct{}

// The ctx a Before derives reaches the action; one that is not derived from
// the ctx it got is a misuse, and the action never runs.
func TestBeforeThatDerivesTheCtx(t *testing.T) {
	var got any
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(c context.Context, in string) (string, error) {
			got = c.Value(hookKey{})
			return in, nil
		}}, "x")
	})
	derive := workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) (context.Context, error) {
		return context.WithValue(ctx, hookKey{}, "trace-1"), nil
	}}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(derive)); out != "x" || err != nil || got != "trace-1" {
		t.Fatalf("%q %v, the action got %v", out, err, got)
	}
	got = nil
	other := workflow.Hooks{Before: func(context.Context, workflow.CallInfo) (context.Context, error) {
		return context.WithValue(context.Background(), hookKey{}, "lost"), nil
	}}
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Hook(other)); !errors.Is(err, workflow.ErrMisuse) || got != nil {
		t.Fatalf("a ctx not derived from the try's: %v, the action got %v", err, got)
	}
}

// Afters run in reverse, only once the try's result is saved; a job's body
// has no hook (review 7).
func TestAfterSeesHowATryEnded(t *testing.T) {
	st := journal.NewMemoryJournal()
	var order []string
	var ends []string
	hook := func(name string) workflow.Hooks {
		return workflow.Hooks{
			Before: func(ctx context.Context, c workflow.CallInfo) (context.Context, error) {
				order = append(order, "before "+name+" "+c.Key)
				return ctx, nil
			},
			After: func(_ context.Context, c workflow.CallInfo, r workflow.CallResult) {
				order = append(order, "after "+name+" "+c.Key)
				if name == "a" {
					v, _ := st.View(bg, "r")
					for _, rec := range v.Records {
						if rec.Key == c.Key {
							ends = append(ends, fmt.Sprintf("%s %s %v", c.Key, rec.Status, r.Err != nil))
						}
					}
				}
			},
		}
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", rvAct{"charge", func(_ context.Context, in string) (string, error) { return in, nil }}, "x"); err != nil {
			return "", err
		}
		_, err := workflow.Do(ctx, "ship", rvAct{"ship", func(context.Context, string) (string, error) { return "", workflow.Permanent(errors.New("no courier")) }}, "x")
		return "", err
	})
	_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Hook(hook("a")), workflow.Hook(hook("b")))
	if err == nil {
		t.Fatal("the run did not fail")
	}
	want := "before a charge#0,before b charge#0,after b charge#0,after a charge#0,before a ship#0,before b ship#0,after b ship#0,after a ship#0"
	if got := strings.Join(order, ","); got != want {
		t.Fatalf("order %s", got)
	}
	if got := strings.Join(ends, ","); got != "charge#0 done false,ship#0 failed true" {
		t.Fatalf("the Afters saw %s", got)
	}
}

// A refusal after a try that may have charged leaves the call unknown: a reset
// sends the charge again under the key it had, never a new one (review 7, B1).
func TestRefusalAfterAMaybeSentTry(t *testing.T) {
	for name, refuse := range map[string]func(ctx context.Context) (context.Context, error){
		"permanent": func(ctx context.Context) (context.Context, error) { return nil, workflow.Permanent(errNoAccess) },
		"badctx":    func(context.Context) (context.Context, error) { return context.Background(), nil },
	} {
		t.Run(name, func(t *testing.T) {
			var keys []string
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				return workflow.Do(ctx, "charge", rvAct{"charge", func(c context.Context, in string) (string, error) {
					k, _ := workflow.CallKey(c)
					keys = append(keys, k)
					if len(keys) == 1 {
						return "", errors.New("gateway timeout") // the charge may have gone through
					}
					return in, nil
				}}, "x", workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second}))
			})
			st, ck := journal.NewMemoryJournal(), clock.NewFake(rvT0)
			h := workflow.Hooks{Before: func(ctx context.Context, c workflow.CallInfo) (context.Context, error) {
				if c.Try == 1 {
					return refuse(ctx)
				}
				return ctx, nil
			}}
			if _, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(ck), workflow.Hook(h)); err == nil {
				t.Fatal("the refused charge did not fail")
			}
			v, _ := st.View(bg, "r")
			if r := v.Records[0]; r.Status != journal.StatusFailed || r.Definite {
				t.Fatalf("saved %s definite=%v", r.Status, r.Definite)
			}
			if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(ck), workflow.ResetFrom("charge#0")); out != "x" || err != nil {
				t.Fatalf("after the reset: %q %v", out, err)
			}
			if len(keys) != 2 || keys[0] != keys[1] {
				t.Fatalf("the charge that may have gone through was sent again under another key: %q", keys)
			}
		})
	}
}

// A call none of whose tries ran is a definite no: nothing was sent (review
// 7, m2).
func TestRefusalOfEveryTryIsDefinite(t *testing.T) {
	ran := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(_ context.Context, in string) (string, error) { ran++; return in, nil }}, "x")
	})
	st := journal.NewMemoryJournal()
	h := workflow.Hooks{Before: func(context.Context, workflow.CallInfo) (context.Context, error) { return nil, errNoAccess }}
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Hook(h)); !errors.Is(err, workflow.ErrRefused) {
		t.Fatalf("%v", err)
	}
	v, _ := st.View(bg, "r")
	if r := v.Records[0]; ran != 0 || r.Status != journal.StatusFailed || !r.Definite {
		t.Fatalf("ran %d, saved %s definite=%v", ran, r.Status, r.Definite)
	}
}

// An After that panics changes no outcome and runs nothing again: the result
// is saved first, and RunInline raises the panic once the run is settled.
func TestAfterThatPanics(t *testing.T) {
	charged := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(_ context.Context, in string) (string, error) { charged++; return in, nil }}, "x")
	})
	st := journal.NewMemoryJournal()
	h := workflow.Hooks{After: func(context.Context, workflow.CallInfo, workflow.CallResult) { panic("after bug") }}
	func() {
		defer func() {
			if v := recover(); v != "after bug" {
				t.Errorf("RunInline raised %v", v)
			}
		}()
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Hook(h))
	}()
	if v, _ := st.View(bg, "r"); v.Status != journal.RunDone {
		t.Fatalf("the run is %s", v.Status)
	}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")); out != "x" || err != nil || charged != 1 {
		t.Fatalf("%q %v, charged %d times", out, err, charged)
	}
}

// A Before that blocks while its pass is stopped holds the run (the pass
// waits for its calls in flight), and once it returns nothing runs: the pass
// was stopped. The next pass makes the charge, once (review 7, I2).
func TestBeforeThatBlocksWhileThePassStops(t *testing.T) {
	charged := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(_ context.Context, in string) (string, error) { charged++; return in, nil }}, "x")
	})
	st := journal.NewMemoryJournal()
	release, entered := make(chan struct{}), make(chan struct{})
	afters := 0
	h := workflow.Hooks{
		Before: func(ctx context.Context, _ workflow.CallInfo) (context.Context, error) {
			close(entered)
			<-release
			return ctx, nil
		},
		After: func(context.Context, workflow.CallInfo, workflow.CallResult) { afters++ }, // nothing was saved, so no After
	}
	ctx, cancel := context.WithCancel(bg)
	first := make(chan error, 1)
	go func() {
		_, err := workflow.RunInline(ctx, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Hook(h), workflow.Grace(10*time.Millisecond))
		first <- err
	}()
	<-entered
	cancel()
	time.Sleep(50 * time.Millisecond) // past the grace: the stopped pass still waits for the Before
	close(release)
	if err := <-first; err == nil || charged != 0 || afters != 0 {
		t.Fatalf("the stopped pass: %v, charged %d times, %d Afters", err, charged, afters)
	}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")); out != "x" || err != nil || charged != 1 {
		t.Fatalf("the next pass: %q %v, charged %d times", out, err, charged)
	}
}

// A failed plain job read back gives its saved failure, not a misuse (review
// 7, I4).
func TestFailedJobReadBack(t *testing.T) {
	ran := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { ran++; return "", workflow.Permanent(errNoAccess) })
	st := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")); err == nil {
		t.Fatal("the job did not fail")
	}
	_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
	if err == nil || errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), errNoAccess.Error()) || ran != 1 {
		t.Fatalf("read back: %v, the body ran %d times", err, ran)
	}
}

// An Observer that changes the record it got changes nothing saved (review 6,
// I2).
func TestObserverThatChangesWhatItGot(t *testing.T) {
	obs := workflow.Observe(func(o workflow.Observed) {
		for i := range o.Record.Output {
			o.Record.Output[i] = 'X'
		}
		for i := range o.Record.Canon {
			o.Record.Canon[i] = 'X'
		}
	})
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(_ context.Context, in string) (string, error) { return in + "!", nil }}, "x")
	})
	st := journal.NewMemoryJournal()
	out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), obs)
	if out != "x!" || err != nil {
		t.Fatalf("%q %v", out, err)
	}
	v, _ := st.View(bg, "r")
	if r := v.Records[0]; strings.Contains(string(r.Output), "XX") || strings.Contains(string(r.Canon), "XX") {
		t.Fatalf("saved output %q, canon %q", r.Output, r.Canon)
	}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")); out != "x!" || err != nil {
		t.Fatalf("read back %q %v", out, err)
	}
}

// An Answers that drives the run to its end itself leaves the outer RunInline
// with the run's outcome, not ErrRunEnded (review 6, m2).
func TestAnswersThatDrivesTheRun(t *testing.T) {
	sig := workflow.NewSignal[string]("go")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "w", sig) }, workflow.Accepts(sig))
	st := journal.NewMemoryJournal()
	drive := workflow.Answers(func(ctx context.Context, w workflow.Waiting) ([]byte, error) {
		out, err := workflow.RunInline(ctx, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), answerYes)
		if out != "y" || err != nil {
			t.Errorf("the inner RunInline: %q %v", out, err)
		}
		return []byte(`"z"`), nil
	})
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), drive); out != "y" || err != nil {
		t.Fatalf("%q %v", out, err)
	}
}
