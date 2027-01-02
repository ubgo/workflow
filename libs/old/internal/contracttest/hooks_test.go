package contracttest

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

// Hooks: the core runs each try itself, once; hooks are watch-only. A Before
// may add values to the try's ctx, never a deadline or a cancel; an After
// watches each try once, before its end is saved.

type hookKey struct{}

// The values of the ctx a Before returns reach the action, derived from the
// ctx it got or not; the call's own state stays the core's.
func TestBeforeGivesValues(t *testing.T) {
	var got any
	var key string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(c context.Context, in string) (string, error) {
			got = c.Value(hookKey{})
			key, _ = workflow.CallKey(c)
			return in, nil
		}), "x")
	})
	for name, before := range map[string]func(context.Context, workflow.CallInfo) context.Context{
		"derived": func(ctx context.Context, _ workflow.CallInfo) context.Context {
			return context.WithValue(ctx, hookKey{}, "trace-1")
		},
		"fresh": func(context.Context, workflow.CallInfo) context.Context {
			return context.WithValue(context.Background(), hookKey{}, "trace-1")
		},
	} {
		got, key = nil, ""
		out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(workflow.Hooks{Before: before}))
		if out != "x" || err != nil || got != "trace-1" || key == "" {
			t.Fatalf("%s: %q %v, the action got %v under key %q", name, out, err, got, key)
		}
	}
}

// A Before's deadline, cancel or cause never reaches the try: its timeout is
// the call's own, and the pass's stop is the only cancel.
func TestBeforeCannotChangeDeadlineOrCancel(t *testing.T) {
	var hook context.Context // what the Before answered
	for name, before := range map[string]func(context.Context, workflow.CallInfo) context.Context{
		"deadline": func(ctx context.Context, _ workflow.CallInfo) context.Context {
			c, cancel := context.WithTimeout(ctx, time.Millisecond) // the hook's own deadline, which must not reach the try
			time.AfterFunc(time.Minute, cancel)
			return c
		},
		"cancelled": func(ctx context.Context, _ workflow.CallInfo) context.Context {
			c, cancel := context.WithCancelCause(ctx)
			cancel(errors.New("hook cancel"))
			return c
		},
		"fresh cancelled": func(context.Context, workflow.CallInfo) context.Context {
			c, cancel := context.WithCancelCause(context.Background())
			cancel(errors.New("hook cancel"))
			return c
		},
	} {
		t.Run(name, func(t *testing.T) {
			var seen string
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				return workflow.Do(ctx, "charge", keyedAct("charge", func(c context.Context, in string) (string, error) {
					<-hook.Done()
					dl, _ := c.Deadline()
					seen = fmt.Sprintf("err=%v cause=%v deadline>%v", c.Err(), context.Cause(c), time.Until(dl) > time.Second)
					return in, c.Err()
				}), "x", workflow.Timeout(time.Hour))
			})
			out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(workflow.Hooks{Before: func(ctx context.Context, i workflow.CallInfo) context.Context {
				hook = before(ctx, i)
				return hook
			}}))
			if out != "x" || err != nil || seen != "err=<nil> cause=<nil> deadline>true" {
				t.Fatalf("%q %v, the action saw %s", out, err, seen)
			}
		})
	}
}

// When the pass is stopped, the try's cause is the pass's, never one a
// Before's ctx holds.
func TestBeforeCannotChangeTheCause(t *testing.T) {
	started := make(chan struct{})
	var seen error
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(c context.Context, in string) (string, error) {
			close(started)
			<-c.Done()
			seen = context.Cause(c)
			return "", c.Err()
		}), "x")
	})
	h := workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) context.Context {
		c, cancel := context.WithCancelCause(context.Background())
		cancel(errors.New("hook cancel"))
		return c
	}}
	ctx, stop := context.WithCancelCause(bg)
	done := make(chan error, 1)
	go func() {
		_, err := workflow.RunInline(ctx, fl, "x", workflow.Hook(h))
		done <- err
	}()
	<-started
	stop(errors.New("host stop"))
	if err := <-done; err == nil || seen == nil || strings.Contains(seen.Error(), "hook cancel") {
		t.Fatalf("%v, the action saw the cause %v", err, seen)
	}
}

// A Before may block, as a stepping watcher does while a person answers its
// prompt: the call's Timeout and its retry window start only once the Befores
// returned.
func TestBlockingBeforeCountsAgainstNoClock(t *testing.T) {
	const timeout = 40 * time.Millisecond
	// A call with the same Timeout, begun inside the Before: once it is cut, the
	// Before has taken longer than that on the wall.
	cut := workflow.Define("reference", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Run(ctx, "a", func(c context.Context) (string, error) { <-c.Done(); return "", c.Err() }, workflow.Timeout(timeout))
	})
	ck := clock.NewFake(startOf2026)
	n := 0
	var answered time.Time // by the wall clock, as a Timeout counts
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(c context.Context, in string) (string, error) {
			if n++; n == 1 {
				if until, _ := c.Deadline(); until.Before(answered.Add(timeout)) {
					t.Error("the Before's time counts against the call's Timeout")
				}
				return "", errors.New("gateway timeout")
			}
			return in, nil
		}), "x", workflow.Timeout(timeout), workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second, Until: 30 * time.Minute}))
	})
	h := workflow.Hooks{Before: func(ctx context.Context, c workflow.CallInfo) context.Context {
		if c.Try == 0 {
			ck.Advance(time.Hour) // the person took an hour on the host's clock
			if _, err := workflow.RunInline(bg, cut, "x"); err == nil {
				t.Error("the reference call was not cut")
			}
			answered = time.Now()
		}
		return ctx
	}}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(h), workflow.Clock(ck)); out != "x" || err != nil || n != 2 {
		t.Fatalf("%q %v after %d tries", out, err, n)
	}
}

// After runs once for every try whose Before ran: a failed try that is
// retried, a snoozed try and the one that succeeds.
func TestAfterOncePerTry(t *testing.T) {
	n := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(_ context.Context, in string) (string, error) {
			switch n++; n {
			case 1:
				return "", errors.New("gateway timeout")
			case 2:
				return "", workflow.Snooze(time.Minute)
			}
			return in, nil
		}), "x", workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second}))
	})
	befores := 0
	var afters []string
	h := workflow.Hooks{
		Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { befores++; return ctx },
		After: func(_ context.Context, c workflow.CallInfo, r workflow.CallResult) {
			afters = append(afters, fmt.Sprintf("%d:%v", c.Try, r.Err != nil))
		},
	}
	out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(h), workflow.Clock(clock.NewFake(startOf2026)))
	if out != "x" || err != nil || n != 3 || befores != 3 || strings.Join(afters, ",") != "0:true,1:true,1:false" {
		t.Fatalf("%q %v: %d tries, %d Befores, Afters %v", out, err, n, befores, afters)
	}
}

// Afters run in reverse, when the try ends and before its end is saved; a
// job's body has no hook.
func TestAfterSeesHowATryEnded(t *testing.T) {
	st := journal.NewMemoryJournal()
	var order []string
	var ends []string
	hook := func(name string) workflow.Hooks {
		return workflow.Hooks{
			Before: func(ctx context.Context, c workflow.CallInfo) context.Context {
				order = append(order, "before "+name+" "+c.Key)
				return ctx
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
		if _, err := workflow.Do(ctx, "charge", keyedAct("charge", func(_ context.Context, in string) (string, error) { return in, nil }), "x"); err != nil {
			return "", err
		}
		_, err := workflow.Do(ctx, "ship", keyedAct("ship", func(context.Context, string) (string, error) {
			return "", workflow.Permanent(errors.New("no courier"))
		}), "x")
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
	if got := strings.Join(ends, ","); got != "charge#0 running false,ship#0 running true" {
		t.Fatalf("the Afters saw %s", got)
	}
	order = nil
	job := workflow.Define("job", func(_ workflow.Ctx, in string) (string, error) { return in, nil })
	if _, err := workflow.RunInline(bg, job, "x", workflow.Hook(hook("b"))); err != nil || len(order) > 0 {
		t.Fatalf("a job's body, %v: the hook saw %v", err, order)
	}
}

// A Before that panics changes nothing: the try runs once with the ctx the
// hook got, and RunInline raises the panic once the run is settled.
func TestBeforeThatPanics(t *testing.T) {
	charged := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(_ context.Context, in string) (string, error) { charged++; return in, nil }), "x")
	})
	st := journal.NewMemoryJournal()
	afters := 0
	h := workflow.Hooks{
		Before: func(context.Context, workflow.CallInfo) context.Context { panic("before bug") },
		After:  func(context.Context, workflow.CallInfo, workflow.CallResult) { afters++ },
	}
	func() {
		defer func() {
			if v := recover(); v != "before bug" {
				t.Errorf("RunInline raised %v", v)
			}
		}()
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Hook(h))
	}()
	if v, _ := st.View(bg, "r"); v.Status != journal.RunDone || charged != 1 || afters != 1 {
		t.Fatalf("the run is %s, charged %d times, %d Afters", v.Status, charged, afters)
	}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")); out != "x" || err != nil || charged != 1 {
		t.Fatalf("%q %v, charged %d times", out, err, charged)
	}
}

// An After that panics changes no outcome and runs nothing again, and
// RunInline raises the panic once the run is settled.
func TestAfterThatPanics(t *testing.T) {
	charged := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(_ context.Context, in string) (string, error) { charged++; return in, nil }), "x")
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
// was stopped. Its After still runs, once. The next pass makes the charge,
// once.
func TestBeforeThatBlocksWhileThePassStops(t *testing.T) {
	charged := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(_ context.Context, in string) (string, error) { charged++; return in, nil }), "x")
	})
	st := journal.NewMemoryJournal()
	release, entered := make(chan struct{}), make(chan struct{})
	var afters []error
	h := workflow.Hooks{
		Before: func(ctx context.Context, _ workflow.CallInfo) context.Context {
			close(entered)
			<-release
			return ctx
		},
		After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) { afters = append(afters, r.Err) },
	}
	ctx, cancel := context.WithCancel(bg)
	first := make(chan error, 1)
	go func() {
		_, err := workflow.RunInline(ctx, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Hook(h), workflow.Grace(10*time.Millisecond))
		first <- err
	}()
	<-entered
	cancel()
	outlast(10 * time.Millisecond) // the stopped pass still waits for the Before
	close(release)
	if err := <-first; err == nil || charged != 0 || len(afters) != 1 || afters[0] == nil {
		t.Fatalf("the stopped pass: %v, charged %d times, Afters %v", err, charged, afters)
	}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")); out != "x" || err != nil || charged != 1 {
		t.Fatalf("the next pass: %q %v, charged %d times", out, err, charged)
	}
}

// An Observer that changes the record it got changes nothing saved, nor what
// the next Observer sees.
func TestObserverThatChangesWhatItGot(t *testing.T) {
	spoil := workflow.Observe(func(o workflow.Observed) {
		for i := range o.Record.Output {
			o.Record.Output[i] = 'X'
		}
		for i := range o.Record.Canon {
			o.Record.Canon[i] = 'X'
		}
	})
	spoiled := false
	watch := workflow.Observe(func(o workflow.Observed) {
		if strings.Contains(string(o.Record.Output), "XX") || strings.Contains(string(o.Record.Canon), "XX") {
			spoiled = true
		}
	})
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(_ context.Context, in string) (string, error) { return in + "!", nil }), "x")
	})
	st := journal.NewMemoryJournal()
	out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), spoil, watch)
	if out != "x!" || err != nil || spoiled {
		t.Fatalf("%q %v, the second Observer saw the first's change: %v", out, err, spoiled)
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
// with the run's outcome, not ErrRunEnded.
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

// A cancel with a cause that the core makes reaches the action with that
// cause, whatever ctx a Before returned or WithValues took: one with no cancel
// state of its own included.
func TestTheCoreCauseReachesTheAction(t *testing.T) {
	for name, tc := range map[string]struct {
		before func(context.Context, workflow.CallInfo) context.Context
		values bool
	}{
		"no hook":                     {nil, false},
		"a fresh ctx":                 {func(context.Context, workflow.CallInfo) context.Context { return context.Background() }, false},
		"a ctx without cancel":        {func(ctx context.Context, _ workflow.CallInfo) context.Context { return context.WithoutCancel(ctx) }, false},
		"WithValues of a fresh ctx":   {nil, true},
		"a hook that returns its ctx": {func(ctx context.Context, _ workflow.CallInfo) context.Context { return ctx }, false},
	} {
		t.Run(name, func(t *testing.T) {
			var cause, derived error
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
				if tc.values {
					ctx = workflow.WithValues(ctx, context.Background())
				}
				return workflow.Do(ctx, "charge", keyedAct("charge", func(c context.Context, in string) (string, error) {
					<-c.Done()
					d, cancel := context.WithTimeout(c, time.Hour)
					defer cancel()
					cause, derived = context.Cause(c), context.Cause(d)
					return "", c.Err()
				}), "x")
			}, workflow.Timeout(100*time.Millisecond))
			var opts []workflow.InlineOption
			if tc.before != nil {
				opts = append(opts, workflow.Hook(workflow.Hooks{Before: tc.before}))
			}
			_, _ = workflow.RunInline(bg, fl, "x", opts...)
			if !errors.Is(cause, workflow.ErrTimeout) || !errors.Is(derived, workflow.ErrTimeout) {
				t.Fatalf("the action saw cause %v, a derived ctx %v", cause, derived)
			}
		})
	}
}

// Two Befores, the first returning a ctx of a type Go cannot compare, leave
// the call as it is.
func TestAnUncomparableCtxIsNoPanic(t *testing.T) {
	ran := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(_ context.Context, in string) (string, error) { ran++; return in, nil }), "x")
	})
	first := workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) context.Context {
		return mapCtx{Context: ctx, m: map[string]int{"a": 1}}
	}}
	second := workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { return ctx }}
	out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(first), workflow.Hook(second))
	if out != "x" || err != nil || ran != 1 {
		t.Fatalf("%q %v, ran %d", out, err, ran)
	}
}

type mapCtx struct {
	context.Context
	m map[string]int
}

// Every hook of a try reads the labels of its run, and a hook that changes them
// changes its own copy only.
func TestHooksReadTheLabelsOfTheRun(t *testing.T) {
	var saw []string
	hook := func(name string) workflow.Hooks {
		look := func(when string, c workflow.CallInfo) {
			saw = append(saw, fmt.Sprintf("%s %s %v", name, when, c.Labels))
			c.Labels["tenant"] = "other"
		}
		return workflow.Hooks{
			Before: func(ctx context.Context, c workflow.CallInfo) context.Context { look("before", c); return ctx },
			After:  func(_ context.Context, c workflow.CallInfo, _ workflow.CallResult) { look("after", c) },
		}
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "a", echoAct[string]("e"), in)
	})
	st := journal.NewMemoryJournal()
	b, err := st.Begin(bg, journal.BeginRequest{
		Run:     "r",
		Flow:    "f",
		Version: 1,
		Input:   []byte(`"x"`),
		InputFP: "sha256:x",
		KeyHash: "sha256",
		Labels:  map[string]string{"tenant": "acme"},
	})
	if err != nil {
		t.Fatal(err)
	}
	res := fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Hooks: []workflow.Hooks{hook("one"), hook("two")}})
	want := "one before map[tenant:acme], two before map[tenant:acme], two after map[tenant:acme], one after map[tenant:acme]"
	if got := strings.Join(saw, ", "); res.End != journal.PassDone || got != want {
		t.Fatalf("%s %v: %s, want %s", res.End, res.Err, got, want)
	}
}
