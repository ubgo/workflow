package contracttest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// late is one action behind a policy of one hour, whose run is stopped by hand.
type late struct {
	keys  []string
	reply func() (string, error) // of the next try; nil: it succeeds
}

func (l *late) work(ctx context.Context) (string, error) {
	key, _ := workflow.CallKey(ctx)
	l.keys = append(l.keys, key)
	if f := l.reply; f != nil {
		l.reply = nil
		return f()
	}
	return "paid", nil
}

var anHour = workflow.RetryPolicy{Attempts: 9, Initial: 10 * time.Minute, Until: time.Hour}

// flow is the action in a Do, or the body of a plain job.
func (l *late) flow(job bool) workflow.Flow[string, string] {
	if job {
		return workflow.Define("late", func(ctx workflow.Ctx, _ string) (string, error) { return l.work(ctx) }, workflow.JobRetry(anHour))
	}
	return workflow.Define("late", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "pay", keyedAct("pay", func(ctx context.Context, _ string) (string, error) { return l.work(ctx) }), in)
	}, workflow.Retry(anHour))
}

// No try starts an hour after the first one, also when the run was stopped
// meanwhile: on Friday the reply is lost, on Monday the provider has forgotten
// the key, and a try that starts by itself charges again.
func TestNoTryStartsPastUntil(t *testing.T) {
	broke := errors.New("the connection broke")
	for _, job := range []bool{false, true} {
		for _, stop := range []struct {
			name, says string
			code       string
			reply      error
			cut        bool // stopped in the try, else once its end is saved
		}{
			{name: "in the backoff", says: "the connection broke", reply: broke},
			{name: "in a snooze", says: "snooze ended past its policy's Until", reply: workflow.Snooze(10 * time.Minute)},
			{name: "in the first try", says: "nobody knows whether it acted", code: "abandoned", reply: broke, cut: true},
		} {
			for _, at := range []struct {
				name  string
				after time.Duration
				tries int
			}{{"before", time.Hour - 1, 2}, {"at", time.Hour, 1}, {"after", 72 * time.Hour, 1}} {
				what := map[bool]string{false: "call", true: "job"}[job]
				t.Run(what+" stopped "+stop.name+", goes on "+at.name+" the bound", func(t *testing.T) {
					l, st := &late{}, journal.NewMemoryJournal()
					clk := clock.NewFake(time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC))
					ctx, cancel := context.WithCancel(bg)
					defer cancel()
					l.reply = func() (string, error) {
						if stop.cut {
							cancel()
						}
						return "", stop.reply
					}
					saved := workflow.Observe(func(o workflow.Observed) {
						if o.Record.Status == journal.StatusRetry || o.Record.Status == journal.StatusSnooze || job && o.Status == workflow.StatusQueued {
							cancel()
						}
					})
					run := func(ctx context.Context, opts ...workflow.InlineOption) (string, error) {
						return workflow.RunInline(ctx, l.flow(job), "42", append(opts, workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(clk))...)
					}
					start := clk.Now()
					if _, err := run(ctx, saved); !errors.Is(err, context.Canceled) || len(l.keys) != 1 {
						t.Fatalf("not stopped: %v, %d tries", err, len(l.keys))
					}
					clk.Advance(start.Add(at.after).Sub(clk.Now())) // a stopped backoff may have moved it
					befores := 0
					out, err := run(bg, workflow.Hook(workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { befores++; return ctx }}))
					if !job && befores != at.tries-1 {
						t.Fatalf("%d Befores for %d tries: nobody is asked about a try that does not start", befores, at.tries-1)
					}
					if len(l.keys) != at.tries {
						t.Fatalf("%d tries, want %d (%v)", len(l.keys), at.tries, err)
					}
					if at.tries == 2 {
						if out != "paid" || err != nil {
							t.Fatal(out, err)
						}
						return
					}
					if err == nil || !strings.Contains(err.Error(), stop.says) || workflow.IsPermanent(err) ||
						!strings.Contains(workflow.NewErrorCodes().Code(err), stop.code) {
						t.Fatalf("the failure: %v", err)
					}

					// A person looked and resets: the same key, and a fresh budget
					// that allows a retry again.
					l.reply = func() (string, error) { return "", broke }
					from := map[bool]string{false: "pay#0", true: journal.FromBody}[job]
					if out, err := run(bg, workflow.ResetFrom(from)); out != "paid" || err != nil || len(l.keys) != 3 {
						t.Fatalf("after the reset: %q %v, %d tries", out, err, len(l.keys))
					}
					if l.keys[1] != l.keys[0] || l.keys[2] != l.keys[0] {
						t.Fatalf("an unknown outcome got a new key: %q", l.keys)
					}
				})
			}
		}
	}
}

// When the next try would start too late, the call fails with the last one, and not when the
// time is over: here 40 minutes after the first try, with an hour given.
func TestATryThatWouldStartTooLateFailsTheCallAtOnce(t *testing.T) {
	broke := errors.New("the connection broke")
	codes := workflow.NewErrorCodes().MustRegister("shop/broke", broke)
	policy := workflow.RetryPolicy{Initial: 40 * time.Minute, Until: time.Hour}
	var tries []time.Time
	clk := clock.NewFake(time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC))
	work := func(context.Context) (string, error) { tries = append(tries, clk.Now()); return "", broke }
	for what, fl := range map[string]workflow.Flow[int, string]{
		"call": workflow.Define("late", func(ctx workflow.Ctx, _ int) (string, error) {
			return workflow.Run(ctx, "pay", work, workflow.Retry(policy))
		}),
		"job": workflow.Define("late", func(ctx workflow.Ctx, _ int) (string, error) { return work(ctx) }, workflow.JobRetry(policy)),
	} {
		tries = nil
		start := clk.Now()
		_, err := workflow.RunInline(bg, fl, 1, workflow.Clock(clk), workflow.WithErrors(codes))
		if !errors.Is(err, broke) || len(tries) != 2 || tries[1].Sub(start) != 40*time.Minute {
			t.Errorf("%s: %v after the tries at %v, want the last error of two", what, err, tries)
		}
		if took := clk.Now().Sub(start); took != 40*time.Minute {
			t.Errorf("%s: failed after %v, want 40m, with the last try", what, took)
		}
	}
}

// A second try that was cut off is an unknown outcome too. How the first ended
// is quoted, and not matched: it says nothing about the second.
func TestALateCutOffQuotesTheLastError(t *testing.T) {
	busy := errors.New("busy")
	for _, job := range []bool{false, true} {
		codes := workflow.NewErrorCodes()
		codes.MustRegister("shop/busy", busy)
		l, st, clk := &late{}, journal.NewMemoryJournal(), clock.NewFake(time.Now())
		ctx, cancel := context.WithCancel(bg)
		l.reply = func() (string, error) {
			l.reply = func() (string, error) { cancel(); return "", busy }
			return "", busy
		}
		opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(clk), workflow.WithErrors(codes)}
		_, _ = workflow.RunInline(ctx, l.flow(job), "42", opts...)
		clk.Advance(72 * time.Hour)
		_, err := workflow.RunInline(bg, l.flow(job), "42", opts...)
		if len(l.keys) != 2 || err == nil || !strings.Contains(err.Error(), "nobody knows whether it acted (the last error: busy)") || errors.Is(err, busy) {
			t.Fatalf("job %v: %d tries, %v", job, len(l.keys), err)
		}
	}
}

// What never began is never late: a job whose host could not read its input,
// and a flow that was stopped before its first call, with a JobRetry that is
// not its policy.
func TestWhatNeverBeganIsNotLate(t *testing.T) {
	l, st, clk := &late{}, journal.NewMemoryJournal(), clock.NewFake(time.Now())
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(clk)}
	locked := &gate{Codec: codec.JSON(), read: func() error { return &journal.MissingKeyError{Need: "seal:k7"} }}
	if _, err := workflow.RunInline(bg, l.flow(true), "42", append(opts, workflow.Store(journal.WithCodec(st, locked)))...); err == nil || len(l.keys) != 0 {
		t.Fatal("the host has no key:", err)
	}
	clk.Advance(2 * time.Hour)
	open := workflow.Store(journal.WithCodec(st, &gate{Codec: codec.JSON()}))
	if out, err := workflow.RunInline(bg, l.flow(true), "42", append(opts, open)...); out != "paid" || err != nil {
		t.Fatalf("%q %v", out, err)
	}

	l, st = &late{}, journal.NewMemoryJournal()
	fl := workflow.Define("flow", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Run(ctx, "pay", l.work) }, workflow.JobRetry(anHour))
	opts = []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("f"), workflow.Clock(clk)}
	ctx, cancel := context.WithCancel(bg)
	stop := workflow.Hook(workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { cancel(); return ctx }})
	if _, err := workflow.RunInline(ctx, fl, "42", append(opts, stop)...); !errors.Is(err, context.Canceled) || len(l.keys) != 0 {
		t.Fatal(err, l.keys)
	}
	clk.Advance(5 * time.Hour)
	if out, err := workflow.RunInline(bg, fl, "42", opts...); out != "paid" || err != nil {
		t.Fatalf("%q %v", out, err)
	}
}

// A JobRetry is not the policy of a flow that has made its call, also when the
// run was stopped once before it: the wait after the call may take days.
func TestAFlowIsNoLateJobAfterItsCall(t *testing.T) {
	l, st, clk := &late{}, journal.NewMemoryJournal(), clock.NewFake(time.Now())
	ctx, cancel := context.WithCancel(bg)
	first, yes := true, workflow.NewSignal[string]("yes")
	fl := workflow.Define("flow", func(ctx workflow.Ctx, _ string) (string, error) {
		if first {
			first = false
			cancel()
			return "", ctx.Err()
		}
		out, err := workflow.Run(ctx, "pay", l.work)
		if err != nil {
			return "", err
		}
		_, err = workflow.Wait(ctx, "yes", yes)
		return out, err
	}, workflow.JobRetry(anHour), workflow.Accepts(yes))
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("f"), workflow.Clock(clk)}
	if _, err := workflow.RunInline(ctx, fl, "42", opts...); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := workflow.RunInline(bg, fl, "42", opts...); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	clk.Advance(5 * time.Hour)
	say := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"yes"`), nil })
	if out, err := workflow.RunInline(bg, fl, "42", append(opts, say)...); out != "paid" || err != nil || len(l.keys) != 1 {
		t.Fatalf("%q %v, %d tries", out, err, len(l.keys))
	}
}

// A job's bound is read when its body is about to start, not when the pass
// began: opening the input may take long.
func TestASlowCodecMakesAJobLate(t *testing.T) {
	l, clk := &late{reply: func() (string, error) { return "", errors.New("busy") }}, clock.NewFake(time.Now())
	n := 0
	slow := &gate{Codec: codec.JSON(), read: func() error {
		if n++; n > 1 {
			clk.Advance(2 * time.Hour)
		}
		return nil
	}}
	st := journal.WithCodec(journal.NewMemoryJournal(), slow)
	if _, err := workflow.RunInline(bg, l.flow(true), "42", workflow.Clock(clk), workflow.Store(st)); err == nil || !strings.Contains(err.Error(), "busy") || len(l.keys) != 1 {
		t.Fatalf("%d tries, %v", len(l.keys), err)
	}
}

// gate is the plain codec behind a step of the test's own.
type gate struct {
	journal.Codec
	read func() error
}

func (g *gate) Name() string { return "gate" }

func (g *gate) Unmarshal(ctx context.Context, info journal.CodecInfo, b []byte, v any) error {
	if g.read != nil && info.Payload == journal.PayloadInput {
		if err := g.read(); err != nil {
			return err
		}
	}
	return g.Codec.Unmarshal(ctx, info, b, v)
}

// A retry with no saved error is no store's of ours. It still ends with words,
// and with no definite no.
func TestALateRetryWithNoSavedErrorSaysSo(t *testing.T) {
	l, st, clk := &late{reply: func() (string, error) { return "", errors.New("busy") }}, journal.NewMemoryJournal(), clock.NewFake(time.Now())
	ctx, cancel := context.WithCancel(bg)
	saved := workflow.Observe(func(o workflow.Observed) {
		if o.Record.Status == journal.StatusRetry {
			cancel()
		}
	})
	opts := []workflow.InlineOption{workflow.RunIDOf("r"), workflow.Clock(clk)}
	_, _ = workflow.RunInline(ctx, l.flow(false), "42", append(opts, workflow.Store(st), saved)...)
	clk.Advance(72 * time.Hour)
	_, err := workflow.RunInline(bg, l.flow(false), "42", append(opts, workflow.Store(noErrs{st}))...)
	if err == nil || !strings.Contains(err.Error(), "nobody saved why the last one failed") || workflow.IsPermanent(err) || len(l.keys) != 1 {
		t.Fatalf("%d tries, %v", len(l.keys), err)
	}
}

// An error without words still has its code: the failure matches it.
func TestALateErrorWithoutWordsKeepsItsCode(t *testing.T) {
	silent := errors.New("")
	codes := workflow.NewErrorCodes().MustRegister("shop/silent", silent)
	for _, job := range []bool{false, true} {
		l, st, clk := &late{reply: func() (string, error) { return "", silent }}, journal.NewMemoryJournal(), clock.NewFake(time.Now())
		ctx, cancel := context.WithCancel(bg)
		opts := []workflow.InlineOption{workflow.RunIDOf("r"), workflow.Clock(clk), workflow.WithErrors(codes), workflow.Store(st)}
		saved := workflow.Observe(func(o workflow.Observed) {
			if o.Record.Status == journal.StatusRetry || job && o.Status == workflow.StatusQueued {
				cancel()
			}
		})
		_, _ = workflow.RunInline(ctx, l.flow(job), "42", append(opts, saved)...)
		clk.Advance(72 * time.Hour)
		_, err := workflow.RunInline(bg, l.flow(job), "42", opts...)
		if !errors.Is(err, silent) || workflow.IsPermanent(err) || len(l.keys) != 1 {
			t.Fatalf("job %v: %d tries, %v", job, len(l.keys), err)
		}
	}
}

type noErrs struct{ journal.InlineStore }

func (s noErrs) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	snap, err := s.InlineStore.Snapshot(ctx, run)
	for i := range snap.Records {
		snap.Records[i].Err = nil
	}
	return snap, err
}

// A Before that blocks past the bound: the try does not start, and its After
// gets the failure once. A first try is never late, however long it is asked.
func TestABeforeMayBlockPastUntil(t *testing.T) {
	for _, first := range []bool{true, false} {
		l, clk := &late{reply: func() (string, error) { return "", errors.New("busy") }}, clock.NewFake(time.Now())
		var befores, afters int
		hook := workflow.Hook(workflow.Hooks{
			Before: func(ctx context.Context, _ workflow.CallInfo) context.Context {
				if befores++; first == (befores == 1) {
					clk.Advance(2 * time.Hour)
				}
				return ctx
			},
			After: func(context.Context, workflow.CallInfo, workflow.CallResult) { afters++ },
		})
		out, err := workflow.RunInline(bg, l.flow(false), "42", workflow.Clock(clk), hook)
		if befores != 2 || afters != 2 {
			t.Fatalf("%d Befores, %d Afters", befores, afters)
		}
		if first && (out != "paid" || len(l.keys) != 2) || !first && (err == nil || !strings.Contains(err.Error(), "busy") || len(l.keys) != 1) {
			t.Fatalf("first %v: %q %v, %d tries", first, out, err, len(l.keys))
		}
	}
}

// A call that finished is never touched, and neither is a job's new attempt by
// the errors of the one before.
func TestUntilTouchesOnlyWhatWouldRun(t *testing.T) {
	l, st, clk := &late{}, journal.NewMemoryJournal(), clock.NewFake(time.Now())
	l.reply = func() (string, error) {
		l.reply = func() (string, error) { return "", workflow.Permanent(errors.New("declined")) }
		return "", errors.New("busy")
	}
	ctx, cancel := context.WithCancel(bg)
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(clk)}
	_, _ = workflow.RunInline(ctx, l.flow(true), "42", opts...)
	l.reply = func() (string, error) { cancel(); return "", errors.New("stopped") }
	_, _ = workflow.RunInline(ctx, l.flow(true), "42", append(opts, workflow.ResetFrom(journal.FromBody))...)
	clk.Advance(72 * time.Hour)
	if _, err := workflow.RunInline(bg, l.flow(true), "42", opts...); err == nil || !strings.Contains(err.Error(), "nobody knows") ||
		strings.Contains(err.Error(), "busy") || len(l.keys) != 3 {
		t.Fatalf("%v, %d tries", err, len(l.keys))
	}

	l, st = &late{}, journal.NewMemoryJournal()
	go_ := workflow.NewSignal[string]("go")
	fl := workflow.Define("done", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "pay", keyedAct("pay", func(ctx context.Context, _ string) (string, error) { return l.work(ctx) }), in)
		if err != nil {
			return "", err
		}
		_, err = workflow.Wait(ctx, "go", go_)
		return out, err
	}, workflow.Retry(anHour), workflow.Accepts(go_))
	opts = []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("d"), workflow.Clock(clk)}
	if _, err := workflow.RunInline(bg, fl, "42", opts...); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	clk.Advance(72 * time.Hour)
	yes := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"yes"`), nil })
	if out, err := workflow.RunInline(bg, fl, "42", append(opts, yes)...); out != "paid" || err != nil || len(l.keys) != 1 {
		t.Fatalf("%q %v, %d tries", out, err, len(l.keys))
	}
}
