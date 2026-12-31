package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

// A panic in a deferred function fails the run, also when the body had already
// handed over to its next generation, or parked.
func TestPanicInADeferAfterTheBody(t *testing.T) {
	self := workflow.Ref[int, string]("f")
	sig := workflow.NewSignal[string]("go")
	for name, leave := range map[string]func(ctx workflow.Ctx) error{
		"continued": func(ctx workflow.Ctx) error { return self.ContinueAsNew(ctx, 1) },
		"parked":    func(ctx workflow.Ctx) error { _, err := workflow.Wait(ctx, "w", sig); return err },
	} {
		t.Run(name, func(t *testing.T) {
			fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (string, error) {
				if n == 1 {
					return "second", nil
				}
				defer func() { panic("lost") }()
				return "", leave(ctx)
			}, workflow.Accepts(sig))
			out, err := workflow.RunInline(bg, fl, 0)
			var re *workflow.RunError
			if !errors.As(err, &re) || re.Status != workflow.StatusFailed || !strings.Contains(err.Error(), "lost") {
				t.Fatalf("%q %v", out, err)
			}
		})
	}
}

type apiError struct{ status int }

func (e *apiError) Error() string { return fmt.Sprintf("api %d", e.status) } // panics on a nil pointer

// An error whose Error method panics (a typed nil) is a panic in the action:
// one failed try, retried under the call's policy, with its After.
func TestAnErrorThatPanics(t *testing.T) {
	n, befores, afters := 0, 0, 0
	var firstErr string
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) {
			n++
			if n == 1 {
				var e *apiError
				return "", e
			}
			return "paid", nil
		}), "x", workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
	})
	h := workflow.Hooks{
		Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { befores++; return ctx },
		After: func(_ context.Context, _ workflow.CallInfo, r workflow.CallResult) {
			afters++
			if afters == 1 && r.Err != nil {
				firstErr = r.Err.Error()
			}
		},
	}
	out, err := workflow.RunInline(bg, fl, "x", workflow.Hook(h))
	if out != "paid" || err != nil || n != 2 || befores != 2 || afters != 2 || !strings.Contains(firstErr, "panic in the call") {
		t.Fatalf("%q %v: %d tries, %d Befores, %d Afters, first %q", out, err, n, befores, afters, firstErr)
	}
}

// panicErr panics in the one method named: the methods the core reads an error by.
type panicErr struct{ which string }

func (e panicErr) at(m string) {
	if e.which == m {
		boom("err " + m)
	}
}
func (e panicErr) Error() string   { e.at("Error"); return "bad" }
func (e panicErr) Unwrap() error   { e.at("Unwrap"); return nil }
func (e panicErr) Is(error) bool   { e.at("Is"); return false }
func (e panicErr) As(any) bool     { e.at("As"); return false }
func (e panicErr) Permanent() bool { e.at("Permanent"); return false }
func (e panicErr) Temporary() bool { e.at("Temporary"); return false }

var errMethods = []string{"Error", "Unwrap", "Is", "As", "Permanent"}

// panicJSON misbehaves in its own JSON methods: How is "panic", or the method of
// the error it returns that panics. Out is for encoding, In for decoding.
type panicJSON struct{ Out, In string }

func (v panicJSON) MarshalJSON() ([]byte, error) {
	switch v.Out {
	case "":
		return json.Marshal(map[string]string{"In": v.In})
	case "panic":
		boom("MarshalJSON")
	}
	return nil, panicErr{v.Out}
}

func (v *panicJSON) UnmarshalJSON(b []byte) error {
	var m map[string]string
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	switch v.In = m["In"]; v.In {
	case "":
		return nil
	case "panic":
		boom("UnmarshalJSON")
	}
	return panicErr{v.In}
}

type panicText struct{}

func (panicText) MarshalText() ([]byte, error) { boom("MarshalText"); return nil, nil }

type panicZeroer struct{ N int }

func (panicZeroer) IsZero() bool { boom("IsZero"); return false }

type panicZero struct {
	Z panicZeroer `json:",omitzero"`
}

// selfPanic is a panic value whose own Error method panics with itself.
type selfPanic struct{}

func (p selfPanic) Error() string { panic(p) }

func allBooms() (n int64) {
	booms.Range(func(k, _ any) bool { n += boomed(k.(string)); return true })
	return n
}

// flowEnd is one run of a row: what came back, and what the store kept.
type flowEnd struct {
	out           string
	err           error
	raised        any
	view          journal.View
	before, after int
	st            journal.InlineStore
}

func runOnce(fl workflow.Flow[string, string], opts ...workflow.InlineOption) (r flowEnd) {
	r.st = journal.NewMemoryJournal()
	return runOn(r.st, fl, opts...)
}

func runOn(st journal.InlineStore, fl workflow.Flow[string, string], opts ...workflow.InlineOption) (r flowEnd) {
	r.st = st
	h := workflow.Hook(workflow.Hooks{
		Before: func(c context.Context, _ workflow.CallInfo) context.Context { r.before++; return c },
		After:  func(context.Context, workflow.CallInfo, workflow.CallResult) { r.after++ },
	})
	func() {
		defer func() { r.raised = recover() }()
		r.out, r.err = workflow.RunInline(bg, fl, "x", append([]workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r"), h}, opts...)...)
	}()
	r.view, _ = st.View(bg, "r")
	return r
}

// clean fails when a panic reached the caller, a record or the run is left
// running, or a try did not get its one After.
func (r flowEnd) clean(t *testing.T) flowEnd {
	t.Helper()
	if r.raised != nil {
		t.Fatalf("a panic reached the caller: %v", r.raised)
	}
	return r.settled(t)
}

func (r flowEnd) settled(t *testing.T) flowEnd {
	t.Helper()
	if r.view.Status == journal.RunRunning {
		t.Fatalf("the run is left running")
	}
	for _, rec := range r.view.Records {
		if rec.Status == journal.StatusRunning {
			t.Fatalf("%s is left running (run %s, %v)", rec.Key, r.view.Status, firstLine(r.err))
		}
	}
	if r.before != r.after {
		t.Fatalf("%d Befores, %d Afters", r.before, r.after)
	}
	return r
}

func firstLine(err error) string { s, _, _ := strings.Cut(fmt.Sprint(err), "\n"); return s }

func (r flowEnd) ends(t *testing.T, want journal.RunStatus, is error) {
	t.Helper()
	r.clean(t)
	if r.view.Status != want || is != nil && !errors.Is(r.err, is) {
		t.Fatalf("the run ended %s (%s), want %s and %v", r.view.Status, firstLine(r.err), want, is)
	}
}

func bodyFlow(body func(workflow.Ctx) (string, error), opts ...workflow.DefineOption) workflow.Flow[string, string] {
	return workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { return body(ctx) }, opts...)
}

// refused is a host call or option outside any run.
func refused(t *testing.T, name string, is error, fn func() error) {
	t.Helper()
	defer func() {
		if v := recover(); v != nil {
			t.Fatalf("%s: a panic reached the caller: %v", name, v)
		}
	}()
	if err := fn(); !errors.Is(err, is) {
		t.Fatalf("%s: %v, want %v", name, err, is)
	}
}

type (
	typedErr      struct{ N int }
	encodeErr     struct{ N int }
	sentinelErr   struct{}
	wrapsSentinel struct{}
)

func (typedErr) Error() string                 { return "typed" }
func (*typedErr) UnmarshalJSON([]byte) error   { boom("typed UnmarshalJSON"); return nil }
func (encodeErr) Error() string                { return "enc" }
func (encodeErr) MarshalJSON() ([]byte, error) { boom("enc MarshalJSON"); return nil, nil }
func (sentinelErr) Error() string              { return "sentinel" }
func (sentinelErr) Is(error) bool              { boom("sentinel Is"); return false }

// wrapsSentinel matches the sentinel by type, without comparing it.
func (wrapsSentinel) Error() string        { return "wrapped" }
func (wrapsSentinel) Is(target error) bool { _, ok := target.(sentinelErr); return ok }

// panicErrStore is host code whose error misbehaves.
type panicErrStore struct {
	journal.InlineStore
	key   string
	which string
}

func (h panicErrStore) Put(c context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	if recs[0].Key == h.key && recs[0].Status == journal.StatusDone {
		return panicErr{h.which}
	}
	return h.InlineStore.Put(c, run, l, recs...)
}

// panicErrCodec does not seal the output of d#0; with "none" it works.
type panicErrCodec struct{ which string }

func (panicErrCodec) Name() string { return "misbehaves" }
func (c panicErrCodec) Marshal(_ context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if c.which != "none" && i.Key == "d#0" && i.Payload == journal.PayloadOutput {
		return nil, panicErr(c)
	}
	return json.Marshal(v)
}
func (panicErrCodec) Unmarshal(_ context.Context, _ workflow.CodecInfo, b []byte, v any) error {
	return json.Unmarshal(b, v)
}

// cancellingCodec is a codec during whose work the run's ctx is cancelled.
type cancellingCodec struct {
	panicErrCodec
	cancel context.CancelCauseFunc
	how    string
}

func (c cancellingCodec) Marshal(ctx context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if i.Key == "d#0" {
		c.cancel(panicErr{c.how})
		return nil, errors.New("stopped")
	}
	return c.panicErrCodec.Marshal(ctx, i, v)
}

type panicEqual struct{ N int }

func (panicEqual) Equal(panicEqual) bool { boom("Equal"); return false }

// One row per place the core runs app or host code on a value or an error. In
// each, the code panics, or returns an error whose own method does: no panic of
// app code reaches the caller, nothing is left running, every try has its one
// After, and the run ends as the list says.
func TestNoAppCodePanicEscapes(t *testing.T) {
	hows := append([]string{"panic"}, errMethods...)
	each := func(fn func(t *testing.T, how string)) func(*testing.T) {
		return func(t *testing.T) {
			for _, how := range hows {
				t.Run(how, func(t *testing.T) {
					before := allBooms()
					if fn(t, how); !t.Failed() && allBooms() == before {
						t.Fatal("nothing panicked: the row proves nothing")
					}
				})
			}
		}
	}
	echo := workflow.Define("kid", func(_ workflow.Ctx, in panicJSON) (string, error) { return "ok", nil })
	sig := workflow.NewSignal[panicJSON]("s")
	rows := map[string]func(*testing.T){
		"encode/input of Do, Call, Spawn, ContinueAsNew, Event": each(func(t *testing.T, how string) {
			bad := panicJSON{Out: how}
			var self workflow.Flow[panicJSON, string]
			for name, body := range map[string]func(workflow.Ctx) (string, error){
				"do": func(c workflow.Ctx) (string, error) {
					_, err := workflow.Do(c, "d", echoAct[panicJSON]("act"), bad)
					return "", err
				},
				"call": func(c workflow.Ctx) (string, error) { return workflow.Call(c, "d", echo, bad) },
				"spawn": func(c workflow.Ctx) (string, error) {
					_, err := workflow.Spawn(c, "d", echo, []panicJSON{bad})
					return "", err
				},
				"next": func(c workflow.Ctx) (string, error) { return "", self.ContinueAsNew(c, bad) },
				"event": func(c workflow.Ctx) (string, error) {
					return "", workflow.Event(c, "e", "m", workflow.Attrs(slog.Any("v", bad)))
				},
			} {
				self = workflow.Ref[panicJSON, string]("f")
				r := runOnce(bodyFlow(body)).clean(t)
				if r.view.Status != journal.RunFailed || !errors.Is(r.err, workflow.ErrMisuse) {
					t.Errorf("%s: %s, %s", name, r.view.Status, firstLine(r.err))
				}
			}
		}),
		"encode/input of Start, Send, WithSignal, Schedule, RunInline": each(func(t *testing.T, how string) {
			bad, h := panicJSON{Out: how}, newHost()
			refused(t, "Start", workflow.ErrMisuse, func() error { _, err := echo.Start(bg, h, bad); return err })
			refused(t, "Send", workflow.ErrMisuse, func() error { return workflow.Send(bg, h, workflow.RunRef{ID: "r"}, sig, bad) })
			refused(t, "WithSignal", workflow.ErrMisuse, func() error { _, err := echo.Start(bg, h, panicJSON{}, workflow.WithSignal(sig, bad)); return err })
			refused(t, "Schedule", workflow.ErrMisuse, func() error { return workflow.Schedule(echo, "n", cron.Spec{Expr: "* * * * *"}, bad).Err() })
			refused(t, "RunInline", workflow.ErrMisuse, func() error { _, err := workflow.RunInline(bg, echo, bad); return err })
			if len(h.starts)+len(h.deliveries) != 0 {
				t.Fatal("something was started or sent")
			}
		}),
		"encode/MarshalText and IsZero": func(t *testing.T) {
			for _, v := range []any{panicText{}, panicZero{}, &panicZero{}} {
				r := runOnce(bodyFlow(func(c workflow.Ctx) (string, error) {
					_, err := workflow.Run(c, "d", func(context.Context) (any, error) { return v, nil })
					if err == nil {
						return "", errors.New("saved")
					}
					return "fallback", nil
				}))
				if r.clean(t); r.out != "fallback" {
					t.Errorf("%T: %q %s", v, r.out, firstLine(r.err))
				}
			}
		},
		"encode/a call's result": each(func(t *testing.T, how string) {
			ran := 0
			r := runOnce(bodyFlow(func(c workflow.Ctx) (string, error) {
				_, err := workflow.Do(c, "d", plainAct("act", func(context.Context, string) (panicJSON, error) { ran++; return panicJSON{Out: how}, nil }), "x",
					workflow.Retry(workflow.RetryPolicy{Attempts: 3}))
				var ce *workflow.CallError
				if !errors.As(err, &ce) || ce.Call() != "d#0" {
					return "", fmt.Errorf("the body got %w", err)
				}
				return "fallback", nil
			}))
			r.ends(t, journal.RunDone, nil)
			if rec := r.view.Records[0]; r.out != "fallback" || ran != 1 || rec.Status != journal.StatusFailed || rec.Definite || rec.Tries != 1 {
				t.Fatalf("%q, ran %d times, record %+v", r.out, ran, rec)
			}
		}),
		"encode/the body's output": each(func(t *testing.T, how string) {
			n := 0
			for name, first := range map[string]func(workflow.Ctx) error{
				"job": func(workflow.Ctx) error { return nil },
				"flow": func(c workflow.Ctx) error {
					_, err := workflow.Do(c, "d", echoAct[string]("act"), "x")
					return err
				},
			} {
				n = 0
				fl := workflow.Define("f", func(c workflow.Ctx, _ string) (panicJSON, error) {
					n++
					return panicJSON{Out: how}, first(c)
				}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3}))
				st := journal.NewMemoryJournal()
				_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
				v, _ := st.View(bg, "r")
				if v.Status != journal.RunFailed || err == nil || n != 1 {
					t.Errorf("%s: %s after %d tries, %s", name, v.Status, n, firstLine(err))
				}
			}
		}),
		"encode/Progress": each(func(t *testing.T, how string) {
			var perr error
			r := runOnce(bodyFlow(func(c workflow.Ctx) (string, error) {
				perr = workflow.Progress(c, panicJSON{Out: how})
				return "ok", nil
			}))
			if r.ends(t, journal.RunDone, nil); perr == nil {
				t.Fatal("Progress took it")
			}
		}),
		"encode/a registered error type": func(t *testing.T) {
			codes := workflow.NewErrorCodes()
			if err := workflow.RegisterErrorType[encodeErr](codes, "rev/e"); err != nil {
				t.Fatal(err)
			}
			r := runOnce(bodyFlow(func(workflow.Ctx) (string, error) { return "", encodeErr{1} }), workflow.WithErrors(codes))
			r.ends(t, journal.RunFailed, nil)
			var re *workflow.RunError
			if !errors.As(r.err, &re) || re.Code != "rev/e" {
				t.Fatalf("the code is lost: %+v", re)
			}
		},
		"decode/the run's input": each(func(t *testing.T, how string) {
			in := panicJSON{In: how}
			st := journal.NewMemoryJournal()
			refused(t, "RunInline", workflow.ErrChanged, func() error {
				_, err := workflow.RunInline(bg, echo, in, workflow.Store(st), workflow.RunIDOf("r"))
				return err
			})
			if v, _ := st.View(bg, "r"); v.Status != journal.RunChanged {
				t.Fatalf("the run is %s", v.Status)
			}
			b, _ := json.Marshal(in)
			refused(t, "CheckInput", workflow.ErrDecode, func() error { return echo.CheckInput(b) })
			refused(t, "LimitKeys", workflow.ErrDecode, func() error {
				_, err := echo.LimitBy(1, func(panicJSON) string { return "k" }).LimitKeys(b)
				return err
			})
		}),
		"decode/an action's own input": each(func(t *testing.T, how string) {
			runOnce(bodyFlow(func(c workflow.Ctx) (string, error) {
				_, err := workflow.Do(c, "d", echoAct[panicJSON]("act"), panicJSON{In: how})
				return "", err
			})).ends(t, journal.RunFailed, workflow.ErrMisuse)
		}),
		"decode/a saved result": each(func(t *testing.T, how string) {
			r := runOnce(bodyFlow(func(c workflow.Ctx) (string, error) {
				_, err := workflow.Run(c, "d", func(context.Context) (panicJSON, error) { return panicJSON{In: how}, nil })
				return "", err
			}))
			r.ends(t, journal.RunChanged, workflow.ErrChanged)
			if rec := r.view.Records[0]; rec.Status != journal.StatusDone { // the work ran and is kept for a fixed deploy
				t.Fatalf("the record is %s", rec.Status)
			}
		}),
		"decode/a child's result": each(func(t *testing.T, how string) {
			kid := workflow.Define("kid", func(workflow.Ctx, string) (panicJSON, error) { return panicJSON{In: how}, nil })
			r := runOnce(bodyFlow(func(c workflow.Ctx) (string, error) { _, err := workflow.Call(c, "d", kid, "x"); return "", err }))
			if r.raised != nil || !errors.Is(r.err, workflow.ErrChanged) || r.view.Status != journal.RunChanged || r.view.Records[0].Status != journal.StatusWaiting {
				t.Fatalf("raised %v, %s, run %s, record %s", r.raised, firstLine(r.err), r.view.Status, r.view.Records[0].Status)
			}
		}),
		"decode/a signal": each(func(t *testing.T, how string) {
			fl := bodyFlow(func(c workflow.Ctx) (string, error) { _, err := workflow.Wait(c, "w", sig); return "ok", err }, workflow.Accepts(sig))
			b, _ := json.Marshal(panicJSON{In: how})
			refused(t, "CheckSignal", workflow.ErrDecode, func() error { return fl.CheckSignal("s", b) })
			r := runOnce(fl)
			if !errors.Is(r.err, workflow.ErrWaiting) {
				t.Fatal(r.err)
			}
			if _, err := r.st.Deliver(bg, "r", journal.Record{ID: "s", Output: b, Codec: journal.JSONCodec, At: time.Now().Add(-time.Second)}); err != nil {
				t.Fatal(err)
			}
			runOn(r.st, fl).ends(t, journal.RunChanged, workflow.ErrChanged)
		}),
		"decode/the output for the caller": each(func(t *testing.T, how string) {
			fl := workflow.Define("f", func(workflow.Ctx, string) (panicJSON, error) { return panicJSON{In: how}, nil })
			refused(t, "RunInline", workflow.ErrDecode, func() error { _, err := workflow.RunInline(bg, fl, "x"); return err })
			h := newHost()
			b, _ := json.Marshal(panicJSON{In: how})
			h.outcome = workflow.Outcome{Status: workflow.StatusDone, Output: b}
			refused(t, "Result", workflow.ErrDecode, func() error { _, err := fl.Attach(h, workflow.RunRef{ID: "r"}).Result(bg); return err })
		}),
		"decode/a registered error type": func(t *testing.T) {
			codes := workflow.NewErrorCodes()
			if err := workflow.RegisterErrorType[typedErr](codes, "rev/t"); err != nil {
				t.Fatal(err)
			}
			checkRebuilt(t, codes, typedErr{1})
		},
		"match/a registered sentinel": func(t *testing.T) {
			checkRebuilt(t, workflow.NewErrorCodes().MustRegister("rev/s", sentinelErr{}), wrapsSentinel{})
		},
		"error/the cancel's cause": func(t *testing.T) {
			for _, how := range errMethods {
				ctx, cancel := context.WithCancelCause(bg)
				st, afters := journal.NewMemoryJournal(), 0
				fl := bodyFlow(func(c workflow.Ctx) (string, error) {
					return workflow.Do(c, "d", keyedAct("a", func(context.Context, string) (string, error) { cancel(panicErr{how}); return "", errors.New("e") }), "x")
				})
				func() {
					defer func() {
						if v := recover(); v != nil {
							t.Errorf("%s: a panic reached the caller: %v", how, v)
						}
					}()
					h := workflow.Hooks{After: func(context.Context, workflow.CallInfo, workflow.CallResult) { afters++ }}
					_, err := workflow.RunInline(ctx, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Hook(h))
					if err == nil {
						t.Errorf("%s: no error", how)
					}
				}()
				if v, _ := st.View(bg, "r"); v.Status != journal.RunQueued || afters != 1 { // given back, as for any cause
					t.Errorf("%s: the run is %s, %d Afters", how, v.Status, afters)
				}
				// The same cancel inside a child: its cause comes back to the parent's
				// pass through the Starter.
				ctx, cancel = context.WithCancelCause(bg)
				kid := workflow.Define("kid", func(c workflow.Ctx, _ string) (string, error) {
					return workflow.Do(c, "d", keyedAct("a", func(context.Context, string) (string, error) { cancel(panicErr{how}); return "", errors.New("e") }), "x")
				})
				family := journal.NewMemoryJournal()
				func() {
					defer func() {
						if v := recover(); v != nil {
							t.Errorf("%s, in a child: a panic reached the caller: %v", how, v)
						}
					}()
					_, _ = workflow.RunInline(ctx, bodyFlow(func(c workflow.Ctx) (string, error) {
						return workflow.Call(c, "k", kid, "x")
					}), "x", workflow.Store(family), workflow.RunIDOf("r"))
				}()
				if v, _ := family.View(bg, "r"); v.Status != journal.RunQueued {
					t.Errorf("%s, in a child: the parent is %s", how, v.Status)
				}
				// The same cancel while the codec seals the input: the core reads the
				// cause on the body's own goroutine.
				ctx, cancel = context.WithCancelCause(bg)
				sealing := journal.WithCodec(journal.NewMemoryJournal(), cancellingCodec{cancel: cancel, how: how})
				func() {
					defer func() {
						if v := recover(); v != nil {
							t.Errorf("%s, sealing: a panic reached the caller: %v", how, v)
						}
					}()
					_, _ = workflow.RunInline(ctx, fl, "x", workflow.Store(sealing), workflow.RunIDOf("r"))
				}()
				if v, _ := sealing.View(bg, "r"); v.Status != journal.RunQueued {
					t.Errorf("%s, sealing: the run is %s", how, v.Status)
				}
			}
		},
		"host/an error of the store or the codec": func(t *testing.T) {
			for _, how := range append([]string{"Temporary"}, errMethods...) {
				fl := bodyFlow(func(c workflow.Ctx) (string, error) { return workflow.Do(c, "d", echoAct[string]("act"), "x") })
				mem := journal.NewMemoryJournal()
				for name, st := range map[string]journal.InlineStore{
					"store": panicErrStore{journal.NewMemoryJournal(), "d#0", how}, "codec": journal.WithCodec(mem, panicErrCodec{how}),
				} {
					r := runOn(st, fl)
					// A bug of the host: the run is given back with its call to
					// run again, and the host sees its panic.
					if r.raised == nil || r.view.Status != journal.RunQueued || r.before != r.after {
						t.Errorf("%s, %s: raised %v, run %s (%s), %d Befores, %d Afters", name, how, r.raised, r.view.Status, firstLine(r.err), r.before, r.after)
					}
				}
				// Once the codec works, the same run goes on.
				if r := runOn(journal.WithCodec(mem, panicErrCodec{"none"}), fl); r.out != "x" || r.raised != nil {
					t.Errorf("%s, again: %q %s %v", how, r.out, firstLine(r.err), r.raised)
				}
			}
		},
		"text/a panic value that panics": func(t *testing.T) {
			bad := func() (string, error) { boomQuiet("panic value"); panic(selfPanic{}) }
			r := runOnce(bodyFlow(func(c workflow.Ctx) (string, error) {
				_, err := workflow.Do(c, "d", keyedAct("a", func(context.Context, string) (string, error) { return bad() }), "x")
				if err == nil {
					return "", errors.New("no error")
				}
				return bad()
			}))
			r.ends(t, journal.RunFailed, nil)
		},
		"limit/a key function": func(t *testing.T) {
			fl := bodyFlow(func(workflow.Ctx) (string, error) { return "", nil }).LimitBy(1, func(string) string { boom("key"); return "" })
			refused(t, "LimitKeys", workflow.ErrMisuse, func() error { _, err := fl.LimitKeys([]byte(`"x"`)); return err })
		},
		"compare/Equal, in tests": func(t *testing.T) {
			fl := bodyFlow(func(c workflow.Ctx) (string, error) {
				v, err := workflow.Do(c, "d", echoAct[panicEqual]("act"), panicEqual{7})
				return fmt.Sprint(v.N), err
			})
			if out, err := workflowtest.Check(t, fl, "x"); out != "7" || err != nil {
				t.Fatalf("%q %v", out, err)
			}
		},
	}
	for name, row := range rows {
		t.Run(name, func(t *testing.T) {
			before := allBooms()
			if row(t); !t.Failed() && allBooms() == before {
				t.Fatal("nothing panicked: the row proves nothing")
			}
		})
	}
}

// boomQuiet counts a panic its caller raises itself.
func boomQuiet(m string) {
	defer func() { _ = recover() }()
	boom(m)
}

// checkRebuilt returns err from a job, a flow's call and a child: each time the
// error is rebuilt from what was saved.
func checkRebuilt(t *testing.T, codes *workflow.ErrorCodes, bad error) {
	t.Helper()
	job := bodyFlow(func(workflow.Ctx) (string, error) { return "", bad })
	runOnce(job, workflow.WithErrors(codes)).ends(t, journal.RunFailed, nil)
	kid := workflow.Define("kid", func(workflow.Ctx, string) (string, error) { return "", bad })
	for name, call := range map[string]func(workflow.Ctx) (string, error){
		"child": func(c workflow.Ctx) (string, error) { return workflow.Call(c, "d", kid, "x") },
		"call": func(c workflow.Ctx) (string, error) {
			return workflow.Do(c, "d", keyedAct("a", func(context.Context, string) (string, error) { return "", bad }), "x")
		},
	} {
		r := runOnce(bodyFlow(func(c workflow.Ctx) (string, error) {
			if _, err := call(c); err == nil {
				return "", errors.New("no error")
			}
			return "handled", nil
		}), workflow.WithErrors(codes))
		if r.clean(t); r.out != "handled" || r.view.Status != journal.RunDone {
			t.Errorf("%s: %q, %s, %s", name, r.out, r.view.Status, firstLine(r.err))
		}
	}
}

// unsealable is a codec that cannot take d's input.
type unsealable struct{}

func (unsealable) Name() string { return "u" }
func (unsealable) Marshal(_ context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if i.Key == "d#0" && i.Payload == journal.PayloadInput {
		return nil, errors.New("too big to seal")
	}
	return json.Marshal(v)
}
func (unsealable) Unmarshal(_ context.Context, _ workflow.CodecInfo, b []byte, v any) error {
	return json.Unmarshal(b, v)
}

// json.Marshal and json.Unmarshal run a value's own methods, so the package
// calls them in one place each, where a panic is caught.
func TestOneJSONDoor(t *testing.T) {
	entries, err := os.ReadDir("../..")
	if err != nil {
		t.Fatal(err)
	}
	var calls []string
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), "../../"+e.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fn, func(n ast.Node) bool {
				if s, ok := n.(*ast.SelectorExpr); ok && slices.Contains([]string{"Marshal", "MarshalIndent", "Unmarshal", "NewEncoder"}, s.Sel.Name) {
					if x, ok := s.X.(*ast.Ident); ok && x.Name == "json" {
						calls = append(calls, fn.Name.Name+" "+s.Sel.Name)
					}
				}
				return true
			})
		}
	}
	slices.Sort(calls)
	if got := strings.Join(calls, ", "); got != "marshal Marshal, unmarshal Unmarshal" {
		t.Fatalf("encoding/json is called in: %s", got)
	}
}

// lateErr answers until its nth read, then panics: no read outside readSafely
// is left, whichever it is.
type lateErr struct{ left *int }

func (e lateErr) read() {
	if *e.left--; *e.left == 0 {
		boom("late")
	}
}
func (e lateErr) Error() string { e.read(); return "late" }
func (e lateErr) Unwrap() error { e.read(); return nil }
func (e lateErr) Is(error) bool { e.read(); return false }
func (e lateErr) As(any) bool   { e.read(); return false }

func TestACauseThatPanicsLate(t *testing.T) {
	for _, fails := range []bool{true, false} {
		for n := 1; ; n++ {
			left := n
			ctx, cancel := context.WithCancelCause(bg)
			st := journal.NewMemoryJournal()
			fl := bodyFlow(func(c workflow.Ctx) (string, error) {
				return workflow.Do(c, "d", keyedAct("a", func(context.Context, string) (string, error) {
					cancel(lateErr{&left})
					if fails {
						return "", errors.New("e")
					}
					return "ok", nil
				}), "x")
			})
			func() {
				defer func() {
					if v := recover(); v != nil {
						t.Errorf("read %d: a panic reached the caller: %v", n, v)
					}
				}()
				_, _ = workflow.RunInline(ctx, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
			}()
			if v, _ := st.View(bg, "r"); v.Status == journal.RunRunning {
				t.Errorf("read %d: the run is left running", n)
			}
			if left > 0 { // it was never read that often
				if n < 50 {
					t.Fatalf("only %d reads", n)
				}
				break
			}
			if n > 5000 {
				t.Fatal("no end")
			}
		}
	}
}

// Host code that panics while a job's failure is settled loses the pass, and the
// pass says whose panic it was.
func TestAClockThatPanicsAfterAFailedJob(t *testing.T) {
	st := journal.NewMemoryJournal()
	b, err := st.Begin(bg, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"x"`), Now: time.Unix(1000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	fl := bodyFlow(func(workflow.Ctx) (string, error) { return "", errors.New("e") })
	res := fl.Pass(bg, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Now: time.Unix(1000, 0),
		Clock: func(context.Context) (time.Time, error) { panic("clock bug") }})
	if res.End != journal.PassLost || !strings.HasPrefix(res.Err.Error(), "workflow: host code panicked in the clock: clock bug") {
		t.Fatalf("%v: %v", res.End, res.Err)
	}
}
