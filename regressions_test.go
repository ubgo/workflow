package workflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

type rvAct struct {
	name string
	fn   func(context.Context, string) (string, error)
}

func (a rvAct) Name() string                                     { return a.name }
func (a rvAct) Keyed() bool                                      { return true }
func (a rvAct) Run(c context.Context, in string) (string, error) { return a.fn(c, in) }

type rvTB struct{ errs []string }

func (*rvTB) Helper()                     {}
func (*rvTB) Logf(string, ...any)         {}
func (b *rvTB) Errorf(f string, a ...any) { b.errs = append(b.errs, fmt.Sprintf(f, a...)) }
func (b *rvTB) Fatalf(f string, a ...any) { b.Errorf(f, a...) }

var rvT0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// The file store lets an operator reset a run whose pass is running in the same process.
func TestRegressFilestoreOperatorTakesLiveRun(t *testing.T) {
	st := filestore.Dir(t.TempDir())
	in, release := make(chan bool), make(chan bool)
	var n atomic.Int32
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) {
			if n.Add(1) == 1 {
				close(in)
				<-release
			}
			return "ok", nil
		}}, "x")
	})
	errs := make(chan error)
	go func() {
		_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
		errs <- err
	}()
	<-in
	_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("charge#0"))
	close(release)
	t.Log("first:", <-errs)
	if !errors.Is(err, journal.ErrLeaseLost) {
		t.Fatalf("a reset of a running run was accepted (err %v), the charge ran %d times", err, n.Load())
	}
}

// Two different runs share one CallKey when RunInline is called inside a call.
func TestRegressNestedInlineKey(t *testing.T) {
	var keys []string
	job := func(n string) workflow.Flow[int, int] {
		return workflow.Define(n, func(ctx workflow.Ctx, _ int) (int, error) {
			k, _ := workflow.CallKey(ctx)
			keys = append(keys, k)
			return 0, nil
		})
	}
	outer := workflow.Define("outer", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "both", func(c context.Context) (int, error) {
			_, e1 := workflow.RunInline(c, job("mail"), 1)
			_, e2 := workflow.RunInline(c, job("charge"), 1)
			return 0, errors.Join(e1, e2)
		})
	})
	_, err := workflow.RunInline(bg, outer, 0)
	if err != nil || keys[0] == keys[1] {
		t.Fatalf("two runs' bodies share one key: %v %v", keys, err)
	}
}

// Two processes can hold one run on the file store.
func TestRegressFilestoreRace(t *testing.T) {
	dir := t.TempDir()
	a, b := filestore.Dir(dir), filestore.Dir(dir)
	fp := journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte("1"), InputFP: "x", KeyHash: "sha256"}
	for i := range 3000 {
		req := fp
		req.Run = journal.RunID(fmt.Sprintf("r%d", i%50))
		b1, err := a.Begin(bg, req)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan journal.Begun)
		go func() { x, _ := a.Begin(bg, req); done <- x }()
		_, _ = a.Settle(bg, b1.Lease, journal.Settlement{Run: req.Run, Status: journal.RunWaiting})
		b2 := <-done
		if b2.Lease != (journal.Lease{}) {
			if x, err := b.Begin(bg, req); err == nil {
				t.Fatalf("round %d: two processes hold run %s: leases %v and %v", i, req.Run, b2.Lease, x.Lease)
			}
			_, _ = a.Settle(bg, b2.Lease, journal.Settlement{Run: req.Run, Status: journal.RunWaiting})
		}
	}
}

// A panic in a Go branch does not fail the run.
func TestRegressBranchPanic(t *testing.T) {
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

// Under RunInline a Call's Timeout or the run's Timeout does not reach a grandchild (and the run's Timeout races with a sleeping child).
func TestRegressNestedDeadline(t *testing.T) {
	charged := false
	grand := workflow.Define("grand", func(ctx workflow.Ctx, in string) (string, error) {
		if err := workflow.Sleep(ctx, "z", 24*time.Hour); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) { charged = true; return "", nil }}, in)
	})
	child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "g", grand, in) })
	fl := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(ctx, "c", child, in, workflow.Timeout(time.Hour))
		if !errors.Is(err, workflow.ErrTimeout) {
			return "", fmt.Errorf("got %v", err)
		}
		return "gave up", nil
	})
	ck := clock.NewFake(rvT0)
	out, err := workflow.RunInline(bg, fl, "x", workflow.Clock(ck))
	t.Log(out, err, ck.Now().Sub(rvT0))
	if charged {
		t.Fatalf("the Call timed out after 1h, and its grandchild charged after %v", ck.Now().Sub(rvT0))
	}
}

func TestRegressParentTimeoutChildSleep(t *testing.T) {
	n := 0
	for range 50 {
		child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) {
			if err := workflow.Sleep(ctx, "z", 24*time.Hour); err != nil {
				return "", err
			}
			return workflow.Do(ctx, "charge", rvAct{"charge", func(context.Context, string) (string, error) { n++; return "", nil }}, in)
		})
		fl := workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "c", child, in) }, workflow.Timeout(time.Hour))
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Clock(clock.NewFake(rvT0)))
	}
	if n > 0 {
		t.Fatalf("the run's Timeout is 1h, and its child charged after 24h in %d of 50 runs", n)
	}
}

// A call with a Timeout is not waited for when the caller's ctx reaches its deadline.
func TestRegressTimeoutInflight(t *testing.T) {
	for _, d := range []time.Duration{0, time.Hour} {
		var running atomic.Bool
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Do(ctx, "load", rvAct{"load", func(context.Context, string) (string, error) {
				running.Store(true)
				time.Sleep(400 * time.Millisecond)
				running.Store(false)
				return "ok", errors.New("x")
			}}, "x", workflow.Timeout(d))
		})
		ctx, c := context.WithTimeout(bg, 50*time.Millisecond)
		_, err := workflow.RunInline(ctx, fl, "x", workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r"))
		c()
		if running.Load() {
			t.Errorf("Timeout(%v): the run was given back (%v) while its call was still running", d, err)
		}
		time.Sleep(400 * time.Millisecond)
	}
}

func rvHistory(t *testing.T) (workflowtest.History, []workflow.Definition) {
	mk := func(id string) workflow.Flow[string, string] {
		return workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Do(ctx, id, echo{"e"}, in)
		})
	}
	st := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(bg, mk("a"), "x", workflow.Store(st), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	h, _ := st.View(bg, "r")
	bad := []workflow.Definition{mk("renamed")}
	if len(workflowtest.Replay(bg, bad, []workflowtest.History{h})) != 1 {
		t.Fatal("setup")
	}
	return h, bad
}

func TestRegressReplayCancelledCtx(t *testing.T) {
	h, bad := rvHistory(t)
	ctx, c := context.WithCancel(bg)
	c()
	if len(workflowtest.Replay(ctx, bad, []workflowtest.History{h})) == 0 {
		t.Fatal("a diverged history passes the gate when the ctx ended")
	}
}

func TestRegressReplayKeyedHash(t *testing.T) {
	h, bad := rvHistory(t)
	h.KeyHash = "hmac-sha256/k1"
	if len(workflowtest.Replay(bg, bad, []workflowtest.History{h})) == 0 {
		t.Fatal("a diverged history of an encrypted store passes the gate")
	}
}

// Check fails the pattern the spec prescribes for reading the time.
func TestRegressCheckTimeNow(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (time.Time, error) {
		return workflow.Run(ctx, "now", func(context.Context) (time.Time, error) { return time.Now(), nil })
	})
	b := &rvTB{}
	_, _ = workflowtest.Check(b, fl, 0)
	if len(b.errs) > 0 {
		t.Fatal(b.errs)
	}
}

// RunInline keeps an answer the flow cannot read, and the run is stuck on it.
func TestRegressAnswers(t *testing.T) {
	sig := workflow.NewSignal[int]("n")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", sig) }, workflow.Accepts(sig))
	st := journal.NewMemoryJournal()
	ans := `"abc"`
	run := func() (int, error) {
		return workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r"), workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(ans), nil }))
	}
	_, err := run()
	t.Log(err)
	ans = "7"
	if v, err := run(); err != nil || v != 7 {
		t.Errorf("a right answer after a wrong one: %d %v", v, err)
	}
	ans = `10 000`
	v, err := workflow.RunInline(bg, fl, 1, workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(ans), nil }))
	if err == nil {
		t.Errorf("the answer %q was read as %d", ans, v)
	}
}

// Go with an outer Ctx inside a call is accepted, and stops the run at its next pass.
func TestRegressGoInsideRun(t *testing.T) {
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

// The preview of a reset with DropSignals shows signals the reset will not offer.
func TestRegressPlanDropSignals(t *testing.T) {
	st := journal.NewMemoryJournal()
	ok := workflow.NewSignal[int]("ok")
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	_, _ = workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r"), workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte("1"), nil }))
	v, _ := st.View(bg, "r")
	p, err := journal.PlanReset(v, journal.ResetRequest{From: "w#0", DropSignals: true}, nil)
	if err != nil || p.Again[0].Signal != "" {
		t.Fatalf("the plan of a reset that drops taken signals says the wait takes %q (%v)", p.Again[0].Signal, err)
	}
}

// The reset point of a failure that wraps two calls is random.
func TestRegressAnchorStable(t *testing.T) {
	seen := map[string]int{}
	for range 60 {
		st := journal.NewMemoryJournal()
		boom := func(context.Context) (int, error) { return 0, errors.New("x") }
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			_, e1 := workflow.Run(ctx, "a", boom)
			_, e2 := workflow.Run(ctx, "b", boom)
			return 0, errors.Join(e1, e2)
		})
		_, _ = workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r"))
		v, _ := st.View(bg, "r")
		seen[v.Anchor]++
	}
	if len(seen) > 1 {
		t.Fatalf("one failure, two reset points: %v", seen)
	}
}

// Signal[any] with a null payload fails the run for good.
func TestRegressAnyNull(t *testing.T) {
	sig := workflow.NewSignal[any]("n")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (any, error) { return workflow.Wait(ctx, "w", sig) }, workflow.Accepts(sig))
	_, err := workflow.RunInline(bg, fl, 1, workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte("null"), nil }))
	if err != nil {
		t.Fatal(strings.SplitN(err.Error(), "\n", 2)[0])
	}
	sel := workflow.Define("f", func(ctx workflow.Ctx, _ int) (bool, error) {
		return workflow.Select(ctx, "s", workflow.On(sig, func(_ workflow.Ctx, v any) (bool, error) { return v == nil, nil }))
	}, workflow.Accepts(sig))
	got, err := workflow.RunInline(bg, sel, 1, workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte("null"), nil }))
	if err != nil || !got {
		t.Fatalf("a null in a Select: %v %v", got, err)
	}
}

type rawAct struct{ n *int }

func (rawAct) Name() string { return "raw" }
func (a rawAct) Run(_ context.Context, in json.RawMessage) (int, error) {
	*a.n++
	return *a.n, nil
}

func TestRegressBadUTF8(t *testing.T) {
	n := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Do(ctx, "d", rawAct{&n}, json.RawMessage("\"\xff\""))
	})
	if _, err := workflow.RunInline(bg, fl, 1); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("an input with bytes that are not UTF-8 was accepted: %v", err)
	}
}

type slowIs struct {
	codes *workflow.ErrorCodes
	once  *sync.Once
}

func (slowIs) Error() string { return "slow" }
func (s slowIs) Is(target error) bool {
	if strings.HasPrefix(target.Error(), "mine") {
		s.once.Do(func() {
			go func() { _ = s.codes.Register("a/late", errors.New("late")) }()
			time.Sleep(100 * time.Millisecond)
		})
	}
	return false
}

func TestRegressCodesDeadlock(t *testing.T) {
	mine := errors.New("mine")
	codes := workflow.NewErrorCodes().MustRegister("a/mine", mine)
	var call error
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, call = workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, mine })
		return 0, nil
	})
	_, _ = workflow.RunInline(bg, fl, 1, workflow.WithErrors(codes))
	done := make(chan string)
	go func() { done <- codes.Code(errors.Join(slowIs{codes, &sync.Once{}}, call)) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ErrorCodes.Code of a *CallError deadlocks with a Register that waits for the lock")
	}
}

// A second ContinueAsNew in a deferred function replaces the first.
func TestRegressContinueInDefer(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n > 0 {
			return n, nil
		}
		defer func() { _ = workflow.Ref[int, int]("f").ContinueAsNew(ctx, 99) }()
		return 0, workflow.Ref[int, int]("f").ContinueAsNew(ctx, 1)
	})
	out, err := workflow.RunInline(bg, fl, 0)
	if out != 1 {
		t.Fatalf("the generation continues with %d, %v", out, err)
	}
}

// The Observer never sees "continued".
func TestRegressContinuedObserved(t *testing.T) {
	var got []string
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n > 0 {
			return n, nil
		}
		return 0, workflow.Ref[int, int]("f").ContinueAsNew(ctx, 1)
	})
	_, _ = workflow.RunInline(bg, fl, 0, workflow.Observe(func(o workflow.Observed) { got = append(got, string(o.Status)) }))
	if !strings.Contains(fmt.Sprint(got), "continued") {
		t.Fatalf("statuses %v", got)
	}
}

// The replay gate fails unchanged code over a kept signal nobody waits for.
func TestRegressReplayUnacceptedSignal(t *testing.T) {
	st := journal.NewMemoryJournal()
	ok := workflow.NewSignal[int]("ok")
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	_, _ = workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r"))
	_, _ = st.Deliver(bg, "r", journal.Record{ID: "other", Output: []byte("1")})
	_, _ = st.Deliver(bg, "r", journal.Record{ID: "ok", Output: []byte("1")})
	if _, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	v, _ := st.View(bg, "r")
	if d := workflowtest.Replay(bg, []workflow.Definition{fl}, []workflowtest.History{v}); len(d) > 0 {
		t.Fatalf("unchanged code, a done run, and the gate fails: %v", d)
	}
}

// A failed Settle leaves the run locked until the process ends.
func TestRegressSettleErrorKeepsLock(t *testing.T) {
	dir := t.TempDir()
	st := filestore.Dir(dir)
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Run(ctx, "a", one) })
	_, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r"), workflow.Observe(func(o workflow.Observed) {
		if o.Record.Status == journal.StatusDone {
			_ = os.Chmod(filepath.Join(dir, "r"), 0o555)
		}
	}))
	_ = os.Chmod(filepath.Join(dir, "r"), 0o755)
	t.Log(err)
	if _, err = workflow.RunInline(bg, fl, 1, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("r")); err != nil {
		t.Fatal("another process, the disk fine again:", err)
	}
}

// A backoff is not waited for when the run's Timeout comes first.
func TestRegressTimeoutBackoffDurable(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, errors.New("x") }, workflow.Retry(workflow.RetryPolicy{Attempts: 9, Initial: 10 * time.Second}))
	}, workflow.Timeout(50*time.Millisecond))
	_, err := workflow.RunInline(bg, fl, 1, workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("r"))
	if errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("a backoff is always waited for, and the run's Timeout is 50ms away: %v", err)
	}
}

type rvLog struct{ all []string }

func (*rvLog) Helper()                     {}
func (b *rvLog) Logf(f string, a ...any)   { b.all = append(b.all, fmt.Sprintf(f, a...)) }
func (b *rvLog) Errorf(f string, a ...any) { b.Logf(f, a...) }
func (b *rvLog) Fatalf(f string, a ...any) { b.Logf(f, a...) }

func TestRegressCheckEqualCalls(t *testing.T) {
	child := workflow.Define("pay", func(workflow.Ctx, string) (string, error) { return "", nil })
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, _ = workflow.Call(ctx, "pay", child, "a")
		_, err := workflow.Call(ctx, "pay", child, "a")
		return 0, err
	})
	b := &rvLog{}
	_, _ = workflowtest.Check(b, fl, 0)
	if !strings.Contains(strings.Join(b.all, " "), "equal") {
		t.Fatalf("Check says nothing about two equal Calls: %q", b.all)
	}
}

// A detached child outlives its parent's Timeout, and is not waited for past it.
func TestRegressDetachedChildOutlivesTheTimeout(t *testing.T) {
	for _, own := range []bool{true, false} { // the run's Timeout, or the Call's
		st, ck := journal.NewMemoryJournal(), clock.NewFake(rvT0)
		child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) { return in, workflow.Sleep(ctx, "z", 24*time.Hour) })
		callOpts, flowOpts := []workflow.ChildOption{workflow.Detach()}, []workflow.DefineOption{}
		if own {
			flowOpts = append(flowOpts, workflow.Timeout(time.Hour))
		} else {
			callOpts = append(callOpts, workflow.Timeout(time.Hour))
		}
		fl := workflow.Define("p", func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Call(ctx, "c", child, in, callOpts...)
		}, flowOpts...)
		_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("p"), workflow.Clock(ck))
		if !errors.Is(err, workflow.ErrTimeout) {
			t.Fatal(err)
		}
		if passed := ck.Now().Sub(rvT0); passed != time.Hour {
			t.Errorf("own %v: the parent took %v to time out", own, passed)
		}
		v, _ := st.View(bg, "p")
		if c, _ := st.View(bg, v.Children[0].Run); c.Status != journal.RunWaiting {
			t.Errorf("own %v: the detached child is %s", own, c.Status)
		}
	}
}

// A grandchild's call in flight is stopped when the Call above it times out.
func TestRegressDeadlineReachesACallInFlight(t *testing.T) {
	grand := workflow.Define("grand", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "slow", func(c context.Context) (int, error) {
			select {
			case <-c.Done():
				return 0, c.Err()
			case <-time.After(20 * time.Second):
				return 1, nil
			}
		})
	})
	child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "g", grand, 1) })
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Call(ctx, "c", child, 1, workflow.Timeout(50*time.Millisecond))
	})
	st, start := journal.NewMemoryJournal(), time.Now()
	_, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("p"))
	if !errors.Is(err, workflow.ErrTimeout) || time.Since(start) > 10*time.Second {
		t.Fatalf("%v after %v", err, time.Since(start))
	}
	v, _ := st.View(bg, "p")
	if c, _ := st.View(bg, v.Children[0].Run); c.Status != journal.RunCancelled {
		t.Fatalf("the child is %s", c.Status)
	}
}

// The continued event names both generations, and what follows names the new one.
func TestRegressContinuedNamesBothGenerations(t *testing.T) {
	var from, to, next string
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n > 0 {
			return n, nil
		}
		return 0, workflow.Ref[int, int]("f").ContinueAsNew(ctx, 1)
	})
	if _, err := workflow.RunInline(bg, fl, 0, workflow.Observe(func(o workflow.Observed) {
		if o.Status == journal.RunContinued {
			from, to = o.Instance, o.Next
		} else if to != "" && next == "" {
			next = o.Instance
		}
	})); err != nil {
		t.Fatal(err)
	}
	if from == "" || to == "" || from == to || next != to {
		t.Fatalf("from %q to %q, then %q", from, to, next)
	}
}

// A panic in a branch says where it happened, and leaves a point to reset from.
func TestRegressBranchPanicHasAnAnchor(t *testing.T) {
	st := journal.NewMemoryJournal()
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, _ = workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, errors.New("x") })
		return workflow.Go(ctx, func(workflow.Ctx) (int, error) { panic("nil map") }).Get(ctx)
	})
	_, err := workflow.RunInline(bg, fl, 0, workflow.Store(st), workflow.RunIDOf("r"))
	v, _ := st.View(bg, "r")
	if err == nil || !strings.Contains(err.Error(), "nil map") || !strings.Contains(err.Error(), "regressions_test.go") || v.Status != journal.RunFailed || v.Anchor != "a#0" {
		t.Fatalf("%s, anchor %q: %v", v.Status, v.Anchor, err)
	}
}

var errPlain = errors.New("plain")

type shopErr struct{}

func (*shopErr) Error() string { return "shop" }

// Check lists the errors a flow asks for and no code stands for.
func TestRegressCheckListsUnregisteredErrors(t *testing.T) {
	known := errors.New("known")
	codes := workflow.NewErrorCodes().MustRegister("a/known", known)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, errPlain })
		var se *shopErr
		var ce *workflow.CallError
		var re *workflow.RunError
		if errors.As(err, &re) || errors.Is(err, errPlain) || errors.Is(err, known) || errors.Is(err, workflow.ErrTimeout) || errors.As(err, &se) || !errors.As(err, &ce) {
			return 0, errors.New("a wrong answer")
		}
		return 1, nil
	})
	b := &rvLog{}
	if _, err := workflowtest.Check(b, fl, 0, workflowtest.Errors(codes)); err != nil {
		t.Fatal(err)
	}
	var listed []string
	for _, l := range b.all {
		if strings.Contains(l, "no error code") {
			listed = append(listed, l)
		}
	}
	if all := strings.Join(listed, "\n"); len(listed) != 2 || !strings.Contains(all, `"plain"`) || !strings.Contains(all, "shopErr") {
		t.Fatalf("%q", listed)
	}
}

// Check names two equal items of one Spawn, unless they are meant.
func TestRegressCheckEqualItems(t *testing.T) {
	child := workflow.Define("pay", func(workflow.Ctx, string) (string, error) { return "", nil })
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		g, err := workflow.Spawn(ctx, "pay", child, []string{"a", "a", "b"})
		if err != nil {
			return 0, err
		}
		_, err = workflow.Wait(ctx, "w", g.Done())
		return 0, err
	})
	b, meant := &rvLog{}, &rvLog{}
	_, _ = workflowtest.Check(b, fl, 0)
	_, _ = workflowtest.Check(meant, fl, 0, workflowtest.AllowEqual("pay"))
	if !strings.Contains(strings.Join(b.all, " "), "1 item(s) equal") || len(meant.all) > 0 {
		t.Fatalf("%q, and when it is meant %q", b.all, meant.all)
	}
}

// A detached child's call in flight at its parent's deadline runs to its end.
func TestRegressDetachedCallInFlight(t *testing.T) {
	for _, own := range []bool{true, false} { // the run's Timeout, or the Call's
		st, finished := journal.NewMemoryJournal(), false
		child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "slow", func(c context.Context) (int, error) {
				select {
				case <-c.Done():
					return 0, c.Err()
				case <-time.After(300 * time.Millisecond):
					finished = true
					return 1, nil
				}
			})
		})
		callOpts, flowOpts := []workflow.ChildOption{workflow.Detach()}, []workflow.DefineOption{}
		if own {
			flowOpts = append(flowOpts, workflow.Timeout(50*time.Millisecond))
		} else {
			callOpts = append(callOpts, workflow.Timeout(50*time.Millisecond))
		}
		fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "c", child, 1, callOpts...) }, flowOpts...)
		if _, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("p")); !own && !errors.Is(err, workflow.ErrTimeout) || !finished { // a body that made all its calls ends done, even past the run's own deadline
			t.Errorf("own %v: the detached child's call finished: %v; the parent: %v", own, finished, err)
		}
		v, _ := st.View(bg, "p")
		if c, _ := st.View(bg, v.Children[0].Run); c.Status != journal.RunDone {
			t.Errorf("own %v: the detached child is %s", own, c.Status)
		}
	}
}

// The gate reads the kept signals a run may still take, and no other.
func TestRegressReplayReadsOnlyLiveSignals(t *testing.T) {
	ok := workflow.NewSignal[int]("ok")
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	for _, c := range []struct {
		signal, payload string
		done, fails     bool
	}{{"other", `1`, false, false}, {"ok", `"abc"`, true, false}, {"ok", `"abc"`, false, true}} {
		st := journal.NewMemoryJournal()
		run := func() { _, _ = workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r")) }
		run()
		if c.done {
			_, _ = st.Deliver(bg, "r", journal.Record{ID: "ok", Output: []byte("1")})
		}
		_, _ = st.Deliver(bg, "r", journal.Record{ID: c.signal, Output: []byte(c.payload)})
		if c.done {
			run()
		}
		v, _ := st.View(bg, "r")
		if c.done != (v.Status == journal.RunDone) || len(v.Untaken()) != 1 {
			t.Fatalf("setup: %s, %d kept", v.Status, len(v.Untaken()))
		}
		if d := workflowtest.Replay(bg, []workflow.Definition{fl}, []workflowtest.History{v}); (len(d) > 0) != c.fails {
			t.Errorf("signal %s %s, done %v: %v", c.signal, c.payload, c.done, d)
		}
	}
}

// A Begin that is refused leaves the run with the pass that holds it.
func TestRegressRefusedBeginKeepsTheHold(t *testing.T) {
	dir := t.TempDir()
	a, b := filestore.Dir(dir), filestore.Dir(dir)
	req := journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte("1"), InputFP: "x", KeyHash: "sha256"}
	if _, err := a.Begin(bg, req); err != nil {
		t.Fatal(err)
	}
	other := req
	other.Input, other.InputFP = []byte("2"), "y"
	if _, err := a.Begin(bg, other); !errors.Is(err, workflow.ErrKeyConflict) {
		t.Fatal(err)
	}
	if _, err := b.Begin(bg, req); !errors.Is(err, journal.ErrLeaseLost) {
		t.Fatalf("a second process took a run that is held: %v", err)
	}
}

func TestRegressJobTimeoutInBackoff(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fl := workflow.Define("job", func(ctx workflow.Ctx, _ int) (int, error) { return 0, errors.New("x") },
		workflow.JobRetry(workflow.RetryPolicy{Attempts: 5, Initial: 2 * time.Hour}), workflow.Timeout(time.Hour))
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	_, err := workflow.RunInline(ctx, fl, 1, workflow.Clock(clock.NewFake(start)))
	if !errors.Is(err, workflow.ErrTimeout) {
		t.Fatalf("a one hour Timeout, the next try in two: %v", err)
	}
}

// takes runs before just ahead of the parent's first write that takes a signal.
type takes struct {
	journal.InlineStore
	before func()
}

func (b *takes) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	if f := b.before; f != nil && run == "p" && recs[0].Took != "" {
		b.before = nil
		f()
	}
	return b.InlineStore.Put(ctx, run, l, recs...)
}

func TestRegressTwoProcesses(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	mine, other := filestore.Dir(dir), filestore.Dir(dir) // two processes on one folder
	ok, fail := workflow.NewSignal[int]("ok"), true
	child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := workflow.Wait(ctx, "w", ok); err != nil {
			return 0, err
		}
		return workflow.Run(ctx, "a", func(context.Context) (int, error) {
			if fail {
				return 0, errors.New("boom")
			}
			return 7, nil
		})
	}, workflow.Accepts(ok))
	parent := workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "c", child, 1) })
	_, _ = workflow.RunInline(ctx, parent, 1, workflow.Store(mine), workflow.RunIDOf("p"))
	v, _ := mine.View(ctx, "p")
	kid := v.Children[0].Run
	if _, err := mine.Deliver(ctx, kid, journal.Record{ID: "ok", Output: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	_, err := workflow.RunInline(ctx, child, 1, workflow.Store(mine), workflow.RunIDOf(kid)) // fails: its end is kept for the parent
	t.Log("child:", err)
	reset := errors.New("not reached")
	_, err = workflow.RunInline(ctx, parent, 1, workflow.RunIDOf("p"), workflow.Store(&takes{mine, func() {
		b, err := other.Begin(ctx, journal.BeginRequest{Run: kid, Operator: true, Now: time.Now()})
		if err == nil {
			_, err = other.Reset(ctx, kid, b.Lease, journal.ResetRequest{From: "a#0"})
		}
		reset = err
	}}))
	k, _ := mine.View(ctx, kid)
	p, _ := mine.View(ctx, "p")
	if reset == nil && p.Status == journal.RunFailed {
		t.Fatalf("the reset withdrew the end, and the parent took it all the same: parent %s (%v), child %s on attempt %d", p.Status, err, k.Status, k.Attempt)
	}
}

func TestRegressReplayStartsForReal(t *testing.T) {
	h := newHost()
	other := workflow.Define("other", func(workflow.Ctx, int) (int, error) { return 0, nil })
	job := workflow.Define("job", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := other.Start(ctx, h, 1)
		return 0, err
	})
	st := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(context.Background(), job, 1, workflow.Store(st), workflow.RunIDOf("j")); err != nil {
		t.Fatal(err)
	}
	v, _ := st.View(context.Background(), "j")
	starts := len(h.starts)
	ds := workflowtest.Replay(context.Background(), []workflow.Definition{job}, []workflowtest.History{v})
	if len(ds) != 0 || len(h.starts) != starts {
		t.Fatalf("%v: the replay started a run for real: %d starts, was %d", ds, len(h.starts), starts)
	}
	flow := workflow.Define("job", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Run(ctx, "a", one) })
	if ds := workflowtest.Replay(bg, []workflow.Definition{flow}, []workflowtest.History{v}); len(ds) != 0 {
		t.Fatalf("the history of a job says nothing about the calls of its body: %v", ds)
	}
	if _, err := workflow.RunInline(bg, flow, 1, workflow.Store(st), workflow.RunIDOf("f")); err != nil {
		t.Fatal(err)
	}
	made, _ := st.View(bg, "f")
	if ds := workflowtest.Replay(bg, []workflow.Definition{job}, []workflowtest.History{made}); len(ds) != 1 || len(h.starts) != starts {
		t.Fatalf("a done flow whose code now starts a run first: %v", ds)
	}
}

// A detached job's next try comes after the deadline its parent leaves it.
func TestRegressChildJobTimeoutInBackoff(t *testing.T) {
	job := workflow.Define("job", func(workflow.Ctx, int) (int, error) { return 0, errors.New("x") },
		workflow.JobRetry(workflow.RetryPolicy{Attempts: 5, Initial: 2 * time.Hour}))
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "c", job, 1) }, workflow.Timeout(time.Hour))
	ctx, stop := context.WithTimeout(bg, 5*time.Second)
	defer stop()
	if _, err := workflow.RunInline(ctx, fl, 1, workflow.Clock(clock.NewFake(rvT0))); !errors.Is(err, workflow.ErrTimeout) || ctx.Err() != nil {
		t.Fatalf("a parent's one hour Timeout, its child's next try in two: %v", err)
	}
}

type RvMoney struct {
	Amount int `workflow:"required"`
}

type rvRes struct {
	ID string
	*RvMoney
}

type rvEmbedAct struct{}

func (rvEmbedAct) Name() string                               { return "z" }
func (rvEmbedAct) Run(context.Context, string) (rvRes, error) { return rvRes{ID: "x"}, nil }

func TestRegressEmbeddedRequired(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		r, err := workflow.Do(ctx, "a", rvEmbedAct{}, in)
		return r.ID, err
	})
	if _, err := workflow.RunInline(context.Background(), fl, "i"); err != nil {
		t.Fatal(err)
	}
}

func TestRegressJitterMax(t *testing.T) {
	for range 50 {
		var at []time.Time
		ck := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		fl := workflow.Define("job", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "a", func(context.Context) (int, error) { at = append(at, ck.Now()); return 0, errors.New("x") },
				workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Hour, Max: time.Hour, Jitter: 0.2}))
		})
		_, _ = workflow.RunInline(context.Background(), fl, 1, workflow.Clock(ck))
		if d := at[1].Sub(at[0]); d > time.Hour {
			t.Fatalf("Max is 1h, the delay %v", d)
		}
	}
}

type rvNode struct {
	ID      string `workflow:"required"`
	*rvNode        //lint:ignore U1000 a type that embeds itself is the test
}

type rvNodeAct struct{}

func (rvNodeAct) Name() string                                { return "n" }
func (rvNodeAct) Run(context.Context, string) (rvNode, error) { return rvNode{ID: "x"}, nil }

// A struct embedded in itself has no end to walk to.
func TestRegressEmbeddedInItself(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		r, err := workflow.Do(ctx, "a", rvNodeAct{}, in)
		return r.ID, err
	})
	if out, err := workflow.RunInline(bg, fl, "i"); err != nil || out != "x" {
		t.Fatal(out, err)
	}
}

// The longest delay there is, with jitter, is still a delay.
func TestRegressJitterOverflow(t *testing.T) {
	for range 50 {
		var at []time.Time
		ck := clock.NewFake(rvT0)
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "a", func(context.Context) (int, error) { at = append(at, ck.Now()); return 0, errors.New("x") },
				workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: math.MaxInt64, Jitter: 0.2}))
		})
		_, _ = workflow.RunInline(bg, fl, 1, workflow.Clock(ck))
		if len(at) != 2 || at[1].Sub(at[0]) < time.Hour {
			t.Fatalf("no delay: %v", at)
		}
	}
}

type RvBase struct {
	ID   string
	Name string `workflow:"required"`
}

type rvShadow struct {
	*RvBase
	ID string
}

type RvTwinA struct {
	Name string `workflow:"required"`
}

type RvTwinB struct {
	Name string `workflow:"required"`
}

type rvTwins struct {
	RvTwinA
	RvTwinB
	ID string
}

type rvTagged struct {
	RvTwinA
	Other string `json:"Name" workflow:"required"`
}

type RvTagA struct {
	X string `json:"Name" workflow:"required"`
}

type rvShallow struct {
	RvTagA
	Name string `json:",omitempty"`
}

// rvSaved runs a call that returns v and decodes it from its saved bytes.
func rvSaved[T any](v T) error {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "load", func(context.Context) (T, error) { return v, nil })
		return 0, err
	})
	_, err := workflow.RunInline(bg, fl, 1)
	return err
}

// A required field is asked for only where encoding/json writes it.
func TestRegressRequiredHidden(t *testing.T) {
	for name, err := range map[string]error{
		"a nil embedded struct with a shadowed name": rvSaved(rvShadow{ID: "x"}),
		"two embedded structs with one name":         rvSaved(rvTwins{ID: "x"}),
		"a field left out over an embedded tag":      rvSaved(rvShallow{}),
		"a tag over an embedded field":               rvSaved(rvTagged{Other: "x"}),
	} {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	old := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "load", func(context.Context) (map[string]string, error) { return map[string]string{"ID": "x"}, nil })
		return 0, errors.Join(err, errors.New("stop"))
	})
	st := journal.NewMemoryJournal()
	_, _ = workflow.RunInline(bg, old, 1, workflow.Store(st), workflow.RunIDOf("r"))
	now := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "load", func(context.Context) (struct{ RvBase }, error) { return struct{ RvBase }{}, nil })
		return 0, err
	})
	v, _ := st.View(bg, "r")
	if ds := workflowtest.Replay(bg, []workflow.Definition{now}, []workflowtest.History{v}); len(ds) != 1 {
		t.Errorf("a required field of an embedded struct is missing, and the gate says %v", ds)
	}
}

type rvKey string

func (rvKey) WorkflowSecret() {}

type rvLink struct {
	Next  *rvLink
	Value any
}

// A secret is found, and a broken string refused, however deep it sits; a
// value that holds itself is an error and no endless walk.
func TestRegressDeepValues(t *testing.T) {
	list := func(v any) *rvLink {
		n := &rvLink{Value: v}
		for range 300 {
			n = &rvLink{Next: n}
		}
		return n
	}
	if err := rvSaved(list(rvKey("x"))); !errors.Is(err, workflow.ErrSecret) {
		t.Errorf("a deep secret was saved: %v", err)
	}
	if err := rvSaved(list("fine")); err != nil {
		t.Error(err)
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, in *rvLink) (int, error) { return 0, nil })
	if _, err := workflow.RunInline(bg, fl, list("\xff")); err == nil {
		t.Error("a deep string that is not UTF-8 was taken as an input")
	}
	self := &rvLink{}
	self.Next = self
	if err := rvSaved(self); err == nil {
		t.Error("a value that holds itself was saved")
	}
}

// keyHost holds two runs that used the key "deploy:api" one after the other,
// started without KeepKey. It refuses a cancel by that key, as 4.5 asks.
type keyHost struct {
	workflow.Host
	holder    workflow.RunID
	cancelled []workflow.RunID
}

func (*keyHost) Sealed(seal.Token) {}
func (h *keyHost) Info(_ context.Context, ref workflow.RunRef) (workflow.RunInfo, error) {
	if ref.ID == "" {
		ref.ID = h.holder
	}
	return workflow.RunInfo{Ref: ref}, nil
}
func (h *keyHost) Cancel(_ context.Context, ref workflow.RunRef) error {
	if ref.ID == "" {
		return workflow.ErrMisuse // a live-only key: it may name a later run
	}
	h.cancelled = append(h.cancelled, ref.ID)
	return nil
}

func TestRegressCancelByLiveOnlyKey(t *testing.T) {
	deploy := workflow.Define("deploy", func(workflow.Ctx, int) (int, error) { return 0, nil })
	h := &keyHost{holder: "build-1"}
	stale := deploy.Attach(h, deploy.Key("deploy:api")) // an operator's page about build 1
	h.holder = "build-2"                                // build 1 ended, and build 2 took the key
	if err := stale.Cancel(context.Background()); !errors.Is(err, workflow.ErrMisuse) || len(h.cancelled) > 0 {
		t.Fatalf("cancel by a live-only key: %v, and it cancelled %v", err, h.cancelled)
	}
	if _, err := stale.Info(bg); err != nil { // from here on it names build 2
		t.Fatal(err)
	}
	h.holder = "build-3"
	if err := stale.Cancel(bg); err != nil || len(h.cancelled) != 1 || h.cancelled[0] != "build-2" {
		t.Fatalf("%v, and it cancelled %v", err, h.cancelled)
	}
}

type R4Person struct {
	Id   string
	Name string `workflow:"required"`
}

type R4Order struct {
	*R4Person
	ID string
}

func TestRegressFoldedName(t *testing.T) {
	fl := workflow.Define("fold", func(ctx workflow.Ctx, _ int) (string, error) {
		o, err := workflow.Run(ctx, "read", func(context.Context) (R4Order, error) { return R4Order{ID: "x"}, nil })
		return o.ID, err
	})
	if out, err := workflow.RunInline(context.Background(), fl, 1); err != nil || out != "x" {
		t.Fatalf("%q, %v", out, err)
	}
}
