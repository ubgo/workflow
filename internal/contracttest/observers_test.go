package contracttest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

// answerYes answers every wait.
var answerYes = workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"y"`), nil })

// A panicking Observer still gives the run back: the next RunInline of it is
// not told that a pass of this process holds it.
func TestObserverThatPanics(t *testing.T) {
	st := journal.NewMemoryJournal()
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
	func() {
		defer func() { _ = recover() }()
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("order-42"), workflow.Observe(func(o workflow.Observed) {
			if o.Status == workflow.StatusRunning {
				panic("observer bug")
			}
		}))
		t.Fatal("the observer's panic was swallowed")
	}()
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("order-42")); err != nil || out != "x" {
		t.Fatalf("the run stays held: %q %v", out, err)
	}
}

// A panicking Observer on a saved call never fails the run: the panic goes up
// to the host, the run is given back, and the next pass finds the call done.
func TestObserverThatPanicsOnARecord(t *testing.T) {
	st := journal.NewMemoryJournal()
	charges := 0
	fl := workflow.Define("checkout", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) { charges++; return "paid", nil }), in)
	})
	var got any
	func() {
		defer func() { got = recover() }()
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("order-42"), workflow.Observe(func(o workflow.Observed) {
			if o.Record.Status == journal.StatusDone {
				panic("observer bug")
			}
		}))
	}()
	if got != "observer bug" {
		t.Fatalf("the host never saw its observer's panic: %v", got)
	}
	if v, _ := st.View(bg, "order-42"); v.Status == workflow.StatusFailed {
		t.Fatalf("the observer's panic failed the run: %+v", v.Err)
	}
	if out, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("order-42")); err != nil || out != "paid" || charges != 1 {
		t.Fatalf("%q %v, charged %d times", out, err, charges)
	}
}

// inlineLog keeps every status notice of RunInline, per run, in order.
type inlineLog struct {
	mu  sync.Mutex
	by  map[workflow.RunID][]workflow.Observed
	bad func(o workflow.Observed) // set: called after keeping o, may panic
}

func (l *inlineLog) observe(o workflow.Observed) {
	if o.Status == "" && o.Left == "" { // a record notice
		return
	}
	l.mu.Lock()
	if l.by == nil {
		l.by = map[workflow.RunID][]workflow.Observed{}
	}
	l.by[o.Run] = append(l.by[o.Run], o)
	bad := l.bad
	l.mu.Unlock()
	if bad != nil {
		bad(o)
	}
}

// check holds RunInline to the rule: every running notice is followed by
// exactly one notice with Left, before the next running notice of the run,
// and none is left open; each pass has its own id, which its end and every
// status notice it sends carry. It reports whether an end like want was told.
func (l *inlineLog) check(t *testing.T, want journal.PassLeft, status journal.RunStatus) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	found, ids := false, map[string]bool{}
	for run, seen := range l.by {
		open, pass := false, ""
		for i, o := range seen {
			switch {
			case o.Status == journal.RunRunning && o.Left != "":
				t.Errorf("run %s notice %d: a running notice says it left (%s)", run, i, o.Left)
			case o.Status == journal.RunRunning:
				if open {
					t.Errorf("run %s notice %d: a pass started before the last one ended: %v", run, i, seen)
				}
				open = true
				if o.Pass == "" || ids[o.Pass] {
					t.Errorf("run %s notice %d: pass id %q is empty or not new", run, i, o.Pass)
				}
				ids[o.Pass], pass = true, o.Pass
			case o.Left != "" && o.Pass != pass:
				t.Errorf("run %s notice %d: pass %s ended under id %q", run, i, pass, o.Pass)
			case o.Left == "" && o.Pass != "" && (!open || o.Pass != pass):
				t.Errorf("run %s notice %d: pass id %q on a notice outside that pass: %+v", run, i, o.Pass, o)
			case o.Left != "":
				if !open {
					t.Errorf("run %s notice %d: a pass ended (%s) that never started: %v", run, i, o.Left, seen)
				}
				open = false
				if o.Left != journal.PassSettled && o.Status != "" {
					t.Errorf("run %s notice %d: an end that settled nothing has status %s", run, i, o.Status)
				}
				found = found || (o.Left == want && (status == "" || o.Status == status))
			}
		}
		if open {
			t.Errorf("run %s: a pass started and never ended: %v", run, seen)
		}
	}
	if !found {
		t.Errorf("no pass ended %s %s: %v", want, status, l.by)
	}
}

// inlineSettleFault is a store whose first Settle is refused with err and
// changes nothing.
type inlineSettleFault struct {
	journal.InlineStore
	err error
	hit atomic.Bool
}

func (f *inlineSettleFault) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if f.hit.CompareAndSwap(false, true) {
		return nil, f.err
	}
	return f.InlineStore.Settle(ctx, l, s)
}

// keyless is JSON that cannot open a saved record or signal while down.
type keyless struct {
	journal.Codec
	down *atomic.Bool
}

func (c *keyless) Unmarshal(ctx context.Context, i journal.CodecInfo, b []byte, v any) error {
	if c.down.Load() && i.Payload != journal.PayloadInput {
		return &journal.MissingKeyError{Need: "seal:k7"}
	}
	return c.Codec.Unmarshal(ctx, i, b, v)
}

// Every way a pass of RunInline can end tells its Observers exactly once,
// after the running notice and before the next one (engine/passend_test.go
// walks the same ways through the engine).
func TestEveryInlinePassEndsOnce(t *testing.T) {
	type way struct {
		left   journal.PassLeft
		status journal.RunStatus
		run    func(t *testing.T, l *inlineLog)
	}
	settled := func(s journal.RunStatus, run func(t *testing.T, l *inlineLog)) way {
		return way{journal.PassSettled, s, run}
	}
	ways := map[string]way{
		"done":            settled(journal.RunDone, inlineDone),
		"failed":          settled(journal.RunFailed, inlineFailed),
		"changed":         settled(journal.RunChanged, inlineChanged),
		"cancelled":       settled(journal.RunCancelled, inlineTimedOut),
		"waiting":         settled(journal.RunWaiting, inlineWaiting),
		"retried":         settled(journal.RunQueued, inlineRetried),
		"snoozed":         settled(journal.RunQueued, inlineSnoozed),
		"continued":       settled(journal.RunDone, inlineContinued),
		"observer panics": {journal.PassGaveBack, "", inlineObserverPanics},
		"codec down":      {journal.PassGaveBack, "", inlineCodecDown},
		"lease lost":      {journal.PassLeaseLost, "", func(t *testing.T, l *inlineLog) { inlineSettleFails(t, l, journal.ErrLeaseLost) }},
		"settle failed":   {journal.PassSettleFailed, "", func(t *testing.T, l *inlineLog) { inlineSettleFails(t, l, errors.New("store unreachable")) }},
		"ctx cancelled":   {journal.PassStopped, "", inlineCtxCancelled},
	}
	for name, w := range ways {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := &inlineLog{}
			w.run(t, l)
			l.check(t, w.left, w.status)
		})
	}
}

func inlineDone(t *testing.T, l *inlineLog) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Observe(l.observe)); err != nil {
		t.Fatal(err)
	}
}

func inlineFailed(t *testing.T, l *inlineLog) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		return "", workflow.Permanent(errors.New("declined"))
	})
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Observe(l.observe)); err == nil {
		t.Fatal("the run did not fail")
	}
}

func inlineChanged(t *testing.T, l *inlineLog) {
	st := journal.NewMemoryJournal()
	sig := workflow.NewSignal[string]("go")
	first := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Run(ctx, "one", func(context.Context) (int, error) { return 1, nil }); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "go", sig)
	}, workflow.Accepts(sig))
	if _, err := workflow.RunInline(bg, first, "x", workflow.Store(st), workflow.RunIDOf("r")); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	type card struct{ Last4 string }
	second := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Run(ctx, "one", func(context.Context) (card, error) { return card{}, nil }); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "go", sig)
	}, workflow.Accepts(sig))
	_, _ = workflow.RunInline(bg, second, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Observe(l.observe))
}

func inlineTimedOut(t *testing.T, l *inlineLog) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "slow", func(c context.Context) (string, error) {
			<-c.Done()
			return "", c.Err()
		})
	}, workflow.Timeout(100*time.Millisecond))
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Observe(l.observe))
}

func inlineWaiting(t *testing.T, l *inlineLog) {
	sig := workflow.NewSignal[string]("go")
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Wait(ctx, "go", sig)
	}, workflow.Accepts(sig))
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Observe(l.observe)); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
}

func inlineRetried(t *testing.T, l *inlineLog) {
	n := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		if n++; n == 1 {
			return "", errors.New("not yet")
		}
		return in, nil
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 2, Initial: 20 * time.Millisecond}))
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Observe(l.observe)); err != nil {
		t.Fatal(err)
	}
}

func inlineSnoozed(t *testing.T, l *inlineLog) {
	n := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		if n++; n == 1 {
			return "", workflow.Snooze(20 * time.Millisecond)
		}
		return in, nil
	})
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Observe(l.observe)); err != nil {
		t.Fatal(err)
	}
}

func inlineContinued(t *testing.T, l *inlineLog) {
	self := workflow.Ref[int, int]("f")
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n == 1 {
			return 2, nil
		}
		return 0, self.ContinueAsNew(ctx, 1)
	})
	if _, err := workflow.RunInline(bg, fl, 0, workflow.Observe(l.observe)); err != nil {
		t.Fatal(err)
	}
	l.check(t, journal.PassSettled, journal.RunQueued)
}

func inlineObserverPanics(t *testing.T, l *inlineLog) {
	l.bad = func(o workflow.Observed) {
		if o.Status == journal.RunRunning {
			panic("observer broke")
		}
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
	defer func() {
		if recover() == nil {
			t.Error("the Observer's panic was not raised again")
		}
	}()
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Observe(l.observe))
}

func inlineCodecDown(t *testing.T, l *inlineLog) {
	var down atomic.Bool
	st := journal.NewMemoryJournal()
	s := journal.WithCodec(st, &keyless{Codec: codec.JSON(), down: &down})
	sig := workflow.NewSignal[string]("go")
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Run(ctx, "one", func(context.Context) (int, error) { return 1, nil }); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "go", sig)
	}, workflow.Accepts(sig))
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Store(s), workflow.RunIDOf("r")); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	down.Store(true)
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(s), workflow.RunIDOf("r"), workflow.Observe(l.observe))
}

func inlineSettleFails(t *testing.T, l *inlineLog, err error) {
	s := &inlineSettleFault{InlineStore: journal.NewMemoryJournal(), err: err}
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
	if _, got := workflow.RunInline(bg, fl, "x", workflow.Store(s), workflow.Observe(l.observe)); got == nil {
		t.Fatal("a refused settle returned no error")
	}
}

func inlineCtxCancelled(t *testing.T, l *inlineLog) {
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "slow", func(c context.Context) (string, error) {
			cancel()
			<-c.Done()
			return "", c.Err()
		})
	})
	if _, err := workflow.RunInline(ctx, fl, "x", workflow.Observe(l.observe), workflow.Grace(10*time.Millisecond)); err == nil {
		t.Fatal("a cancelled run returned no error")
	}
}
