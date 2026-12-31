package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

type errorsOnlyTB struct{ errs []string }

func (*errorsOnlyTB) Helper()                     {}
func (*errorsOnlyTB) Logf(string, ...any)         {}
func (b *errorsOnlyTB) Errorf(f string, a ...any) { b.errs = append(b.errs, fmt.Sprintf(f, a...)) }
func (b *errorsOnlyTB) Fatalf(f string, a ...any) { b.Errorf(f, a...) }

func divergedHistory(t *testing.T) (workflowtest.History, []workflow.Definition) {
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

func TestReplayWithACancelledCtx(t *testing.T) {
	h, bad := divergedHistory(t)
	ctx, c := context.WithCancel(bg)
	c()
	if len(workflowtest.Replay(ctx, bad, []workflowtest.History{h})) == 0 {
		t.Fatal("a diverged history passes the gate when the ctx ended")
	}
}

func TestReplayOfAKeyedHash(t *testing.T) {
	h, bad := divergedHistory(t)
	h.KeyHash = "hmac-sha256/k1"
	if len(workflowtest.Replay(bg, bad, []workflowtest.History{h})) == 0 {
		t.Fatal("a diverged history of an encrypted store passes the gate")
	}
}

// Check fails the pattern the spec prescribes for reading the time.
func TestCheckAcceptsTheTimeReadInARun(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (time.Time, error) {
		return workflow.Run(ctx, "now", func(context.Context) (time.Time, error) { return time.Now(), nil })
	})
	b := &errorsOnlyTB{}
	_, _ = workflowtest.Check(b, fl, 0)
	if len(b.errs) > 0 {
		t.Fatal(b.errs)
	}
}

// The replay gate fails unchanged code over a kept signal nobody waits for.
func TestReplayWithASignalNobodyWaitsFor(t *testing.T) {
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

type logTB struct{ all []string }

func (*logTB) Helper()                     {}
func (b *logTB) Logf(f string, a ...any)   { b.all = append(b.all, fmt.Sprintf(f, a...)) }
func (b *logTB) Errorf(f string, a ...any) { b.Logf(f, a...) }
func (b *logTB) Fatalf(f string, a ...any) { b.Logf(f, a...) }

func TestCheckNamesEqualCalls(t *testing.T) {
	child := workflow.Define("pay", func(workflow.Ctx, string) (string, error) { return "", nil })
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, _ = workflow.Call(ctx, "pay", child, "a")
		_, err := workflow.Call(ctx, "pay", child, "a")
		return 0, err
	})
	b := &logTB{}
	_, _ = workflowtest.Check(b, fl, 0)
	if !strings.Contains(strings.Join(b.all, " "), "equal") {
		t.Fatalf("Check says nothing about two equal Calls: %q", b.all)
	}
}

var errPlain = errors.New("plain")

type shopErr struct{}

func (*shopErr) Error() string { return "shop" }

// Check lists the errors a flow asks for and no code stands for.
func TestCheckListsUnregisteredErrors(t *testing.T) {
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
	b := &logTB{}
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
func TestCheckNamesEqualItems(t *testing.T) {
	child := workflow.Define("pay", func(workflow.Ctx, string) (string, error) { return "", nil })
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		g, err := workflow.Spawn(ctx, "pay", child, []string{"a", "a", "b"})
		if err != nil {
			return 0, err
		}
		_, err = workflow.Wait(ctx, "w", g.Done())
		return 0, err
	})
	b, meant := &logTB{}, &logTB{}
	_, _ = workflowtest.Check(b, fl, 0)
	_, _ = workflowtest.Check(meant, fl, 0, workflowtest.AllowEqual("pay"))
	if !strings.Contains(strings.Join(b.all, " "), "1 item(s) equal") || len(meant.all) > 0 {
		t.Fatalf("%q, and when it is meant %q", b.all, meant.all)
	}
}

// The gate reads the kept signals a run may still take, and no other.
func TestReplayReadsOnlyLiveSignals(t *testing.T) {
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

func TestReplayStartsNoRun(t *testing.T) {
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
