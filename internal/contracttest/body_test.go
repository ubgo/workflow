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
)

// A plain job that read its key and is done says so, or a reset of its parent
// would warn of a repeat that its provider matches.
func TestADoneJobSaysThatItReadItsKey(t *testing.T) {
	for _, reads := range []bool{false, true} {
		st := journal.NewMemoryJournal()
		job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
			if reads {
				workflow.CallKey(ctx)
			}
			return "", nil
		})
		if _, err := workflow.RunInline(bg, job, "x", workflow.Store(st), workflow.RunIDOf("j")); err != nil {
			t.Fatal(err)
		}
		if v, err := st.View(bg, "j"); err != nil || v.BodyKeyed != reads {
			t.Errorf("it read its key %v, and its run says %v (%v)", reads, v.BodyKeyed, err)
		}
	}
}

// A plain job stopped in its body is cut off, whether it read its key. A flow
// stopped before its first call saved anything is not: only its pass knows
// that its body is no plain job's.
func TestABodyStoppedUnsavedIsCutOff(t *testing.T) {
	for name, c := range map[string]struct {
		body func(ctx workflow.Ctx, stop func()) (string, error)
		cut  bool
	}{
		"a job": {func(ctx workflow.Ctx, stop func()) (string, error) { stop(); return "", ctx.Err() }, true},
		"a job that read its key": {func(ctx workflow.Ctx, stop func()) (string, error) {
			workflow.CallKey(ctx)
			stop()
			return "", ctx.Err()
		}, true},
		"a flow": {func(ctx workflow.Ctx, _ func()) (string, error) {
			return workflow.Run(ctx, "pay", func(context.Context) (string, error) { return "paid", nil })
		}, false},
	} {
		st := journal.NewMemoryJournal()
		ctx, stop := context.WithCancel(bg)
		before := workflow.Hook(workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { stop(); return ctx }})
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { return c.body(ctx, stop) })
		if _, err := workflow.RunInline(ctx, fl, "x", workflow.Store(st), workflow.RunIDOf("j"), before); err == nil {
			t.Fatal(name, "was not stopped")
		}
		b, err := st.Begin(bg, journal.BeginRequest{Run: "j", Operator: true, Now: time.Now()})
		if err != nil || b.BodyCut != c.cut {
			t.Errorf("%s: cut off %v, want %v (%v)", name, b.BodyCut, c.cut, err)
		}
	}
}

// The host settles for itself when its own write fails or its worker is told
// to stop: it says that the body began also when the body read its key.
func TestAHostThatGivesBackSaysTheBodyWasCutOff(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		st := journal.NewMemoryJournal()
		job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
			if keyed {
				workflow.CallKey(ctx)
			}
			return "", nil
		})
		if _, err := workflow.RunInline(bg, job, "x", workflow.Store(&deaf{InlineStore: st}), workflow.RunIDOf("j")); err == nil {
			t.Fatal("the store is deaf")
		}
		if b, err := st.Begin(bg, journal.BeginRequest{Run: "j", Operator: true, Now: time.Now()}); err != nil || !b.BodyCut {
			t.Errorf("it read its key %v: cut off %v (%v)", keyed, b.BodyCut, err)
		}
	}
}

// deaf loses the end of every pass until a run was given back.
type deaf struct {
	journal.InlineStore
	gave bool
}

func (d *deaf) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if s.Abandon {
		d.gave = true
	} else if !d.gave {
		return nil, errors.New("the disk is full")
	}
	return d.InlineStore.Settle(ctx, l, s)
}

// A plain job's body acts, and its end is lost: the run is given back, and
// nobody knows what the body did. A later no settles it only when the body read
// its key, for then both tries were one request.
func TestJobGivenBackAfterItActed(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		st := journal.NewMemoryJournal()
		d := &deaf{InlineStore: st}
		job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
			if keyed {
				workflow.CallKey(ctx)
			}
			return "", workflow.Permanent(errors.New("no"))
		})
		run := func() error {
			_, err := workflow.RunInline(bg, job, "x", workflow.Store(d), workflow.RunIDOf("j"))
			return err
		}
		if err := run(); err == nil || !d.gave {
			t.Fatalf("the pass was not given back: %v", err)
		}
		var re *workflow.RunError
		if err := run(); !errors.As(err, &re) || re.Status != workflow.StatusFailed {
			t.Fatalf("the second pass: %v, want failed", err)
		}
		v, err := st.View(bg, "j")
		if err != nil {
			t.Fatal(err)
		}
		if s := v.Stands(); (len(s) == 0) != keyed {
			t.Errorf("reads its key %v: %+v may stand", keyed, s)
		}
	}
}

// A run of RunInline that was given back is cancelled: nothing of it stands when
// its body never began, and it may when the body did, whether it read its key.
func TestGivenBackInlineSaysWhetherTheBodyBegan(t *testing.T) {
	for _, began := range []bool{false, true} {
		st := journal.NewMemoryJournal()
		job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
			workflow.CallKey(ctx)
			return "", nil
		})
		opts := []workflow.InlineOption{workflow.Store(&deaf{InlineStore: st}), workflow.RunIDOf("j")}
		if !began {
			opts = append(opts, workflow.Observe(func(o journal.Observed) {
				if o.Status == journal.RunRunning {
					panic("a broken observer")
				}
			}))
		}
		func() {
			defer func() { _ = recover() }()
			_, _ = workflow.RunInline(bg, job, "x", opts...)
		}()
		b, err := st.Begin(bg, journal.BeginRequest{Run: "j", Operator: true, Now: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Settle(bg, b.Lease, journal.Settlement{Run: "j", Status: journal.RunCancelled, Now: time.Now()}); err != nil {
			t.Fatal(err)
		}
		v, err := st.View(bg, "j")
		if err != nil {
			t.Fatal(err)
		}
		if s := v.Stands(); (len(s) > 0) != began {
			t.Errorf("its body began %v, and what may stand is %+v", began, s)
		}
	}
}

// A pass whose input this code cannot read never calls the body, and says so.
func TestAPassThatNeverCalledItsBodySaysSo(t *testing.T) {
	for _, reads := range []bool{false, true} {
		st, input := journal.NewMemoryJournal(), `"x"`
		if !reads {
			input = `{"another":"version"}`
		}
		now := time.Now()
		b, err := st.Begin(bg, journal.BeginRequest{
			Run:     "j",
			Flow:    "job",
			Version: 1,
			Input:   []byte(input),
			InputFP: "x",
			KeyHash: "sha256",
			Codec:   "json",
			Now:     now,
		})
		if err != nil {
			t.Fatal(err)
		}
		called := false
		job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) { called = true; return "", nil })
		res := job.Pass(bg, journal.PassRequest{Run: "j", Pass: "p", Lease: b.Lease, Journal: st, Begun: b, Now: now,
			Clock: func(context.Context) (time.Time, error) { return now, nil }})
		if called != reads || res.Began != called {
			t.Errorf("the body was called %v, and the pass says %v (%v)", called, res.Began, res.Err)
		}
	}
}

// A plain job charges, and what it does next is refused with a clear no. That no does not
// speak for the charge: the run is no permanent one, and a reset sends the key again, so
// the provider does not charge twice. A job that asked for one thing is refused for good.
func TestANoOfAJobSpeaksForOneRequestOnly(t *testing.T) {
	child := workflow.Define("label", func(ctx workflow.Ctx, in string) (string, error) { return in, nil })
	for name, c := range map[string]struct {
		first func(ctx workflow.Ctx) error // what the job does before the request that is refused
		asks  bool                         // the refused request reads the key
		perm  bool
	}{
		"one request, refused":              {func(workflow.Ctx) error { return nil }, true, true},
		"a charge, then a refused request":  {func(ctx workflow.Ctx) error { callKey(ctx); return nil }, true, false},
		"a started run, then a refusal":     {func(ctx workflow.Ctx) error { _, err := child.Start(ctx, newHost(), "x"); return err }, false, false},
		"a charge, then a no without a key": {func(ctx workflow.Ctx) error { callKey(ctx); return nil }, false, true}, // nobody can see that these are two
	} {
		t.Run(name, func(t *testing.T) {
			st := journal.NewMemoryJournal()
			var keys []string
			job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
				if err := c.first(ctx); err != nil {
					return "", fmt.Errorf("setting: %w", err)
				}
				if c.asks {
					keys = append(keys, callKey(ctx))
				}
				return "", errNo
			})
			run := func(more ...workflow.InlineOption) error {
				_, err := workflow.RunInline(bg, job, "x", append(more, workflow.Store(st), workflow.RunIDOf("j"))...)
				return err
			}
			if err := run(); err == nil || strings.Contains(err.Error(), "setting") || workflow.IsPermanent(err) != c.perm {
				t.Errorf("the run ended %v, permanent %v, want %v", err, workflow.IsPermanent(err), c.perm)
			}
			if err := run(workflow.ResetFrom(journal.FromBody)); err == nil || strings.Contains(err.Error(), "setting") {
				t.Fatal(err)
			}
			if c.asks && (len(keys) != 2 || (keys[0] != keys[1]) != c.perm) {
				t.Errorf("the job sent %q, a new key %v, want %v", keys, keys[0] != keys[1], c.perm)
			}
		})
	}
}

// A plain job has no saved call, so a plan of its reset lists none. It says all the same
// that the body charges a second time: without a key, or under the new one that an operator
// asks for. The bank is what a real one is: it charges once for each key, and every time
// for no key.
func TestAPlanSaysThatAJobDoesItsWorkASecondTime(t *testing.T) {
	const noKey, newKey = "never read its key: what it did is done again", "NextKey gives it a new key"
	for name, c := range map[string]struct {
		reads bool     // the body reads its key
		end   error    // how it ends after the charge
		next  []string // the NextKey of the operator
		says  string   // the part of the plan's note, "" for no note
	}{
		"done without a key":              {says: noKey},
		"no answer, without a key":        {end: errLost, says: noKey},
		"done with a key":                 {reads: true},
		"no answer, with a key":           {reads: true, end: errLost},
		"done with a key, a new one":      {reads: true, next: []string{journal.FromBody}, says: newKey},
		"no answer with a key, a new one": {reads: true, end: errLost, next: []string{journal.FromBody}, says: newKey},
	} {
		t.Run(name, func(t *testing.T) {
			st, charges, byKey := journal.NewMemoryJournal(), 0, map[string]bool{}
			job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
				if c.reads {
					k, _ := workflow.CallKey(ctx)
					if byKey[k] {
						return "paid", nil
					}
					byKey[k] = true
				}
				charges++
				return "paid", c.end
			})
			run := func(more ...workflow.InlineOption) {
				_, _ = workflow.RunInline(bg, job, "x", append(more, workflow.Store(st), workflow.RunIDOf("j"))...)
			}
			run()
			v, err := st.View(bg, "j")
			if err != nil {
				t.Fatal(err)
			}
			plan, err := journal.PlanReset(v, journal.ResetRequest{From: journal.FromBody, NextKey: c.next}, nil)
			if err != nil {
				t.Fatal(err)
			}
			run(workflow.ResetFrom(journal.FromBody), workflow.NextKey(c.next...))
			if twice := charges == 2; twice != (c.says != "") {
				t.Fatalf("setting: %d charges", charges)
			}
			if said := strings.Join(plan.Notes, "\n"); !strings.Contains(said, c.says) || (c.says == "") != (said == "") {
				t.Errorf("the reset leaves %d charges, and its plan says %q, want %q", charges, said, c.says)
			}
		})
	}
}
