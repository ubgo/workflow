package workflow_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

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
		b, err := st.Begin(bg, journal.BeginRequest{Run: "j", Flow: "job", Version: 1, Input: []byte(input), InputFP: "x", KeyHash: "sha256", Codec: "json", Now: now})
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
