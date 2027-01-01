package contracttest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A branch charges at a provider with no key, which needs longer than the grace. Beside it
// the body takes the end of a child that an operator reset since the pass read it. The store
// refuses that take, and the run still has its lease: so the charge at work is waited for and
// its answer saved, as beside any other fault, and is not made a second time.
func TestACallBesideAWithdrawnEndIsNotForgotten(t *testing.T) {
	const grace = 10 * time.Millisecond
	began, answer := make(chan struct{}), make(chan struct{})
	var charged, kidTries atomic.Int32
	never := workflow.NewSignal[int]("never")
	kid := workflow.Define("kid", func(ctx workflow.Ctx, id string) (string, error) {
		if id == "waits" { // it keeps the group open, so the other one may be reset alone
			_, err := workflow.Wait(ctx, "never", never)
			return "", err
		}
		if kidTries.Add(1) == 1 {
			return "", errors.New("the first attempt fails")
		}
		return "second", nil
	}, workflow.Accepts(never))
	charge := plainAct("charge", func(context.Context, string) (string, error) {
		if charged.Add(1) > 1 {
			return "the second charge", nil
		}
		close(began)
		<-answer
		return "the charge", nil
	})
	st := journal.NewMemoryJournal()
	resetKid := func() error {
		v, err := st.View(bg, "p")
		if err != nil {
			return err
		}
		for _, l := range v.Children {
			c, err := st.View(bg, l.Run)
			if err != nil {
				return err
			}
			if c.Status != journal.RunFailed {
				continue
			}
			b, err := st.Begin(bg, journal.BeginRequest{Run: l.Run, Operator: true, Now: time.Now()})
			if err != nil {
				return err
			}
			_, err = st.Reset(bg, l.Run, b.Lease, journal.ResetRequest{From: journal.FromBody, Now: time.Now(), Inline: true})
			return err
		}
		return errors.New("no child failed")
	}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		g, err := workflow.Spawn(ctx, "kids", kid, []string{"fails", "waits"}, workflow.ReportEach())
		if err != nil {
			return "", err
		}
		pay := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
		if _, err := workflow.Run(ctx, "operator", func(context.Context) (bool, error) {
			<-began
			return true, resetKid()
		}); err != nil {
			return "", err
		}
		one, err := workflow.Wait(ctx, "one", g.Ended())
		if err != nil {
			return "", err
		}
		paid, err := pay.Get(ctx)
		return one.Out + ", " + paid, err
	})
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("p"), workflow.Grace(grace)}
	first := make(chan error, 1)
	go func() { _, err := workflow.RunInline(bg, fl, "x", opts...); first <- err }()
	isEarly := false
	var err error
	select {
	case err = <-first:
		isEarly = true
	case <-time.After(50 * grace):
	}
	close(answer)
	if !isEarly {
		err = <-first
	}
	if !errors.Is(err, journal.ErrWithdrawn) {
		t.Fatalf("setting: the first pass ends with %v, want the take of a withdrawn end refused", err)
	}
	if isEarly {
		t.Errorf("the run was given back while its charge was still at work, though it had its lease")
	}
	out, err := workflow.RunInline(bg, fl, "x", opts...)
	if charged.Load() != 1 || out != "second, the charge" || err != nil {
		t.Errorf("charged %d times in one process that never died; the run returned %q, %v", charged.Load(), out, err)
	}
}

// heldChild is a store in which another process holds each run but the one named run. It says so
// once began is closed.
type heldChild struct {
	journal.InlineStore
	run   workflow.RunID
	began chan struct{}
}

func (h heldChild) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Run == h.run {
		return h.InlineStore.Begin(ctx, req)
	}
	<-h.began
	return journal.Begun{}, fmt.Errorf("%w: run %s", journal.ErrLeaseLost, req.Run)
}

// The same beside a child that another process holds: its lease is not the one of the run that
// called it, which waits for its charge before it is given back.
func TestACallBesideAChildHeldElsewhereIsNotForgotten(t *testing.T) {
	const grace = 10 * time.Millisecond
	began, answer := make(chan struct{}), make(chan struct{})
	kid := workflow.Define("kid", func(workflow.Ctx, string) (string, error) { return "", nil })
	charge := plainAct("charge", func(context.Context, string) (string, error) {
		close(began)
		<-answer
		return "the charge", nil
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
		return workflow.Call(ctx, "kid", kid, in)
	})
	st := journal.NewMemoryJournal()
	first := make(chan error, 1)
	go func() {
		_, err := workflow.RunInline(bg, fl, "x", workflow.Store(heldChild{st, "p", began}), workflow.RunIDOf("p"), workflow.Grace(grace))
		first <- err
	}()
	<-began
	isEarly := false
	var err error
	select {
	case err = <-first:
		isEarly = true
	case <-time.After(50 * grace):
	}
	close(answer)
	if !isEarly {
		err = <-first
	}
	if !errors.Is(err, journal.ErrLeaseLost) {
		t.Fatalf("setting: the pass ends with %v, want the lease of the child refused", err)
	}
	if isEarly {
		t.Errorf("the run was given back while its charge was still at work, though it had its lease")
	}
	v, err := st.View(bg, "p")
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == "charge#0" })
	if i < 0 || v.Records[i].Status != journal.StatusDone {
		t.Errorf("the charge answered, and the records are %+v", v.Records)
	}
}
