package contracttest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
)

// shop is a bank and a courier that count what they were asked.
type shop struct {
	asked  int
	refuse map[string]error
}

func (s *shop) act(name string) funcAct[string, string] {
	return keyedAct(name, func(_ context.Context, in string) (string, error) {
		s.asked++
		return name + " " + in, s.refuse[name]
	})
}

// saga charges, books a courier, and gives the money back when none comes.
func (s *shop) saga() workflow.Flow[string, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", s.act("charge"), in); err != nil {
			return "", err
		}
		charge, _ := workflow.LastCall(ctx)
		label, err := workflow.Do(ctx, "courier", s.act("courier"), in)
		if err != nil {
			_, undo := workflow.Do(workflow.Compensating(ctx, charge), "refund", s.act("refund"), in)
			return "", errors.Join(err, undo)
		}
		return label, nil
	})
}

func (s *shop) run(st journal.InlineStore, opts ...workflow.InlineOption) (string, error) {
	return workflow.RunInline(bg, s.saga(), "42", append(opts, workflow.Store(st), workflow.RunIDOf("order-42"))...)
}

// A plain job that failed answers with its failure when it is run again, as a
// flow does, and runs nothing until it is reset.
func TestAFailedJobAnswersWithItsFailure(t *testing.T) {
	full := errors.New("the disk is full")
	codes := workflow.NewErrorCodes().MustRegister("app/full", full)
	st, ran, fails := journal.NewMemoryJournal(), 0, true
	job := workflow.Define("report", func(workflow.Ctx, string) (string, error) {
		if ran++; fails {
			return "", full
		}
		return "report", nil
	})
	run := func(opts ...workflow.InlineOption) (string, error) {
		return workflow.RunInline(bg, job, "may", append(opts, workflow.Store(st), workflow.RunIDOf("r"), workflow.WithErrors(codes))...)
	}
	_, first := run()
	fails = false
	for range 2 {
		_, err := run()
		var re *workflow.RunError
		if !errors.As(err, &re) || re.Status != workflow.StatusFailed || !re.Resumable || !errors.Is(err, full) || err.Error() != first.Error() || ran != 1 {
			t.Fatalf("%v (first %v), ran %d times", err, first, ran)
		}
	}
	if out, err := run(workflow.ResetFrom("~body")); out != "report" || err != nil || ran != 2 {
		t.Fatalf("%q %v, ran %d times", out, err, ran)
	}
}

// A run that may never be reset says so, and not how to reset it.
func TestAResetOfARunThatCannotBeReset(t *testing.T) {
	cancelled := func(st journal.InlineStore, run journal.RunID) {
		b, err := st.Begin(bg, journal.BeginRequest{Run: run, Operator: true})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Settle(bg, b.Lease, journal.Settlement{Run: run, Status: journal.RunCancelled}); err != nil {
			t.Fatal(err)
		}
	}
	for _, refund := range []error{nil, errors.New("the connection broke")} {
		s, st := &shop{refuse: map[string]error{"courier": errors.New("no driver"), "refund": refund}}, journal.NewMemoryJournal()
		_, _ = s.run(st)
		cancelled(st, "order-42")
		asked := s.asked
		for _, key := range []string{"courier#0", "charge#0", "nobody#0"} {
			if _, err := s.run(st, workflow.ResetFrom(key)); !errors.Is(err, workflow.ErrRunEnded) || strings.Contains(err.Error(), "ResetFrom") ||
				strings.Contains(err.Error(), "NextKey") {
				t.Errorf("from %s: %v", key, err)
			}
		}
		if s.asked != asked {
			t.Errorf("a refused reset asked for %d more", s.asked-asked)
		}
	}
	// A child whose refund ran is pointed to the run it is part of.
	s, st := &shop{refuse: map[string]error{"courier": errors.New("no driver")}}, journal.NewMemoryJournal()
	parent := workflow.Define("parent", func(ctx workflow.Ctx, in string) (string, error) {
		_ = workflow.Event(ctx, "note", "before")
		return workflow.Call(ctx, "kid", s.saga(), in)
	})
	_, _ = workflow.RunInline(bg, parent, "42", workflow.Store(st), workflow.RunIDOf("p"))
	v, err := st.View(bg, "p")
	if err != nil || len(v.Children) != 1 {
		t.Fatal(v.Children, err)
	}
	_, err = workflow.RunInline(bg, s.saga(), "42", workflow.Store(st), workflow.RunIDOf(v.Children[0].Run), workflow.ResetFrom("courier#0"))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "in the place of run p") {
		t.Fatalf("%v", err)
	}
}

// The plan of a reset refuses what the reset refuses, in the same words: a
// cancelled run, and a child whose end the run above it took. A child whose end
// nobody took, or whose parent was cancelled, is reset alone.
func TestThePlanRefusesWhatTheResetRefuses(t *testing.T) {
	hold := workflow.NewSignal[string]("hold")
	kid := workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
		if in == "waits" {
			return workflow.Wait(ctx, "hold", hold)
		}
		return workflow.Run(ctx, "work", func(context.Context) (string, error) {
			if in == "fails" {
				return "", errNo
			}
			return "done", nil
		}, workflow.ReadOnly())
	}, workflow.Accepts(hold))
	group := func(each, all bool) func(workflow.Ctx) error {
		return func(ctx workflow.Ctx) error {
			ins, opts := []string{"fails", "waits"}, []workflow.SpawnOption{}
			if all {
				ins = ins[:1]
			}
			if each {
				opts = append(opts, workflow.ReportEach())
			}
			g, err := workflow.Spawn(ctx, "kids", kid, ins, opts...)
			if err != nil {
				return err
			}
			if each {
				_, err = workflow.Wait(ctx, "first", g.Ended())
			} else {
				_, err = workflow.Wait(ctx, "all", g.Done())
			}
			if err == nil {
				_, err = workflow.Wait(ctx, "hold", hold)
			}
			return err
		}
	}
	call := func(in string) func(workflow.Ctx) error {
		return func(ctx workflow.Ctx) error {
			_, _ = workflow.Call(ctx, "kid", kid, in)
			_, err := workflow.Wait(ctx, "hold", hold)
			return err
		}
	}
	const took, ended = "took the end of child", "was cancelled"
	for name, c := range map[string]struct {
		body   func(workflow.Ctx) error
		cancel string // whom: the parent or the child
		want   string // "": the reset is allowed
	}{
		"its parent's Call took the end":              {call("fails"), "", took},
		"the group is over":                           {group(false, true), "", took},
		"the group still waits for another":           {group(false, false), "", ""},
		"its end was taken before the group was over": {group(true, false), "", took},
		"the parent was cancelled":                    {call("works"), "parent", ""}, // a failed child would end with it
		"the child itself was cancelled":              {group(false, false), "child", ended},
	} {
		st := journal.NewMemoryJournal()
		top := workflow.Define("top", func(ctx workflow.Ctx, _ string) (string, error) { return "", c.body(ctx) }, workflow.Accepts(hold))
		if _, err := workflow.RunInline(bg, top, "x", workflow.Store(st), workflow.RunIDOf("p")); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(name, err)
		}
		read := func(id workflow.RunID) (journal.View, error) { return st.View(bg, id) }
		up, err := read("p")
		if err != nil || len(up.Children) == 0 {
			t.Fatal(name, up.Children, err)
		}
		id := up.Children[0].Run // the one that ended
		if c.cancel != "" {
			who := map[string]journal.RunID{"parent": "p", "child": id}[c.cancel]
			b, err := st.Begin(bg, journal.BeginRequest{Run: who, Operator: true})
			if err != nil {
				t.Fatal(name, err)
			}
			if _, err := st.Settle(bg, b.Lease, journal.Settlement{Run: who, Status: journal.RunCancelled}); err != nil {
				t.Fatal(name, err)
			}
		}
		v, err := read(id)
		if err != nil {
			t.Fatal(name, err)
		}
		req := journal.ResetRequest{From: journal.FromStart, Inline: true}
		_, planned := journal.PlanReset(v, req, read)
		b, err := st.Begin(bg, journal.BeginRequest{Run: id, Operator: true})
		if err != nil {
			t.Fatal(name, err)
		}
		_, err = st.Reset(bg, id, b.Lease, req)
		if fmt.Sprint(planned) != fmt.Sprint(err) || (err == nil) != (c.want == "") || !strings.Contains(fmt.Sprint(err), c.want) {
			t.Errorf("%s: the plan says %v and the reset %v, want %q", name, planned, err, c.want)
		}
	}
}

// A body of another version gets ErrPinned from a failed job, as from a flow.
func TestAFailedJobOfAnotherVersion(t *testing.T) {
	st := journal.NewMemoryJournal()
	run := func(opts ...workflow.DefineOption) error {
		fl := workflow.Define("j", func(workflow.Ctx, string) (string, error) { return "", errors.New("broken") }, opts...)
		_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
		return err
	}
	if err := run(); err == nil || err.Error() != "broken" {
		t.Fatal(err)
	}
	if err := run(workflow.Version(2)); !errors.Is(err, workflow.ErrPinned) {
		t.Fatal(err)
	}
	if err := run(workflow.Version(2), workflow.UpgradeFrom(1)); err == nil || err.Error() != "broken" {
		t.Fatal(err)
	}
}

// A run that stopped as changed with no saved call, on an input that did not
// decode, is not continued: the refusal names the reset, and that works once
// the type reads the input.
func TestAChangedJobNamesTheWayOn(t *testing.T) {
	st, ran := journal.NewMemoryJournal(), 0
	type strict struct {
		N int
		M *int `workflow:"required"`
	}
	type mild struct {
		N int
		M *int
	}
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
	step := func(ctx workflow.Ctx) (string, error) {
		return workflow.Run(ctx, "a", func(context.Context) (string, error) { ran++; return "ok", nil })
	}
	if _, err := workflow.RunInline(bg, workflow.Define("f", func(ctx workflow.Ctx, _ strict) (string, error) {
		return step(ctx)
	}), strict{N: 1}, opts...); !errors.Is(err, workflow.ErrChanged) || ran != 0 {
		t.Fatal(err, ran)
	}
	fixed := workflow.Define("f", func(ctx workflow.Ctx, _ mild) (string, error) { return step(ctx) })
	if _, err := workflow.RunInline(bg, fixed, mild{N: 1}, opts...); !errors.Is(err, workflow.ErrMisuse) ||
		!strings.Contains(err.Error(), `reset it from "~body"`) || ran != 0 {
		t.Fatalf("%v, ran %d times", err, ran)
	}
	if out, err := workflow.RunInline(bg, fixed, mild{N: 1}, append(opts, workflow.ResetFrom("~body"))...); out != "ok" || err != nil || ran != 1 {
		t.Fatalf("%q %v, ran %d times", out, err, ran)
	}
}

// A refused inline reset says how to go on, and each way works there: the refund
// nobody knows about is sent again under its own key, and a new run ships.
func TestInlineAnswersARefusal(t *testing.T) {
	st := journal.NewMemoryJournal()
	var ships atomic.Int32
	charges, refunds := map[string]bool{}, map[string]int{}
	fl := workflow.Define("words", func(ctx workflow.Ctx, _ string) (string, error) {
		once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
		if _, err := workflow.Do(ctx, "charge", tryAct(true, func(ctx context.Context) (string, error) {
			charges[callKey(ctx)] = true
			return "ok", nil
		}), "x", once); err != nil {
			return "", err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := workflow.Run(ctx, "ship", func(context.Context) (string, error) {
			if ships.Add(1) == 1 {
				return "", workflow.Permanent(errors.New("no courier"))
			}
			return "ok", nil
		}, once); err != nil {
			_, uerr := workflow.Do(workflow.Compensating(ctx, ref), "refund", tryAct(true, func(ctx context.Context) (string, error) {
				if refunds[callKey(ctx)]++; refunds[callKey(ctx)] == 1 {
					return "", errors.New("the reply was lost")
				}
				return "ok", nil
			}), "x", once)
			return "", errors.Join(err, uerr)
		}
		return "shipped", nil
	})
	run := func(id workflow.RunID, o ...workflow.InlineOption) (string, error) {
		return workflow.RunInline(bg, fl, "x", append(o, workflow.Store(st), workflow.RunIDOf(id))...)
	}
	refused := func(from, way string) {
		t.Helper()
		_, err := run("r", workflow.ResetFrom(from))
		var no *journal.ForwardError
		if !errors.Is(err, workflow.ErrMisuse) || !errors.As(err, &no) || !slices.ContainsFunc(no.Ways, func(w journal.Way) bool { return strings.HasPrefix(w.Text, way) }) {
			t.Fatalf("a reset from %s: %v, want the way on %q", from, err, way)
		}
	}
	if _, err := run("r"); err == nil {
		t.Fatal("it shipped at once")
	}
	refused("ship#0", "reset from refund#0, which sends it again under its own key")
	if _, err := run("r", workflow.ResetFrom("refund#0")); err == nil || strings.Contains(err.Error(), "lost") {
		t.Fatalf("the refund sent again: %v", err)
	}
	refused("refund#0", "start a new run, with a new RunIDOf")
	if out, err := run("r2"); err != nil || out != "shipped" || len(charges) != 2 || len(refunds) != 1 {
		t.Errorf("%q, %v, %d charges and %d refunds, want the new run's charge beside the first, and one refund", out, err, len(charges), len(refunds))
	}
	none := workflow.Define("none", func(workflow.Ctx, string) (string, error) { return "", nil })
	if _, err := workflow.RunInline(bg, none, "x", workflow.NextKey("a#0")); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "ResetFrom") {
		t.Errorf("NextKey without a reset: %v", err)
	}
}

// The file store lets an operator reset a run whose pass is running in the same process.
func TestAResetOfARunWhosePassIsRunning(t *testing.T) {
	st := filestore.Dir(t.TempDir())
	in, release := make(chan bool), make(chan bool)
	var n atomic.Int32
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		return workflow.Do(ctx, "charge", keyedAct("charge", func(context.Context, string) (string, error) {
			if n.Add(1) == 1 {
				close(in)
				<-release
			}
			return "ok", nil
		}), "x")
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

// The preview of a reset with DropSignals shows signals the reset will not offer.
func TestThePlanOfAResetThatDropsSignals(t *testing.T) {
	st := journal.NewMemoryJournal()
	ok := workflow.NewSignal[int]("ok")
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", ok) }, workflow.Accepts(ok))
	_, _ = workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r"), workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
		return []byte("1"), nil
	}))
	v, _ := st.View(bg, "r")
	p, err := journal.PlanReset(v, journal.ResetRequest{From: "w#0", DropSignals: true}, nil)
	if err != nil || p.Again[0].Signal != "" {
		t.Fatalf("the plan of a reset that drops taken signals says the wait takes %q (%v)", p.Again[0].Signal, err)
	}
}

// mailer sends a mail once per key, and counts what it was asked.
type mailer struct {
	full  map[string]bool // these mailboxes refuse
	asked map[string]int
	done  map[string]bool // by key
	sent  map[string]int
}

func (*mailer) Name() string { return "mail" }

func (m *mailer) Run(ctx context.Context, to string) (string, error) {
	key, _ := workflow.CallKey(ctx)
	m.asked[to]++
	if m.full[to] {
		return "", errors.New("mailbox full")
	}
	if !m.done[key] {
		m.done[key] = true
		m.sent[to]++
	}
	return "sent to " + to, nil
}

// teller tells the key of each of its calls.
type teller struct{ keys *sync.Map }

func (teller) Name() string { return "tell" }

func (t teller) Run(ctx context.Context, id string) (string, error) {
	k, _ := workflow.CallKey(ctx)
	t.keys.Store(id, k)
	return "", nil
}

// Three mails go out in a loop that goes on after a failure. A reset from the one
// that failed asks for it again, and nobody who has the mail gets a second one.
func TestAMailLoopAfterAReset(t *testing.T) {
	m := &mailer{full: map[string]bool{"alice": true}, asked: map[string]int{}, done: map[string]bool{}, sent: map[string]int{}}
	fl := workflow.Define("news", func(ctx workflow.Ctx, _ int) (int, error) {
		var errs []error
		for _, to := range []string{"bob", "alice", "carol"} {
			_, err := workflow.Do(ctx, "mail", m, to)
			errs = append(errs, err)
		}
		return 0, errors.Join(errs...)
	})
	st := journal.NewMemoryJournal()
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
	if _, err := workflow.RunInline(bg, fl, 0, opts...); err == nil {
		t.Fatal("a full mailbox did not fail the run")
	}
	m.full = nil
	v, err := st.View(bg, "r")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.RunInline(bg, fl, 0, append(opts, workflow.ResetFrom(v.Anchor))...); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(m.sent, m.asked); got != "map[alice:1 bob:1 carol:1] map[alice:2 bob:1 carol:2]" {
		t.Fatalf("mails and requests: %s", got)
	}
}
