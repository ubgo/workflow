package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/workflowtest"
)

// TestOutput holds the program to output.txt, whose parts the page shows.
func TestOutput(t *testing.T) {
	var got bytes.Buffer
	if err := run(t.Context(), &got); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("output.txt")
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	for line := range strings.Lines(string(b)) {
		if !strings.HasPrefix(line, "# snippet:") {
			want.WriteString(line)
		}
	}
	if got.String() != want.String() {
		t.Fatalf("got:\n%s\nwant:\n%s", &got, &want)
	}
}

// histories are a run of fl that waits and one that is done.
func histories[In, Out any](t *testing.T, fl workflow.Flow[In, Out], in In) (waiting, done workflowtest.History) {
	t.Helper()
	store := filestore.Dir(t.TempDir())
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf("run")}
	if _, err := workflow.RunInline(t.Context(), fl, in, opts...); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	view := func() workflowtest.History {
		v, err := store.View(t.Context(), "run")
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	waiting = view()
	opts = append(opts, workflow.Clock(clock.NewFake(time.Now())), workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"box"`), nil }))
	if _, err := workflow.RunInline(t.Context(), fl, in, opts...); err != nil {
		t.Fatal(err)
	}
	return waiting, view()
}

type body = func(ctx workflow.Ctx, o Order) (string, error)

func act(name string) workflow.Action[Order, string] { return shop{&bytes.Buffer{}, name} }

func do(ctx workflow.Ctx, id, action string, o Order, opts ...workflow.CallOption) {
	_, _ = workflow.Do(ctx, id, act(action), o, opts...)
}

// The table of the page: what stops a waiting run, and what the check before a
// deploy finds in a done one.
func TestWhichChangesNeedAVersion(t *testing.T) {
	boxed := workflow.NewSignal[string]("boxed")
	child := func(version int) workflow.Flow[Order, string] {
		return workflow.Define("label.print", func(ctx workflow.Ctx, o Order) (string, error) { return "label", nil }, workflow.Version(version))
	}
	type noted struct {
		Order
		Note string `json:"note"`
	}
	type quiet struct {
		Order
		Note string `json:"note,omitempty"`
	}
	before := func(ctx workflow.Ctx, o Order) (string, error) {
		do(ctx, "charge", "charge", o)
		_, _ = workflow.Call(ctx, "label", child(1), o)
		_, _ = workflow.Wait(ctx, "packed", Packed)
		_ = workflow.Sleep(ctx, "night", time.Hour)
		do(ctx, "ship", "ship", o)
		return "done", nil
	}
	after := func(ctx workflow.Ctx, o Order, charge func(), sig workflow.Signal[string], night time.Duration, childVersion int, opts ...workflow.WaitOption) {
		charge()
		_, _ = workflow.Call(ctx, "label", child(childVersion), o)
		_, _ = workflow.Wait(ctx, "packed", sig, opts...)
		_ = workflow.Sleep(ctx, "night", night)
	}
	waiting, done := histories(t, workflow.Define("checkout", before, workflow.Accepts(Packed)), Order{ID: "1", Cents: 5})
	for _, row := range []struct {
		change       string
		stopsWaiting bool
		seenInDone   bool
		body         body
	}{
		{"nothing", false, false, before},
		{"a call before a saved one", true, true, func(ctx workflow.Ctx, o Order) (string, error) {
			do(ctx, "reserve", "reserve", o)
			return before(ctx, o)
		}},
		{"a call at the end", false, true, func(ctx workflow.Ctx, o Order) (string, error) {
			_, _ = before(ctx, o)
			do(ctx, "thanks", "mail", o)
			return "done", nil
		}},
		{"another id", true, true, func(ctx workflow.Ctx, o Order) (string, error) {
			after(ctx, o, func() { do(ctx, "pay", "charge", o) }, Packed, time.Hour, 1)
			do(ctx, "ship", "ship", o)
			return "done", nil
		}},
		{"a removed call", true, true, func(ctx workflow.Ctx, o Order) (string, error) {
			after(ctx, o, func() {}, Packed, time.Hour, 1)
			do(ctx, "ship", "ship", o)
			return "done", nil
		}},
		{"another action", true, true, func(ctx workflow.Ctx, o Order) (string, error) {
			after(ctx, o, func() { do(ctx, "charge", "invoice", o) }, Packed, time.Hour, 1)
			do(ctx, "ship", "ship", o)
			return "done", nil
		}},
		{"another input", true, true, func(ctx workflow.Ctx, o Order) (string, error) {
			after(ctx, o, func() { do(ctx, "charge", "charge", Order{ID: o.ID, Cents: o.Cents * 100}) }, Packed, time.Hour, 1)
			do(ctx, "ship", "ship", o)
			return "done", nil
		}},
		{"another signal", true, true, func(ctx workflow.Ctx, o Order) (string, error) {
			after(ctx, o, func() { do(ctx, "charge", "charge", o) }, boxed, time.Hour, 1)
			do(ctx, "ship", "ship", o)
			return "done", nil
		}},
		{"a new rule about a call", false, true, func(ctx workflow.Ctx, o Order) (string, error) {
			after(ctx, o, func() { do(ctx, "charge", "charge", o) }, Packed, time.Hour, 1)
			if o.Cents >= 100 {
				do(ctx, "ship", "ship", o)
			}
			return "done", nil
		}},
		{"a new input field without omitempty", true, true, func(ctx workflow.Ctx, o Order) (string, error) {
			after(ctx, o, func() { _, _ = workflow.Do(ctx, "charge", typed[noted]{"charge"}, noted{Order: o}) }, Packed, time.Hour, 1)
			do(ctx, "ship", "ship", o)
			return "done", nil
		}},
		{"a new input field with omitempty, another Go type", false, false, func(ctx workflow.Ctx, o Order) (string, error) {
			after(ctx, o, func() { _, _ = workflow.Do(ctx, "charge", typed[quiet]{"charge"}, quiet{Order: o}) }, Packed, time.Hour, 1)
			do(ctx, "ship", "ship", o)
			return "done", nil
		}},
		{"options, a longer sleep, a child's version, the text returned", false, false, func(ctx workflow.Ctx, o Order) (string, error) {
			after(ctx, o, func() {
				do(ctx, "charge", "charge", o, workflow.Retry(workflow.RetryPolicy{Attempts: 9}), workflow.Timeout(time.Minute))
			}, Packed, 9*time.Hour, 2, workflow.Timeout(time.Minute))
			do(ctx, "ship", "ship", o)
			return "shipped, thank you", nil
		}},
	} {
		defs := []workflow.Definition{workflow.Define("checkout", row.body, workflow.Accepts(Packed, boxed))}
		w := workflowtest.Replay(t.Context(), defs, []workflowtest.History{waiting})
		d := workflowtest.Replay(t.Context(), defs, []workflowtest.History{done})
		if (len(w) > 0) != row.stopsWaiting || (len(d) > 0) != row.seenInDone {
			t.Errorf("%s: a waiting run %v, a done run %v", row.change, w, d)
		}
	}
}

// typed is an action with an input of any type.
type typed[In any] struct{ name string }

func (a typed[In]) Name() string                            { return a.name }
func (a typed[In]) Run(context.Context, In) (string, error) { return "", nil }

func flows() []workflow.Definition {
	a := act
	return []workflow.Definition{
		workflow.Define("checkout", checkoutV1(a("charge"), a("ship")), workflow.Accepts(Packed)),
		workflow.Define("checkout", checkoutV2(a("reserve"), a("charge"), a("ship")), workflow.Version(2), workflow.Accepts(Packed)),
	}
}

func TestReplayGate(t *testing.T) {
	dir := t.TempDir()
	waiting, done := histories(t, flows()[0].(workflow.Flow[Order, string]), Order{ID: "1"})
	done.Instance += "d"
	for _, h := range []workflowtest.History{waiting, done} {
		if err := workflowtest.WriteHistory(dir, h); err != nil {
			t.Fatal(err)
		}
	}
	// snippet:gate
	// dir holds saved runs, and flows() is every flow the new release registers.
	workflowtest.ReplayDir(t, dir, flows())
	// snippet:end
	forgot := workflow.Define("checkout", checkoutV2(act("reserve"), act("charge"), act("ship")), workflow.Accepts(Packed))
	if bad := workflowtest.Replay(t.Context(), []workflow.Definition{forgot}, []workflowtest.History{waiting, done}); len(bad) != 2 {
		t.Errorf("the check misses a forgotten version: %v", bad)
	}
	if bad := workflowtest.Replay(t.Context(), flows()[1:], []workflowtest.History{waiting}); len(bad) != 1 {
		t.Errorf("the check misses a body that was deleted too early: %v", bad)
	} else {
		t.Log(bad[0])
	}
}

// A required field is missed only where its object was written.
func TestRequiredInAnAbsentObject(t *testing.T) {
	type owner struct {
		Card *CardV3 `json:"card,omitempty"`
	}
	type strict struct {
		Card *CardV3 `json:"card,omitempty" workflow:"required"`
	}
	type raw = map[string]any
	for _, c := range []struct {
		saved raw
		read  workflow.Flow[string, string]
		stops bool
	}{
		{raw{}, pay(owner{}), false},
		{raw{"card": nil}, pay(owner{}), false},
		{raw{"card": raw{"number": "1"}}, pay(owner{}), true},
		{raw{"card": raw{"max": nil}}, pay(owner{}), true},
		{raw{"card": raw{"max": 0}}, pay(owner{}), false},
		{raw{}, pay(strict{}), true},
	} {
		opts := []workflow.InlineOption{workflow.Store(filestore.Dir(t.TempDir())), workflow.RunIDOf("r")}
		_, _ = workflow.RunInline(t.Context(), pay(c.saved), "", opts...)
		_, err := workflow.RunInline(t.Context(), c.read, "", append(opts, workflow.Clock(clock.NewFake(time.Now().Add(24*time.Hour))))...)
		if stopped := errors.Is(err, workflow.ErrChanged); stopped != c.stops {
			t.Errorf("%v: %v", c.saved, err)
		}
	}
}
