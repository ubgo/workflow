package workflowtest_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

// tb records what a helper reports.
type tb struct{ errs, logs []string }

func (*tb) Helper()                   {}
func (b *tb) Logf(f string, a ...any) { b.logs = append(b.logs, fmt.Sprintf(f, a...)) }
func (b *tb) Errorf(f string, a ...any) {
	b.errs = append(b.errs, fmt.Sprintf(f, a...))
}
func (b *tb) Fatalf(f string, a ...any) { b.Errorf(f, a...) }

type sender struct{ keyed bool }

func (sender) Name() string                                     { return "send" }
func (s sender) Keyed() bool                                    { return s.keyed }
func (sender) Run(_ context.Context, in string) (string, error) { return "sent " + in, nil }

var yes = workflow.NewSignal[string]("yes")

func send(ctx workflow.Ctx, id, in string) (string, error) {
	return workflow.Do(ctx, id, sender{true}, in)
}

func flow(body func(ctx workflow.Ctx, in string) (string, error), opts ...workflow.DefineOption) workflow.Flow[string, string] {
	return workflow.Define("f", body, append(opts, workflow.Accepts(yes))...)
}

type order struct{ ID, note string }

// keeps fails its first try.
type keeps struct{}

func (keeps) Name() string { return "keeps" }
func (keeps) Run(_ context.Context, in order) (string, error) {
	return in.note, errors.New("no answer")
}

type fillsID struct{}

func (fillsID) Name() string                                     { return "fills" }
func (fillsID) Run(_ context.Context, in *order) (string, error) { in.ID = "x1"; return "", nil }

func TestCheck(t *testing.T) {
	child := workflow.Define("child", func(ctx workflow.Ctx, _ string) (string, error) { return "", workflow.Sleep(ctx, "z", time.Hour) })
	waits := workflow.Define("waits", func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "w", yes) }, workflow.Accepts(yes))
	saysYes := []workflowtest.CheckOption{workflowtest.Answers(yes, "y")}
	calls := 0
	for name, c := range map[string]struct {
		fl   workflow.Flow[string, string]
		opts []workflowtest.CheckOption
		says string // "" when the flow is right
	}{
		"a right flow": {flow(func(ctx workflow.Ctx, in string) (string, error) {
			a := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return send(ctx, "a", in) })
			b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return send(ctx, "b", in) })
			x, err := a.Get(ctx)
			if err != nil {
				return "", err
			}
			y, err := b.Get(ctx)
			if err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, "z", 30*24*time.Hour); err != nil {
				return "", err
			}
			v, err := workflow.Wait(ctx, "w", yes)
			return x + y + v, err
		}), []workflowtest.CheckOption{workflowtest.Answers(yes, "ok")}, ""},
		"a wait with no answer":       {flow(func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Wait(ctx, "w", yes) }), nil, "has no answer"},
		"an answer that Send refuses": {waits, []workflowtest.CheckOption{workflowtest.Answers(yes, "\xff")}, "not valid UTF-8"},
		"a decision that changes": {flow(func(ctx workflow.Ctx, in string) (string, error) {
			calls++
			return send(ctx, fmt.Sprintf("send-%d", calls), in)
		}), nil, "does not repeat its own calls"},
		"an output from the clock": {flow(func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := send(ctx, "a", in); err != nil {
				return "", err
			}
			calls++
			return fmt.Sprint(calls), nil
		}), nil, "decides on something outside its calls"},
		"branches that share a variable": {flow(func(ctx workflow.Ctx, in string) (string, error) {
			order := make(chan string, 2)
			for _, n := range []string{"a", "b"} {
				workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
					defer func() { order <- n }()
					return send(ctx, n, in)
				})
			}
			f := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return "", nil })
			if _, err := f.Get(ctx); err != nil {
				return "", err
			}
			return <-order + <-order, nil
		}), nil, "decides on something outside its calls"},
		"a result that does not survive": {flow(func(ctx workflow.Ctx, _ string) (string, error) {
			v, err := workflow.Run(ctx, "t", func(context.Context) (struct{ secret, Public string }, error) {
				return struct{ secret, Public string }{"a", "b"}, nil
			})
			return v.Public, err
		}), nil, "the result of t#0 changes when it is saved"},
		"an input that does not survive": {flow(func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Do(ctx, "a", keeps{}, order{ID: "1", note: "gone"}, workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
		}), nil, "field note of the input of a changes when it is saved"},
		"an action that changes its input": {flow(func(ctx workflow.Ctx, _ string) (string, error) {
			in := &order{}
			_, err := workflow.Do(ctx, "a", fillsID{}, in)
			return in.ID, err
		}), nil, ""},
		"a raw goroutine": {flow(func(ctx workflow.Ctx, in string) (string, error) {
			ch := make(chan string)
			go func() { v, _ := send(ctx, "a", in); ch <- v }()
			return <-ch, nil
		}), nil, "a goroutine the flow did not start"},
		"a branch with its parent's Ctx": {flow(func(ctx workflow.Ctx, in string) (string, error) {
			_, _ = workflow.Go(ctx, func(workflow.Ctx) (string, error) { return send(ctx, "a", in) }).Get(ctx)
			return "", nil // the test sees no error of its own
		}), nil, "a goroutine the flow did not start"},
		"two items with one identity": {flow(func(ctx workflow.Ctx, _ string) (string, error) {
			for range 2 {
				if _, err := send(ctx, "charge", "customer 7, 500"); err != nil {
					return "", err
				}
			}
			return "", nil
		}), nil, "put the item's id in the input"},
		"a repeat that is meant": {flow(func(ctx workflow.Ctx, _ string) (string, error) {
			_, _ = send(ctx, "ping", "x")
			return send(ctx, "ping", "x")
		}), []workflowtest.CheckOption{workflowtest.AllowEqual("ping")}, ""},
		"children nobody waits for": {flow(func(ctx workflow.Ctx, _ string) (string, error) {
			_, err := workflow.Spawn(ctx, "kids", waits, []string{"a"})
			return "", err
		}), nil, "add Detach"},
		"detached children": {flow(func(ctx workflow.Ctx, _ string) (string, error) {
			_, err := workflow.Spawn(ctx, "kids", waits, []string{"a"}, workflow.Detach())
			return "", err
		}), nil, ""},
		"a child":                                       {flow(func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "c", child, in) }), nil, ""},
		"refunds in another order at each pass":         {refunds(true), nil, "does not repeat its own calls"},
		"refunds in one order":                          {refunds(false), nil, ""},
		"a call after a failure, not at the first pass": {onceMore(), nil, "does not repeat its own calls"},
		"a flow that fails for its big history": {flow(func(ctx workflow.Ctx, _ string) (string, error) {
			for n := 1; ; n++ { // records and not bytes: 32 MiB take half a minute under -race
				if _, err := workflow.Run(ctx, "page-"+strconv.Itoa(n), func(context.Context) (string, error) { return "", nil }); err != nil {
					return "", err
				}
			}
		}), nil, ""},
		"a raw goroutine that calls once the body parked":   {strayAfterPark(false), saysYes, "a goroutine the flow did not start"},
		"a branch with its parent's Ctx, the parent parked": {strayAfterPark(true), saysYes, "a goroutine the flow did not start"},
		"a raw goroutine seen only in a replay": {func() workflow.Flow[string, string] {
			n := 0
			return flow(func(ctx workflow.Ctx, in string) (string, error) {
				if n++; n > 1 {
					done := make(chan struct{})
					go func() { defer close(done); _, _ = send(ctx, "stray", in) }()
					<-done
				}
				return send(ctx, "a", in)
			})
		}(), nil, "a goroutine the flow did not start"},
		"a call inside a call with a time limit": {flow(func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Run(ctx, "a", func(context.Context) (string, error) { return send(ctx, "b", in) }, workflow.Timeout(time.Minute))
		}), nil, "or inside another call"},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &tb{}
			dir := t.TempDir()
			_, err := workflowtest.Check(rec, c.fl, "in", append(c.opts, workflowtest.SaveHistory(dir))...)
			if name == "a raw goroutine" && !errors.Is(err, workflow.ErrMisuse) {
				t.Fatalf("not caught: %v", err)
			}
			if name == "a flow that fails for its big history" && (err == nil || !strings.Contains(err.Error(), "past its limit")) {
				t.Fatalf("it did not fail for its history: %v", err)
			}
			if got := strings.Join(rec.errs, "\n"); (c.says == "") != (got == "") || !strings.Contains(got, c.says) ||
				strings.Count(got, "changes when it is saved") > 1 {
				t.Fatalf("reported %q, want %q", got, c.says)
			}
			// the path of the mended flow may be the same, and what has a file writes none
			if hs, err := workflowtest.LoadHistories(dir); err != nil || (len(hs) == 0) != (c.says != "") {
				t.Fatalf("%d histories saved (%v) of a run in which Check reported %q", len(hs), err, rec.errs)
			}
		})
	}
}

// refunds gives two charges back after a failure. A range over a map would change
// their order at random; mixed changes it at every pass.
func refunds(mixed bool) workflow.Flow[string, string] {
	passes := 0
	return flow(func(ctx workflow.Ctx, _ string) (string, error) {
		passes++
		_, failed := workflow.Run(ctx, "ship", func(context.Context) (int, error) { return 0, workflow.Permanent(errors.New("no courier")) })
		charges := []string{"charge-1", "charge-2"}
		if mixed && passes%2 == 0 {
			slices.Reverse(charges)
		}
		for _, c := range charges {
			if _, err := send(ctx, "refund", c); err != nil {
				return "", err
			}
		}
		return "", failed
	})
}

// onceMore fails by an error of its own, and makes one more call before it at every
// pass but the first.
func onceMore() workflow.Flow[string, string] {
	passes := 0
	return flow(func(ctx workflow.Ctx, in string) (string, error) {
		passes++
		for _, id := range []string{"first", "second"}[:min(passes, 2)] {
			if _, err := send(ctx, id, in); err != nil {
				return "", err
			}
		}
		return "", errors.New("not today")
	})
}

// strayAfterPark makes a call from a wrong goroutine after the first pass
// parked: its deferred functions let the stray go, and the next pass waits for
// it.
func strayAfterPark(branch bool) workflow.Flow[string, string] {
	passes, called := 0, make(chan struct{})
	return flow(func(ctx workflow.Ctx, in string) (string, error) {
		passes++
		if passes > 1 {
			<-called
			if branch {
				_ = workflow.Go(ctx, func(workflow.Ctx) (string, error) { return "", nil })
			}
			return workflow.Wait(ctx, "w", yes)
		}
		parked := make(chan struct{})
		defer close(parked)
		stray := func() {
			defer close(called)
			<-parked
			_, _ = send(ctx, "stray", in)
		}
		if branch {
			_ = workflow.Go(ctx, func(workflow.Ctx) (string, error) { stray(); return "", nil })
		} else {
			go stray()
		}
		return workflow.Wait(ctx, "w", yes)
	})
}

// history runs a flow to where it stops and returns its history.
func history(t *testing.T, fl workflow.Flow[string, string], signals ...string) workflowtest.History {
	t.Helper()
	st := journal.NewMemoryJournal()
	_, err := workflow.RunInline(context.Background(), fl, "in", workflow.Store(st), workflow.RunIDOf("r"), workflow.Clock(clock.NewFake(time.Unix(1000, 0))),
		workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
			if len(signals) == 0 {
				return nil, workflow.ErrWaiting
			}
			s := signals[0]
			signals = signals[1:]
			return []byte(s), nil
		}))
	var re *workflow.RunError
	if err != nil && !errors.As(err, &re) {
		t.Fatal(err)
	}
	h, err := st.View(context.Background(), "r")
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestReplay(t *testing.T) {
	v1 := func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := send(ctx, "charge", in); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "w", yes)
	}
	audited := func(ctx workflow.Ctx, in string) (string, error) {
		v, err := v1(ctx, in)
		if err != nil {
			return "", err
		}
		return send(ctx, "audit", v)
	}
	failsThen := func(alert string) workflow.Flow[string, string] {
		return flow(func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := send(ctx, "charge", in); err != nil {
				return "", err
			}
			_, err := workflow.Run(ctx, "ship", func(context.Context) (int, error) { return 0, errors.New("no courier") })
			if err != nil {
				_, _ = send(ctx, alert, "ops")
			}
			return "", err
		})
	}
	waiting, done, failed := history(t, flow(v1)), history(t, flow(v1), `"ok"`), history(t, failsThen("alert"))
	if waiting.Status != journal.RunWaiting || done.Status != journal.RunDone || failed.Anchor != "ship#0" {
		t.Fatal(waiting.Status, done.Status, failed.Anchor)
	}
	badKept := waiting
	badKept.Records = append(append([]journal.Record{}, waiting.Records...), journal.Record{
		Key:    "~in/yes#0",
		ID:     "yes",
		Kind:   journal.KindSignal,
		Output: []byte("7"),
		Seq:    99,
	})
	typed := func(name string) workflow.Definition {
		type in struct {
			ID string `workflow:"required"`
		}
		return workflow.Define(name, func(workflow.Ctx, in) (string, error) { return "", nil }, workflow.Version(2), workflow.ContinueFrom(1), workflow.Accepts(yes))
	}
	for name, c := range map[string]struct {
		h    workflowtest.History
		defs []workflow.Definition
		says string
	}{
		"waiting, unchanged":                  {waiting, []workflow.Definition{flow(v1)}, ""},
		"done, unchanged":                     {done, []workflow.Definition{flow(v1)}, ""},
		"waiting, a call added after":         {waiting, []workflow.Definition{flow(audited)}, ""},
		"done, a call added after":            {done, []workflow.Definition{flow(audited)}, "made no call audit#0"},
		"the change bumped, old body kept":    {done, []workflow.Definition{flow(audited, workflow.Version(2)), flow(v1)}, ""},
		"the change bumped, old body deleted": {done, []workflow.Definition{flow(audited, workflow.Version(2))}, "no body serves version 1"},
		"an upgrade that does not fit": {waiting, []workflow.Definition{flow(func(ctx workflow.Ctx, in string) (string, error) {
			return send(ctx, "charge-card", in)
		}, workflow.Version(2), workflow.UpgradeFrom(1))}, "charge#0 was not reached"},
		"a call removed": {done, []workflow.Definition{flow(func(ctx workflow.Ctx, _ string) (string, error) {
			return workflow.Wait(ctx, "w", yes)
		})}, "charge#0 was not reached"},
		"another action": {waiting, []workflow.Definition{flow(func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Do(ctx, "charge", other{}, in)
		})}, `saved as "send", the code now calls "other"`},
		"another output": {done, []workflow.Definition{flow(func(ctx workflow.Ctx, in string) (string, error) { v, err := v1(ctx, in); return v + "!", err })}, ""},
		"failed, what follows the failure renamed": {failed, []workflow.Definition{failsThen("page")}, ""},
		"failed, a call before it changed": {failed, []workflow.Definition{flow(func(ctx workflow.Ctx, in string) (string, error) {
			_, err := workflow.Run(ctx, "ship", func(context.Context) (int, error) { return 0, nil })
			return "", err
		})}, "charge#0"},
		"failed, the failed call is another kind now": {failed, []workflow.Definition{flow(func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := send(ctx, "charge", in); err != nil {
				return "", err
			}
			return send(ctx, "ship", in)
		})}, "ship#0 was saved as a run"},
		"a kept signal of another type":    {badKept, []workflow.Definition{flow(v1)}, "kept ~in/yes#0"},
		"ContinueFrom that cannot read it": {waiting, []workflow.Definition{flow(v1), typed("f")}, "says ContinueFrom(1) and cannot read it"},
	} {
		t.Run(name, func(t *testing.T) {
			ds := workflowtest.Replay(context.Background(), c.defs, []workflowtest.History{c.h})
			got := ""
			if len(ds) > 0 {
				got = ds[0].String()
			}
			if (c.says == "") != (got == "") || !strings.Contains(got, c.says) {
				t.Fatalf("the gate said %q, want %q", got, c.says)
			}
		})
	}
}

type other struct{}

func (other) Name() string { return "other" }
func (other) Run(context.Context, string) (string, error) {
	return "", errors.New("a replay ran an action")
}

func TestReplayDir(t *testing.T) {
	dir, codes := t.TempDir(), workflow.NewErrorCodes().MustRegister("app/gone", errors.New("gone"))
	body := func(suffix string) workflow.Flow[string, string] {
		return flow(func(ctx workflow.Ctx, in string) (string, error) {
			v, err := send(ctx, "a", in)
			return v + suffix, err
		})
	}
	rec := &tb{}
	workflowtest.ReplayDir(rec, dir, []workflow.Definition{body("")})
	if len(rec.errs) != 1 || !strings.Contains(rec.errs[0], "no histories") {
		t.Fatalf("an empty folder: %q", rec.errs)
	}
	if _, err := workflowtest.Check(t, body(""), "x", workflowtest.SaveHistory(dir), workflowtest.Errors(codes)); err != nil {
		t.Fatal(err)
	}
	rec = &tb{}
	workflowtest.ReplayDir(rec, dir, []workflow.Definition{body("")}, workflowtest.Errors(codes))
	if len(rec.errs)+len(rec.logs) != 0 {
		t.Fatalf("%q %q", rec.errs, rec.logs)
	}
	workflowtest.ReplayDir(rec, dir, []workflow.Definition{body("!")})
	if len(rec.errs) != 0 || len(rec.logs) != 1 || !strings.Contains(rec.logs[0], "another output") {
		t.Fatalf("an output change is a note: %q %q", rec.errs, rec.logs)
	}
	workflowtest.ReplayDir(rec, dir, []workflow.Definition{flow(func(ctx workflow.Ctx, in string) (string, error) { return send(ctx, "b", in) })})
	if len(rec.errs) != 1 {
		t.Fatalf("a renamed call: %q", rec.errs)
	}
}

func TestRequires(t *testing.T) {
	fl := flow(func(workflow.Ctx, string) (string, error) { return "", nil })
	at := cron.Spec{Expr: "0 2 * * *", Loc: time.FixedZone("east", 3600)}
	utc := workflow.Schedule(fl, "utc", cron.Spec{Expr: "0 2 * * *"}, "")
	zoned := workflow.Schedule(fl, "zoned", at, "")
	for name, c := range map[string]struct {
		host journal.Features
		defs []any
		want int
	}{
		"a flow needs nothing":        {filestore.Features, []any{fl}, 0},
		"a schedule on files":         {filestore.Features, []any{fl, utc}, 1},
		"a zoned one on files":        {filestore.Features, []any{zoned}, 2},
		"a zoned one on UTC cron":     {journal.Features{journal.Schedules}, []any{utc, zoned}, 1},
		"a host that has both":        {journal.Features{journal.Schedules, journal.ScheduleZones}, []any{utc, zoned}, 0},
		"a schedule Schedule refused": {journal.Features{journal.Schedules}, []any{workflow.Schedule(fl, "a b", cron.Spec{Expr: "0 2 * * *"}, "")}, 1},
		"something else":              {nil, []any{7}, 1},
	} {
		rec := &tb{}
		workflowtest.Requires(rec, c.host, c.defs...)
		if len(rec.errs) != c.want {
			t.Errorf("%s: %q, want %d errors", name, rec.errs, c.want)
		}
	}
}

// A test that runs again adds no file, whatever order its branches end in, and
// a history of released code is never replaced by what new code saves.
func TestSaveHistoryKeepsOneFilePerPath(t *testing.T) {
	dir := t.TempDir()
	child := workflow.Define("paths-child", func(_ workflow.Ctx, in string) (string, error) { return in, nil })
	fl := workflow.Define("paths", func(ctx workflow.Ctx, in string) (string, error) {
		var bs []*workflow.Future[string]
		for _, id := range []string{"a", "b", "c", "d"} {
			bs = append(bs, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return send(ctx, id, in) }))
		}
		for _, b := range bs {
			if _, err := b.Get(ctx); err != nil {
				return "", err
			}
		}
		if in == "long" { // a child's end names the run's random instance
			if _, err := workflow.Call(ctx, "one", child, in); err != nil {
				return "", err
			}
			g, err := workflow.Spawn(ctx, "many", child, []string{"x", "y"})
			if err != nil {
				return "", err
			}
			_, err = workflow.Wait(ctx, "done", g.Done())
			return in, err
		}
		return in, nil
	})
	save := func(in string, files int) {
		t.Helper()
		if _, err := workflowtest.Check(t, fl, in, workflowtest.SaveHistory(dir)); err != nil {
			t.Fatal(err)
		}
		if hs, err := workflowtest.LoadHistories(dir); err != nil || len(hs) != files {
			t.Fatalf("%q: %d files, want %d (%v)", in, len(hs), files, err)
		}
	}
	for range 5 {
		save("first", 1)
	}
	save("another", 2) // the same path of another scenario
	for range 3 {
		save("long", 3)
	}
	workflowtest.ReplayDir(t, dir, []workflow.Definition{fl})
}

// A later generation has the name of its start input, so one that begins with another input in each
// run of the test, such as an id it was given, adds no file.
func TestSaveHistoryNamesAGenerationByTheStartInput(t *testing.T) {
	dir := t.TempDir()
	for round := range 3 {
		var fl workflow.Flow[string, string]
		fl = workflow.Define("each-month", func(ctx workflow.Ctx, in string) (string, error) {
			out, err := send(ctx, "bill", in)
			if err != nil || in != "start" {
				return out, err
			}
			return "", fl.ContinueAsNew(ctx, fmt.Sprint("month ", round))
		})
		if _, err := workflowtest.Check(t, fl, "start", workflowtest.SaveHistory(dir)); err != nil {
			t.Fatal(err)
		}
		if hs, err := workflowtest.LoadHistories(dir); err != nil || len(hs) != 2 {
			t.Fatalf("round %d: %d files, want one for each generation (%v)", round, len(hs), err)
		}
	}
}

// New code that breaks one of two scenarios of one path fails the gate, and
// does not replace what the released code saved.
func TestTheGateKeepsBothScenariosOfOnePath(t *testing.T) {
	dir := t.TempDir()
	bill := func(fee string) workflow.Flow[string, string] {
		return workflow.Define("bill", func(ctx workflow.Ctx, in string) (string, error) {
			if in == "EUR" {
				in += fee
			}
			return send(ctx, "charge", in)
		})
	}
	for _, fee := range []string{"", " with a fee"} {
		for _, in := range []string{"USD", "EUR"} {
			if _, err := workflowtest.Check(t, bill(fee), in, workflowtest.SaveHistory(dir)); err != nil {
				t.Fatal(err)
			}
		}
	}
	hs, err := workflowtest.LoadHistories(dir)
	if err != nil || len(hs) != 2 {
		t.Fatal(len(hs), err)
	}
	if ds := workflowtest.Replay(t.Context(), []workflow.Definition{bill(" with a fee")}, hs); len(ds) != 1 {
		t.Fatalf("the gate found %v", ds)
	}
}

// A run that does not repeat its own calls is not saved: the gate would fail
// the corrected code over it.
func TestSaveHistoryKeepsNoFaultyRun(t *testing.T) {
	dir, n := t.TempDir(), 0
	fl := workflow.Define("counts", func(ctx workflow.Ctx, _ string) (string, error) {
		n++
		return send(ctx, "a", fmt.Sprint(n))
	})
	var r tb
	_, _ = workflowtest.Check(&r, fl, "x", workflowtest.SaveHistory(dir))
	if hs, err := workflowtest.LoadHistories(dir); err != nil || len(hs) != 0 || len(r.errs) == 0 {
		t.Fatalf("%d files, %v, faults %q", len(hs), err, r.errs)
	}
}

// With hands Check's run a RunInline option, and WriteHistory keeps a history
// taken by other means than Check, which ReplayDir then reads.
func TestWithAndWriteHistory(t *testing.T) {
	fl := flow(func(ctx workflow.Ctx, in string) (string, error) { return send(ctx, "a", in) })
	seen := 0
	watch := workflow.Observe(func(o workflow.Observed) {
		if o.Record.Key == "a#0" {
			seen++
		}
	})
	if _, err := workflowtest.Check(t, fl, "x", workflowtest.With(watch)); err != nil || seen == 0 {
		t.Fatalf("Check: %v; its observer saw the call %d times", err, seen)
	}
	store, ctx := journal.NewMemoryJournal(), context.Background()
	if _, err := workflow.RunInline(ctx, fl, "x", workflow.Store(store), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	h, err := store.View(ctx, "r")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := workflowtest.WriteHistory(dir, h); err != nil {
		t.Fatal(err)
	}
	rec := &tb{}
	workflowtest.ReplayDir(rec, dir, []workflow.Definition{fl})
	if len(rec.errs)+len(rec.logs) != 0 {
		t.Fatalf("%q %q", rec.errs, rec.logs)
	}
	edited := flow(func(ctx workflow.Ctx, in string) (string, error) { return send(ctx, "b", in) })
	if workflowtest.ReplayDir(rec, dir, []workflow.Definition{edited}); len(rec.errs) != 1 {
		t.Fatalf("a body with another call: %q", rec.errs)
	}
}

// Two newer bodies take the runs of version 1. A worker runs them on the lowest one
// (backend.ServedFlow.Body), so the gate replays them on that one, in whatever order the
// bodies are given.
func TestReplayTakesTheBodyAWorkerTakes(t *testing.T) {
	act := func(id string, opts ...workflow.DefineOption) workflow.Flow[string, string] {
		return flow(func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := send(ctx, id, in); err != nil {
				return "", err
			}
			return workflow.Wait(ctx, "w", yes)
		}, opts...)
	}
	h := history(t, act("old"))
	version := func(id string, v int) workflow.Definition {
		return act(id, workflow.Version(v), workflow.UpgradeFrom(1))
	}
	for name, tc := range map[string]struct {
		defs []workflow.Definition
		says string // "" when the gate passes
	}{
		"2 does not fit, 3 does":             {[]workflow.Definition{version("new", 2), version("old", 3)}, "old#0"},
		"3 does, 2 does not fit":             {[]workflow.Definition{version("old", 3), version("new", 2)}, "old#0"},
		"2 fits, 3 does not":                 {[]workflow.Definition{version("old", 2), version("new", 3)}, ""},
		"3 does not fit, 2 does":             {[]workflow.Definition{version("new", 3), version("old", 2)}, ""},
		"its own version, after a lower":     {[]workflow.Definition{version("new", 2), act("old")}, ""},
		"two bodies of one version":          {[]workflow.Definition{act("old"), act("old")}, "version 1 is given twice"},
		"two bodies of a version it has not": {[]workflow.Definition{act("old"), version("old", 2), version("new", 2)}, "version 2 is given twice"},
	} {
		served := backend.ServedFlow{}
		for _, d := range tc.defs {
			served.Versions = append(served.Versions, backend.ServedVersion{Version: d.Version(), UpgradeFrom: d.UpgradeFrom()})
		}
		ds := workflowtest.Replay(t.Context(), tc.defs, []workflowtest.History{h})
		if (len(ds) == 0) != (tc.says == "") || len(ds) > 0 && !strings.Contains(ds[0].Reason, tc.says) {
			body, _ := served.Body(h.Pin)
			t.Errorf("%s: the gate says %v, want %q; a worker takes body %d", name, ds, tc.says, body)
		}
	}
}

// With refuses what Check cannot run a flow with, and says what to use.
func TestWithRefusesWhatIsChecksOwn(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("app/gone", errors.New("gone"))
	for name, o := range map[string]workflow.InlineOption{
		"WithErrors": workflow.WithErrors(codes), "Store": workflow.Store(journal.NewMemoryJournal()), "RunIDOf": workflow.RunIDOf("x"),
		"DryRun": workflow.DryRun(), "ResetFrom": workflow.ResetFrom("a#0"), "NextKey": workflow.NextKey("a#0"),
	} {
		ran := false
		fl := flow(func(_ workflow.Ctx, in string) (string, error) { ran = true; return in, nil })
		rec := &tb{}
		_, err := workflowtest.Check(rec, fl, "x", workflowtest.With(nil, o))
		if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), name) || len(rec.errs) != 1 || ran {
			t.Errorf("%s: %v, faults %q, the flow ran: %v", name, err, rec.errs, ran)
		}
	}
	clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
	fl := flow(func(ctx workflow.Ctx, in string) (string, error) { return send(ctx, "a", in) })
	with := workflowtest.With(nil, workflow.Clock(clk), workflow.Grace(time.Second), workflow.Hook(workflow.Hooks{}))
	if _, err := workflowtest.Check(t, fl, "x", with); err != nil {
		t.Error("the other options:", err)
	}
}

// A refund is in flight when a release takes Keyed off its action. Production stops an undo run
// then, so the replay of one says so.
func TestReplayOfARunThatGivesBackHoldsItsKeys(t *testing.T) {
	refund := func(keyed bool) workflow.Flow[string, string] {
		return flow(func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Do(ctx, "refund", sender{keyed}, in)
		})
	}
	h := history(t, refund(true))
	if len(h.Records) != 1 || !h.Records[0].Keyed {
		t.Fatalf("setting: want one call with a key: %+v", h.Records)
	}
	h.Status, h.Records[0].Status = journal.RunWaiting, journal.StatusRunning
	for name, c := range map[string]struct {
		undoOf workflow.RunID
		keyed  bool // what the action says in the new release
		stops  bool
	}{
		"an undo run that sends its key still": {"order", true, false},
		"an undo run that sends none now":      {"order", false, true},
		"another run that sends none now":      {"", false, false},
	} {
		h.UndoOf = c.undoOf
		got := workflowtest.Replay(t.Context(), []workflow.Definition{refund(c.keyed)}, []workflowtest.History{h})
		if stops := len(got) == 1 && strings.Contains(fmt.Sprint(got), "without its key"); stops != c.stops || !c.stops && len(got) != 0 {
			t.Errorf("%s: %v, want a divergence that names the key: %v", name, got, c.stops)
		}
	}
}
