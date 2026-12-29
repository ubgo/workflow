package undo_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// traced is a store on which the one body that worked outside any saved call
// ended as end says, wherever it sits in the run.
type traced struct {
	journal.InlineStore
	end journal.BodyEnd
}

func (s traced) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, run)
	v.Past = slices.Clone(v.Past)
	for i, p := range v.Past {
		if p.Trace() != "" {
			v.Past[i].BodyEnd = s.end
		}
	}
	if v.BodyEnd != "" && !slices.ContainsFunc(v.Records, journal.Record.RunsOrWaits) {
		v.BodyEnd = s.end
	}
	return v, err
}

// place is a run with one such body somewhere, and maybe a charge beside it.
type place struct {
	run    func(t *testing.T, store journal.InlineStore, charge act)
	key    string   // what undo calls the body
	undone []string // what is left to undo when it is no reason to refuse
}

func places() map[string]place {
	ctx := context.Background()
	job := workflow.Define("job", func(workflow.Ctx, string) (string, error) { return "worked", nil })
	inline := func(t *testing.T, store journal.InlineStore, def workflow.Flow[string, string], opts ...workflow.InlineOption) error {
		t.Helper()
		_, err := workflow.RunInline(ctx, def, "o1", append(opts, workflow.Store(store), workflow.RunIDOf("r"))...)
		return err
	}
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	calls := func(name string, child workflow.Flow[string, string], charge *act) workflow.Flow[string, string] {
		return workflow.Define(name, func(ctx workflow.Ctx, in string) (string, error) {
			if charge != nil {
				if _, err := workflow.Do(ctx, "charge", *charge, in); err != nil {
					return "", err
				}
			}
			return workflow.Call(ctx, child.Name(), child, in)
		})
	}
	return map[string]place{
		"the target": {key: "~body", run: func(t *testing.T, s journal.InlineStore, _ act) { must(t, inline(t, s, job)) }},
		"a child": {key: "job#0/~body", undone: []string{"charge#0"}, run: func(t *testing.T, s journal.InlineStore, charge act) {
			must(t, inline(t, s, calls("order", job, &charge)))
		}},
		"a grandchild": {key: "pay#0/job#0/~body", undone: []string{"charge#0"}, run: func(t *testing.T, s journal.InlineStore, charge act) {
			must(t, inline(t, s, calls("order", calls("pay", job, nil), &charge)))
		}},
		"an ended generation": {key: "g1/~body", undone: []string{"g2/charge#0"}, run: func(t *testing.T, s journal.InlineStore, charge act) {
			var fl workflow.Flow[string, string]
			fl = workflow.Define("loop", func(ctx workflow.Ctx, in string) (string, error) {
				if in == "o1" {
					return "", fl.ContinueAsNew(ctx, "o2")
				}
				return workflow.Do(ctx, "charge", charge, in)
			})
			must(t, inline(t, s, fl))
		}},
		"an earlier attempt": {key: "a1/~body", undone: []string{"charge#0"}, run: func(t *testing.T, s journal.InlineStore, charge act) {
			down := true
			fl := workflow.Define("retried", func(ctx workflow.Ctx, in string) (string, error) {
				if down {
					return "", errors.New("reply lost")
				}
				return workflow.Do(ctx, "charge", charge, in)
			}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
			if inline(t, s, fl) == nil {
				t.Fatal("the first attempt did not fail")
			}
			down = false
			must(t, inline(t, s, fl, workflow.ResetFrom(journal.FromBody)))
		}},
	}
}

// Undo refuses while a body that worked, or may have, outside any saved call
// is not named by Skip, wherever it sits; a definite no and a body that never
// ran are no reason (design 4.7). Plan says what Run does.
func TestBodiesOutsideCalls(t *testing.T) {
	ctx := context.Background()
	for end, stands := range map[journal.BodyEnd]bool{journal.BodyDone: true, journal.BodyUnknown: true, journal.BodyNo: false, "": false} {
		for name, p := range places() {
			for _, skip := range []bool{false, true} {
				t.Run(name+"/"+string(end)+map[bool]string{true: "/skipped"}[skip], func(t *testing.T) {
					b := &book{}
					charge := act{name: "charge", keyed: true, book: b}
					mem := journal.NewMemoryJournal()
					p.run(t, mem, charge)
					store := traced{mem, end}
					var opts []undo.Option
					if skip {
						opts = append(opts, undo.Skip(p.key))
					}
					plan, planErr := undo.Plan(ctx, store, "r", actions(t, charge), opts...)
					if len(b.list()) != 0 {
						t.Fatalf("Plan undid %v", b.list())
					}
					res, err := undo.Run(ctx, store, "r", actions(t, charge), opts...)
					if stands && !skip {
						for _, err := range []error{planErr, err} {
							var nc *undo.NotCoveredError
							if !errors.Is(err, undo.ErrNotCovered) || !errors.As(err, &nc) || !slices.Equal(nc.Keys, []string{p.key}) {
								t.Fatalf("got %v, want a refusal that names %s", err, p.key)
							}
						}
						if len(b.list()) != 0 {
							t.Fatalf("undid %v after a refusal", b.list())
						}
						return
					}
					if err != nil || planErr != nil || !slices.Equal(res.Undone, p.undone) {
						t.Fatalf("undone %v (%v, plan %v), want %v", res.Undone, err, planErr, p.undone)
					}
					var keys []string
					var runs []workflow.RunRef
					for _, e := range plan.Effects {
						keys, runs = append(keys, e.Key), append(runs, e.Undo)
					}
					if !slices.Equal(keys, res.Undone) || !slices.Equal(runs, res.Runs) {
						t.Fatalf("planned %v %v, did %v %v", keys, runs, res.Undone, res.Runs)
					}
					for _, r := range res.Runs {
						if v, err := mem.View(ctx, r.ID); err != nil || v.Status != journal.RunDone || v.Flow != r.Flow {
							t.Fatalf("undo run %v: %s %v", r, v.Status, err)
						}
					}
				})
			}
		}
	}
}

// The traces the journal itself leaves are the ones the matrix sets.
func TestRealPlainJobs(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		err     error
		refused bool
	}{
		"done":            {nil, true},
		"no known result": {errors.New("reply lost"), true},
		"a definite no":   {workflow.Permanent(errors.New("no card on file")), false},
	} {
		t.Run(name, func(t *testing.T) {
			pay := workflow.Define("pay", func(workflow.Ctx, string) (string, error) { return "", c.err }, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
			order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "pay", pay, in) })
			store := journal.NewMemoryJournal()
			if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("r")); (err != nil) != (c.err != nil) {
				t.Fatal(err)
			}
			if _, err := undo.Run(ctx, store, "r", nil); errors.Is(err, undo.ErrNotCovered) != c.refused || !c.refused && err != nil {
				t.Fatalf("undo: %v, want a refusal: %v", err, c.refused)
			}
		})
	}
}

// Undo passes over a Run and names it, in the target and its children, unless
// it only read, had no effect, said a definite no, was undone by a
// compensation, is one, or Skip names it.
func TestPassedRuns(t *testing.T) {
	ctx := context.Background()
	ok := func(context.Context) (string, error) { return "ok", nil }
	once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
	child := workflow.Define("child", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Run(ctx, "notify", ok) })
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		_, _ = workflow.Run(ctx, "reserve", ok)
		_, _ = workflow.Run(ctx, "lost", func(context.Context) (string, error) { return "", errors.New("reply lost") }, once)
		_, _ = workflow.Run(ctx, "declined", func(context.Context) (string, error) { return "", workflow.Permanent(errors.New("no")) }, once)
		_, _ = workflow.Run(ctx, "look", ok, workflow.ReadOnly())
		_, _ = workflow.Run(ctx, "hold", ok)
		held, _ := workflow.LastCall(ctx)
		_, _ = workflow.Run(workflow.Compensating(ctx, held), "release", ok)
		return workflow.Call(ctx, "child", child, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		opts []undo.Option
		want []string
	}{
		{nil, []string{"reserve#0", "lost#0", "child#0/notify#0"}},
		{[]undo.Option{undo.Skip("lost#0", "child#0/notify#0")}, []string{"reserve#0"}},
	} {
		res, err := undo.Run(ctx, store, "r", nil, c.opts...)
		if err != nil || !slices.Equal(res.Passed, c.want) || len(res.Undone) != 0 {
			t.Fatalf("result %+v (%v), want passed %v", res, err, c.want)
		}
		if p, err := undo.Plan(ctx, store, "r", nil, c.opts...); err != nil || !slices.Equal(p.Passed, c.want) {
			t.Fatalf("plan %+v (%v), want passed %v", p, err, c.want)
		}
	}
}

// Every effect a refusal names is in its Keys, and Skip takes them as they
// are; each effect undone has its undo run beside it, as Plan said.
func TestNotCoveredKeys(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := journal.NewMemoryJournal()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, store, "r", nil)
	var nc *undo.NotCoveredError
	if !errors.As(err, &nc) || !slices.Equal(nc.Keys, []string{"charge#0", "mail#0"}) {
		t.Fatalf("refusal %v", err)
	}
	if res, err := undo.Run(ctx, store, "r", nil, undo.Skip(nc.Keys...)); err != nil || len(res.Undone) != 0 {
		t.Fatalf("with every key skipped: %+v %v", res, err)
	}
	plan, err := undo.Plan(ctx, store, "r", actions(t, charge, mail))
	if err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "r", actions(t, charge, mail))
	if err != nil || len(plan.Effects) != 2 || !slices.Equal(res.Undone, []string{"mail#0", "charge#0"}) {
		t.Fatalf("planned %+v, did %+v (%v)", plan, res, err)
	}
	for i, e := range plan.Effects {
		if e.Key != res.Undone[i] || e.Undo != res.Runs[i] || e.Action+"#0" != e.Key {
			t.Fatalf("effect %d: planned %+v, did %s by %v", i, e, res.Undone[i], res.Runs[i])
		}
	}
}

// rerun is a store on which the body of run ran once more after the plan
// read it, and ended as it had.
type rerun struct {
	journal.InlineStore
	run   workflow.RunID
	reads *int
}

func (s rerun) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, run)
	if run == s.run {
		if *s.reads++; *s.reads > 1 {
			v.BodyTries++
		}
	}
	return v, err
}

// A plain job that ran again since the plan stops the undo, though its status
// and attempt are the same and it has no records to tell.
func TestPlainJobRanAgain(t *testing.T) {
	store := journal.NewMemoryJournal()
	places()["the target"].run(t, store, act{})
	var reads int
	if _, err := undo.Run(context.Background(), rerun{store, "r", &reads}, "r", nil, undo.Skip("~body")); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("got %v, want a refusal: the run moved", err)
	}
}

// doubted is a store whose one call says that an earlier try of it may have
// acted (Record.Unsure), with nothing else left to tell.
type doubted struct {
	journal.InlineStore
	status journal.Status
}

func (s doubted) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	v, err := s.InlineStore.View(ctx, run)
	v.Records = slices.Clone(v.Records)
	for i := range v.Records {
		r := &v.Records[i]
		r.Status, r.Definite, r.Unsure, r.Tries, r.TryErrs = s.status, true, true, 1, nil
	}
	return v, err
}

// A call without a key of which an earlier try may have acted is refused
// until Skip names it, though its last answer was a success, which counts for
// one effect only, or a no.
func TestAnUnsureCallIsRefused(t *testing.T) {
	ctx := context.Background()
	for _, status := range []journal.Status{journal.StatusDone, journal.StatusFailed} {
		t.Run(string(status), func(t *testing.T) {
			b := &book{}
			mail := act{name: "mail", book: b}
			mem := journal.NewMemoryJournal()
			fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Do(ctx, "mail", mail, in) })
			if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(mem), workflow.RunIDOf("r")); err != nil {
				t.Fatal(err)
			}
			store := doubted{mem, status}
			var nc *undo.NotCoveredError
			if _, err := undo.Run(ctx, store, "r", actions(t, mail)); !errors.As(err, &nc) || !slices.Equal(nc.Keys, []string{"mail#0"}) || len(b.list()) != 0 {
				t.Fatalf("got %v, undone %v", err, b.list())
			}
			if res, err := undo.Run(ctx, store, "r", actions(t, mail), undo.Skip("mail#0")); err != nil || len(res.Undone) != 0 {
				t.Fatalf("skipped: %+v %v", res, err)
			}
		})
	}
}
