package memory_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// told is one notice with a status.
type told struct {
	flow   string
	status workflow.RunStatus
	left   bool
}

// inlineTold runs a parent whose child leaves a detached one waiting, and
// answers the notices and a function that runs it, from a reset point.
func inlineTold() (*[]told, func(reset string) error) {
	st := memory.New().Inline()
	var got []told
	sig := workflow.NewSignal[string]("never")
	grand := workflow.Define("grand", func(ctx workflow.Ctx, v int) (int, error) {
		_, err := workflow.Wait(ctx, "w", sig)
		return 1, err
	}, workflow.Accepts(sig))
	kid := workflow.Define("kid", func(ctx workflow.Ctx, v int) (int, error) {
		_, err := workflow.Spawn(ctx, "g", grand, []int{1}, workflow.Detach())
		return 1, err
	})
	par := workflow.Define("par", func(ctx workflow.Ctx, v int) (int, error) {
		if _, err := workflow.Call(ctx, "k", kid, 1); err != nil {
			return 0, err
		}
		_, err := workflow.Spawn(ctx, "s", grand, []int{7})
		return 1, err // done while its own grand child waits: that one is cancelled
	})
	run := func(reset string) error {
		opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r1"), workflow.Observe(func(o workflow.Observed) {
			if o.Status != "" {
				got = append(got, told{o.Flow, o.Status, o.Left != ""})
			}
		})}
		if reset != "" {
			opts = append(opts, workflow.ResetFrom(reset))
		}
		_, err := workflow.RunInline(context.Background(), par, 1, opts...)
		return err
	}
	return &got, run
}

// RunInline tells the runs its pass changed after the pass's own end.
func TestInlineTellsOthersAfterItsEnd(t *testing.T) {
	got, run := inlineTold()
	if err := run(""); err != nil {
		t.Fatal(err)
	}
	t.Logf("%v", *got)
	par, grand := -1, -1
	for i, n := range *got {
		if n.flow == "par" && n.status == workflow.StatusDone {
			par = i
		}
		if n.flow == "grand" && n.status == workflow.StatusCancelled {
			grand = i
		}
	}
	if grand < 0 || par < 0 || grand < par {
		t.Errorf("the cancelled child is told at %d, before the end of the pass that cancelled it at %d", grand, par)
	}
}

// RunInline tells the runs a Begin changed: here a detached grandchild that
// ends because the child starts again.
func TestInlineTellsWhatItsBeginChanged(t *testing.T) {
	got, run := inlineTold()
	if err := run(""); err != nil {
		t.Fatal(err)
	}
	*got = nil
	if err := run("k#0"); err != nil {
		t.Fatal(err)
	}
	t.Logf("%v", *got)
	n := 0
	for _, x := range *got {
		if x.flow == "grand" && x.status == workflow.StatusCancelled {
			n++
		}
	}
	if n != 2 { // kid's detached one, cancelled when kid started again, and par's own when par ended
		t.Errorf("%d cancelled notices of the grand children, want 2", n)
	}
}

// A run asked to cancel while its pass runs, whose pass is then given back
// (its Observer panics on the running notice), ends cancelled by that write:
// the pass's own end says so, once.
func TestInlineCancelledByAGiveBackIsThePassEnd(t *testing.T) {
	be := memory.New()
	var got []workflow.Observed
	fl := workflow.Define("gb", func(ctx workflow.Ctx, v int) (int, error) { return v, nil })
	func() {
		defer func() {
			if recover() == nil {
				t.Error("the Observer's panic did not reach the caller")
			}
		}()
		_, _ = workflow.RunInline(context.Background(), fl, 1, workflow.Store(be.Inline()), workflow.RunIDOf("r1"), workflow.Observe(func(o workflow.Observed) {
			got = append(got, o)
			if o.Status == workflow.StatusRunning {
				if _, err := be.Cancel(context.Background(), "r1"); err != nil {
					t.Error(err)
				}
				panic("observer bug")
			}
		}))
	}()
	ends := 0
	for _, o := range got {
		if o.Status == workflow.StatusCancelled || o.Left != "" {
			ends++
			if o.Status != workflow.StatusCancelled || o.Left == "" || o.Pass == "" {
				t.Errorf("the end %+v, want the pass's own, cancelled", o)
			}
		}
	}
	if ends != 1 {
		t.Errorf("%d ends told, want 1: %+v", ends, got)
	}
}

// blindStore is a store whose View fails right after a pass settled run r1.
type blindStore struct {
	journal.InlineStore
	blind, armed bool
}

func (s *blindStore) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	cs, err := s.InlineStore.Settle(ctx, l, set)
	s.armed = s.blind && set.Run == "r1"
	return cs, err
}

func (s *blindStore) View(ctx context.Context, id journal.RunID) (journal.View, error) {
	if s.armed {
		s.armed = false
		return journal.View{}, errors.New("store down")
	}
	return s.InlineStore.View(ctx, id)
}

// inlineEnds are the ways a pass of the run r1, which has a waiting child,
// ends, and what its Observers are told of it and of the child.
var inlineEnds = map[string]struct {
	how  string // what the body does last
	ask  bool   // the run is asked to cancel meanwhile
	stop bool   // the host stops the pass
	want []string
}{
	"done":                   {how: "done", want: []string{"r1 running", "r1 done settled", "kid cancelled"}},
	"fails":                  {how: "fail", want: []string{"r1 running", "r1 failed settled"}},
	"fails, asked to cancel": {how: "fail", ask: true, want: []string{"r1 running", "r1 cancelled settled", "kid cancelled"}},
	"continues":              {how: "continue", want: []string{"r1 running", "r1 continued", "r1 queued settled g2", "kid cancelled"}},
	"stopped":                {how: "fail", stop: true, want: []string{"r1 running", "r1  stopped"}},
	"stopped, asked":         {how: "fail", stop: true, ask: true, want: []string{"r1 running", "r1 cancelled settled", "kid cancelled"}},
}

// Every way a pass ends is told from what the store wrote, in order: the
// pass's own notices, then the runs its write changed. An Observer that
// panics on any notice hides none, from itself or from the next one, its
// panic reaches the caller, and the run can be run again; a View that fails
// after the settle changes nothing that is told.
func TestInlineTellsWhatTheStoreWrote(t *testing.T) {
	for name, c := range inlineEnds {
		for _, blind := range []bool{false, true} {
			for panicAt := -1; panicAt < len(c.want); panicAt++ {
				if panicAt == 0 {
					continue // the running notice: no pass then, TestInlineCancelledByAGiveBackIsThePassEnd
				}
				t.Run(fmt.Sprintf("%s/blind %v/panic at %d", name, blind, panicAt), func(t *testing.T) {
					be := memory.New()
					st := &blindStore{InlineStore: be.Inline(), blind: blind}
					sig := workflow.NewSignal[string]("never")
					kid := workflow.Define("kid", func(ctx workflow.Ctx, v int) (int, error) { _, err := workflow.Wait(ctx, "w", sig); return 0, err }, workflow.Accepts(sig))
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					var fl workflow.Flow[int, int]
					fl = workflow.Define("fl", func(wc workflow.Ctx, v int) (int, error) {
						if v == 2 {
							return v, nil
						}
						if _, err := workflow.Spawn(wc, "s", kid, []int{1}); err != nil {
							return 0, err
						}
						_, err := workflow.Run(wc, "last", func(context.Context) (int, error) {
							if c.ask {
								if _, err := be.Cancel(context.Background(), "r1"); err != nil {
									t.Error(err)
								}
							}
							if c.stop {
								cancel()
							}
							if c.how == "fail" {
								return 0, workflow.Permanent(errors.New("no"))
							}
							return 1, nil
						})
						if err != nil {
							return 0, err
						}
						if c.how == "continue" {
							return 0, fl.ContinueAsNew(wc, 2)
						}
						return 1, nil
					})
					see := func(got *[]string, panicAt int) workflow.Observer {
						return func(o workflow.Observed) {
							if o.Record.Key != "" || c.how == "continue" && len(*got) == len(c.want) {
								return // a record, or the next generation's pass
							}
							s := "kid " + string(o.Status)
							if o.Flow == "fl" {
								s = "r1 " + string(o.Status)
								if o.Left != "" {
									s += " " + string(o.Left)
								}
								if o.Generation == 2 {
									s += " g2"
								}
							} else if o.Pass != "" {
								return // the child's own passes
							}
							*got = append(*got, s)
							if len(*got)-1 == panicAt {
								panic("observer bug")
							}
						}
					}
					var first, second []string
					run := func() (v any, err error) {
						defer func() { v = recover() }()
						_, err = workflow.RunInline(ctx, fl, 1, workflow.Store(st), workflow.RunIDOf("r1"), workflow.Observe(see(&first, panicAt)), workflow.Observe(see(&second, -1)))
						return nil, err
					}
					if v, _ := run(); (v != nil) != (panicAt > 0) {
						t.Errorf("the caller got the panic %v", v)
					}
					if !slices.Equal(first, c.want) || !slices.Equal(second, c.want) {
						t.Errorf("told %q and %q, want %q", first, second, c.want)
					}
					if _, err := workflow.RunInline(context.Background(), fl, 1, workflow.Store(st), workflow.RunIDOf("r1")); errors.Is(err, journal.ErrLeaseLost) {
						t.Errorf("the run is still held: %v", err)
					}
				})
			}
		}
	}
}

// An Observer that panics on a notice of what a Begin changed gives the run
// back: here a resumed child wakes the parent it had stopped.
func TestInlineBeginNoticePanicHoldsNoRun(t *testing.T) {
	st := memory.New().Inline()
	sig := workflow.NewSignal[string]("go")
	name := "a"
	kid := workflow.Define("kid", func(ctx workflow.Ctx, v int) (int, error) {
		if _, err := workflow.Run(ctx, name, func(context.Context) (int, error) { return 1, nil }); err != nil {
			return 0, err
		}
		_, err := workflow.Wait(ctx, "w", sig)
		return 1, err
	}, workflow.Accepts(sig))
	par := workflow.Define("par", func(ctx workflow.Ctx, v int) (int, error) { return workflow.Call(ctx, "k", kid, 1) })
	var kidID workflow.RunID
	for _, name = range []string{"a", "b"} { // the second is a bad deploy: the child stops changed, and the parent with it
		_, _ = workflow.RunInline(context.Background(), par, 1, workflow.Store(st), workflow.RunIDOf("r1"), workflow.Observe(func(o workflow.Observed) {
			if o.Flow == "kid" {
				kidID = o.Run
			}
		}))
	}
	name = "a"
	told := 0
	resume := func(boom bool) (v any, err error) {
		defer func() { v = recover() }()
		_, err = workflow.RunInline(context.Background(), kid, 1, workflow.Store(st), workflow.RunIDOf(kidID), workflow.Observe(func(o workflow.Observed) {
			if o.Flow == "par" {
				told++
				if boom {
					panic("observer bug")
				}
			}
		}))
		return nil, err
	}
	if v, _ := resume(true); v == nil || told != 1 {
		t.Fatalf("panic %v, the parent told %d times: the case shows nothing", v, told)
	}
	if v, err := resume(false); v != nil || errors.Is(err, journal.ErrLeaseLost) {
		t.Errorf("run again: panic %v, %v; the run is held by a pass that is over", v, err)
	}
}

// An operator's lease ends with the operator. A later pass of RunInline has none
// that ends, so a cancel only asks it to stop, however long it runs: it never
// ends the run under it.
func TestInlinePassOutlivesAnOperatorsLease(t *testing.T) {
	for name, after := range map[string]func(t *testing.T, st journal.InlineStore, l journal.Lease){
		"given back": func(t *testing.T, st journal.InlineStore, l journal.Lease) {
			if _, err := st.Settle(t.Context(), l, journal.Settlement{Run: "r1", Abandon: true}); err != nil {
				t.Fatal(err)
			}
		},
		"never came back": func(*testing.T, journal.InlineStore, journal.Lease) {},
	} {
		t.Run(name, func(t *testing.T) {
			fk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
			be := memory.New(memory.WithClock(fk))
			st := be.Inline()
			during := func() {}
			fl := workflow.Define("fl", func(ctx workflow.Ctx, v int) (int, error) {
				during()
				return workflow.Run(ctx, "a", func(context.Context) (int, error) { return 0, workflow.Permanent(errors.New("no")) })
			})
			run := func() {
				_, _ = workflow.RunInline(t.Context(), fl, 1, workflow.Store(st), workflow.RunIDOf("r1"), workflow.Clock(fk))
			}
			run()
			bg, err := st.Begin(t.Context(), journal.BeginRequest{Run: "r1", Operator: true, Now: fk.Now()})
			if err != nil {
				t.Fatal(err)
			}
			after(t, st, bg.Lease)
			passes := 0
			during = func() {
				passes++
				fk.Advance(6 * time.Minute) // past the five minutes of an operator
				if _, err := be.Cancel(t.Context(), "r1"); err != nil {
					t.Error(err)
				}
				if r, err := be.Get(t.Context(), workflow.RunRef{ID: "r1"}); err != nil || r.Status != journal.RunRunning {
					t.Errorf("a cancel under a live pass: the run is %s, %v; want running until the pass ends", r.Status, err)
				}
			}
			run()
			if passes != 1 {
				t.Fatalf("%d passes after the operator, want 1: the case shows nothing", passes)
			}
			if r, err := be.Get(t.Context(), workflow.RunRef{ID: "r1"}); err != nil || r.Status != journal.RunCancelled {
				t.Errorf("after the pass the run is %s, %v; want cancelled", r.Status, err)
			}
		})
	}
}

// A process that dies in a pass leaves its run held, here right after a reset. Nobody else
// can take the run until the store forgets the passes of that process (Forget): the next
// pass goes on then, and the dead one writes nothing more.
func TestAPassGoesOnWhereADeadOneStood(t *testing.T) {
	st := memory.New().Inline()
	calls, during := 0, func() {}
	fl := workflow.Define("fl", func(ctx workflow.Ctx, v int) (int, error) {
		during()
		return workflow.Run(ctx, "a", func(context.Context) (int, error) {
			if calls++; calls == 1 {
				return 0, workflow.Permanent(errors.New("no"))
			}
			return 7, nil
		})
	})
	run := func(opts ...workflow.InlineOption) (int, error) {
		return workflow.RunInline(context.Background(), fl, 1, append(opts, workflow.Store(st), workflow.RunIDOf("r1"))...)
	}
	if _, err := run(); err == nil {
		t.Fatal("setting: the first attempt did not fail")
	}
	passes := 0
	during = func() {
		during = func() {}
		passes++
		if _, err := run(); !errors.Is(err, journal.ErrLeaseLost) {
			t.Errorf("a second pass while the first lives: %v, want ErrLeaseLost", err)
		}
		st.(interface{ Forget() }).Forget()
		if v, err := run(); v != 7 || err != nil {
			t.Errorf("the next process: %d, %v; want 7", v, err)
		}
	}
	if _, err := run(workflow.ResetFrom("a#0")); !errors.Is(err, journal.ErrLeaseLost) {
		t.Errorf("the pass that was forgotten: %v, want ErrLeaseLost", err)
	}
	if passes != 1 {
		t.Errorf("setting: %d passes after the reset, want 1", passes)
	}
}
