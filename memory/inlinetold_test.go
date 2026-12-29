package memory_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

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
							if o.Record.Key != "" || len(*got) == len(c.want) {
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
