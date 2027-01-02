package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
)

var errLostReply = errors.New("the connection broke")

// store is a host that keeps runs by their key and signals by their delivery id. Its first
// write answers with firstErr; firstKept says that the write was done all the same.
type store struct {
	*host
	firstErr  error
	firstKept bool
	calls     int
	runs      map[string]workflow.RunID
	signals   map[string]int
}

func newStore(firstErr error, firstKept bool) *store {
	return &store{host: newHost(), firstErr: firstErr, firstKept: firstKept, runs: map[string]workflow.RunID{}, signals: map[string]int{}}
}

// write does one write, unless it is a first one that fails and keeps nothing.
func (s *store) write(do func() error) error {
	s.calls++
	if s.calls > 1 || s.firstErr == nil {
		return do()
	}
	if s.firstKept {
		_ = do()
	}
	return s.firstErr
}

func (s *store) Start(_ context.Context, r workflow.StartRequest) (ref workflow.RunRef, err error) {
	ref.Flow = r.Flow
	err = s.write(func() error {
		id, was := s.runs[r.Key]
		if !was {
			id = workflow.RunID(fmt.Sprintf("run-%d", s.calls))
			s.runs[r.Key] = id
		}
		if ref.ID = id; r.Signal != nil {
			s.signals[string(id)+" "+r.Signal.ID]++
		}
		if was {
			return workflow.ErrExists
		}
		return nil
	})
	return ref, err
}

func (s *store) Deliver(_ context.Context, to workflow.RunRef, d workflow.Delivery) error {
	return s.write(func() error { s.signals[string(to.ID)+" "+d.ID]++; return nil })
}

// inTwoTries runs one call whose first try fails after its work and whose second one ends done.
func inTwoTries(t *testing.T, work func(ctx context.Context) error) {
	t.Helper()
	twice(t, []string{"all"}, []string{"all"}, func(ctx context.Context, _ string) error { return work(ctx) })
}

var parcel = workflow.Define("parcel", func(workflow.Ctx, string) (int, error) { return 0, nil })

// TestAStartThatFailedIsMadeAgainUnderItsKey: an action asks for one run, and once more when
// the start failed. However often the call runs, that is one run.
func TestAStartThatFailedIsMadeAgainUnderItsKey(t *testing.T) {
	for name, s := range map[string]*store{
		"the limit was full": newStore(workflow.ErrSkipped, false),
		"the reply was lost": newStore(errLostReply, true),
	} {
		t.Run(name, func(t *testing.T) {
			inTwoTries(t, func(ctx context.Context) (err error) {
				for range 3 {
					if _, err = parcel.Start(ctx, s, "order-1"); err == nil {
						return nil
					}
				}
				return err
			})
			if s.calls != 3 { // two in the first try, one in the second
				t.Fatalf("setting: the host got %d starts, want 3", s.calls)
			}
			if len(s.runs) != 1 {
				t.Errorf("one parcel was asked for, and there are %d runs: %v", len(s.runs), s.runs)
			}
		})
	}
}

// TestAStartThatWasRolledBackIsMadeAgainUnderItsKey: an action starts a run in a transaction
// of its own and begins that anew when the commit is refused. Start said nil both times, and
// only the second run is there, with its signal once.
func TestAStartThatWasRolledBackIsMadeAgainUnderItsKey(t *testing.T) {
	goOn := workflow.NewSignal[string]("go")
	fl := workflow.Define("signalled", func(workflow.Ctx, string) (int, error) { return 0, nil }, workflow.Accepts(goOn))
	for name, opts := range map[string][]workflow.StartOption{
		"without a key": {workflow.WithSignal(goOn, "now")},
		"with a key":    {workflow.WithSignal(goOn, "now"), workflow.Key("parcel-1"), workflow.KeepKey()},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStore(nil, false)
			inTwoTries(t, func(ctx context.Context) error {
				if _, err := fl.Start(ctx, s, "order-1", opts...); err != nil && !errors.Is(err, workflow.ErrExists) {
					return err
				}
				if s.calls > 1 {
					return nil
				}
				clear(s.runs) // the commit was refused
				clear(s.signals)
				_, err := fl.Start(ctx, s, "order-1", opts...)
				return err
			})
			if s.calls != 3 {
				t.Fatalf("setting: the host got %d starts, want 3", s.calls)
			}
			if len(s.runs) != 1 || len(s.signals) != 1 {
				t.Errorf("one parcel was asked for, and there are the runs %v with the signals %v", s.runs, s.signals)
			}
		})
	}
}

// TestASecondEqualStartOfATryIsTold: one flow with one input is one run of a call. The try
// that was given the run already gets ErrExists and the run, so nobody loses a second run
// that was wanted without hearing of it. Each with a Key is a run of its own.
func TestASecondEqualStartOfATryIsTold(t *testing.T) {
	s := newStore(nil, false)
	inTwoTries(t, func(ctx context.Context) error {
		first, err := parcel.Start(ctx, s, "order-1")
		if err != nil {
			return err
		}
		second, err := parcel.Start(ctx, s, "order-1")
		if !errors.Is(err, workflow.ErrExists) || !strings.Contains(fmt.Sprint(err), "KeepKey") || second.Ref() != first.Ref() {
			t.Errorf("the second equal start: %v, %v; want ErrExists that names KeepKey, and %v", second.Ref(), err, first.Ref())
		}
		return nil
	})
	if len(s.runs) != 1 || s.calls != 4 {
		t.Errorf("%d starts made %d runs, want 4 and 1", s.calls, len(s.runs))
	}
}

// TestOneStartOnTwoHostsIsTwoRuns: a run counts by its id, so an equal start on another
// engine is no second one, in whatever order the next try asks the two.
func TestOneStartOnTwoHostsIsTwoRuns(t *testing.T) {
	a, b := newStore(nil, false), newStore(nil, false)
	b.calls = 100 // its runs have other ids
	hosts := []*store{a, b}
	inTwoTries(t, func(ctx context.Context) error {
		for _, s := range hosts {
			if _, err := parcel.Start(ctx, s, "order-1"); err != nil {
				return err
			}
		}
		hosts = []*store{b, a}
		return nil
	})
	if len(a.runs) != 1 || len(b.runs) != 1 {
		t.Errorf("the hosts have the runs %v and %v, want one each", a.runs, b.runs)
	}
}

// TestASendThatFailedIsMadeAgainUnderItsID: a send made again after an error is the same
// signal, and two equal sends that the host took are two.
func TestASendThatFailedIsMadeAgainUnderItsID(t *testing.T) {
	add := workflow.NewSignal[string]("add")
	for _, lamps := range []int{1, 2} {
		t.Run(fmt.Sprint(lamps, " lamps"), func(t *testing.T) {
			s := newStore(errLostReply, true)
			inTwoTries(t, func(ctx context.Context) error {
				for range lamps {
					var err error
					for range 3 {
						if err = workflow.Send(ctx, s, workflow.RunRef{ID: "cart"}, add, "lamp"); err == nil {
							break
						}
					}
					if err != nil {
						return err
					}
				}
				return nil
			})
			if s.calls != 2*lamps+1 {
				t.Fatalf("setting: the host got %d sends, want %d", s.calls, 2*lamps+1)
			}
			if len(s.signals) != lamps {
				t.Errorf("%d lamps were sent, and the cart has %d: %v", lamps, len(s.signals), s.signals)
			}
		})
	}
}

// TestASendThatFailedGivesBackItsOwnNumber: of two equal sends the first fails while the
// second one is under way. The number of the second stays taken, and the first made again
// has its own.
func TestASendThatFailedGivesBackItsOwnNumber(t *testing.T) {
	add := workflow.NewSignal[string]("add")
	cart := workflow.RunRef{ID: "cart"}
	s := newStore(nil, false)
	fl := workflow.Define("fills", func(ctx workflow.Ctx, _ string) (int, error) {
		return workflow.Run(ctx, "fill", func(ctx context.Context) (int, error) {
			first := &sendInside{store: s, inside: func() error { return workflow.Send(ctx, s, cart, add, "lamp") }}
			if err := workflow.Send(ctx, first, cart, add, "lamp"); !errors.Is(err, errLostReply) {
				return 0, fmt.Errorf("setting: the first send: %w", err)
			}
			return 0, workflow.Send(ctx, s, cart, add, "lamp")
		})
	})
	if _, err := workflow.RunInline(bg, fl, "x"); err != nil {
		t.Fatal(err)
	}
	if len(s.signals) != 2 || s.calls != 3 {
		t.Errorf("%d sends are the signals %v, want 3 and two of them", s.calls, s.signals)
	}
}

// sendInside keeps a signal, lets another send run, and loses its own reply.
type sendInside struct {
	*store
	inside func() error
}

func (s *sendInside) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	return errors.Join(s.store.Deliver(ctx, to, d), s.inside(), errLostReply)
}

// panicking keeps a signal and panics before it answers.
type panicking struct{ *store }

func (p panicking) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	_ = p.store.Deliver(ctx, to, d)
	panic("the driver has a bug")
}

// TestASendWhoseHostPanickedIsMadeAgainUnderItsID: the action recovers and sends again.
func TestASendWhoseHostPanickedIsMadeAgainUnderItsID(t *testing.T) {
	add := workflow.NewSignal[string]("add")
	cart, s := workflow.RunRef{ID: "cart"}, newStore(nil, false)
	inTwoTries(t, func(ctx context.Context) error {
		func() {
			defer func() { _ = recover() }()
			_ = workflow.Send(ctx, panicking{s}, cart, add, "lamp")
		}()
		return workflow.Send(ctx, s, cart, add, "lamp")
	})
	if s.calls != 4 || len(s.signals) != 1 {
		t.Errorf("%d sends are the signals %v, want 4 and one of them", s.calls, s.signals)
	}
}

// TestTheSignalOfAStartIsNoSend: a start gives its run a signal, and the same call sends that
// run an equal one by its key. Those are two signals.
func TestTheSignalOfAStartIsNoSend(t *testing.T) {
	add := workflow.NewSignal[string]("add")
	cart := workflow.Define("cart", func(workflow.Ctx, string) (int, error) { return 0, nil }, workflow.Accepts(add))
	h := newHost()
	inTwoTries(t, func(ctx context.Context) error {
		if _, err := cart.Start(ctx, h, "ann", workflow.Key("cart-1"), workflow.KeepKey(), workflow.WithSignal(add, "lamp")); err != nil && !errors.Is(err, workflow.ErrExists) {
			return err
		}
		return workflow.Send(ctx, h, cart.Key("cart-1"), add, "lamp")
	})
	ids := map[string]bool{h.starts[0].Signal.ID: true, h.starts[1].Signal.ID: true, h.deliveries[0].ID: true, h.deliveries[1].ID: true}
	if len(ids) != 2 {
		t.Errorf("the signal of the start and the send have the ids %v, want one each in both tries", ids)
	}
}
