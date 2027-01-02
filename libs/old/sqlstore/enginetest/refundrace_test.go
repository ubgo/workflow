package enginetest_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// watch is what the workers' stores tell each other and the test: who holds a run,
// and that something moved.
type watch struct {
	mu    sync.Mutex
	holds map[string]*hold // by the run's instance: the last claim of it
	moved chan struct{}    // closed and replaced when a run was claimed, settled or let go
}

// hold is one lease of a run.
type hold struct {
	run      workflow.RunID
	renewals int
	long     chan struct{} // closed when the call that began under it outlived a whole lease, renewed
}

func (w *watch) of(callKey string) *hold {
	instance, _, _ := strings.Cut(callKey, "/")
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.holds[instance]
}

// next is closed at the next move. Take it before you look.
func (w *watch) next() <-chan struct{} { w.mu.Lock(); defer w.mu.Unlock(); return w.moved }

func (w *watch) move() {
	w.mu.Lock()
	defer w.mu.Unlock()
	close(w.moved)
	w.moved = make(chan struct{})
}

// cutOff is a store whose renewals fail for some passes for good, as for a
// worker the network cut off: another worker takes the run over while the first
// one may still be in the middle of a call. The first pass it renews is one of them
// and the second is not, so that a short race has both.
type cutOff struct {
	*sqlstore.Backend
	w    *watch
	mu   sync.Mutex
	r    *rand.Rand
	pass map[string]bool // run and lease: it is cut off
	cut  int
}

func (c *cutOff) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	got, cs, err := c.Backend.Claim(ctx, req)
	c.w.mu.Lock()
	for _, x := range got {
		c.w.holds[x.Begun.Instance] = &hold{run: x.Row.ID, long: make(chan struct{})}
	}
	c.w.mu.Unlock()
	if len(got)+len(cs) > 0 {
		c.w.move()
	}
	return got, cs, err
}

func (c *cutOff) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	defer c.w.move()
	return c.Backend.Settle(ctx, l, s)
}

func (c *cutOff) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	c.mu.Lock()
	k := string(run) + "/" + l.Token
	off, met := c.pass[k]
	if !met {
		off = len(c.pass) == 0 || len(c.pass) > 1 && c.r.IntN(3) == 0
		c.pass[k] = off
		if off {
			c.cut++
		}
	}
	c.mu.Unlock()
	if off {
		return false, errDatabase
	}
	asked, err := c.Backend.Renew(ctx, run, l, d)
	if err != nil {
		return asked, err
	}
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	for _, h := range c.w.holds {
		if h.run == run {
			if h.renewals++; h.renewals == 3 { // three to a lease
				close(h.long)
			}
		}
	}
	return asked, nil
}

// till is a provider that acts once per key and may act late, after the worker
// that asked has lost its run.
type till struct {
	w          *watch
	be         *sqlstore.Backend
	ctx        context.Context // of the test
	mu         sync.Mutex
	r          *rand.Rand
	acts       map[string]int // by order and what: under how many keys it acted
	keys       map[string]bool
	asks       int
	held, late int                    // the long calls that outlived a lease, and those that acted after it was over
	lost       []string               // the calls whose lease it did not find
	calls      map[string]*orderBells // by order
}

// orderBells is what the operators of one order and its calls tell each other.
type orderBells struct {
	shipped, refunding, among gate // a parcel was asked for; the refund is asked for; an operator got an answer since
}

func (b *till) n(n int) int { b.mu.Lock(); defer b.mu.Unlock(); return b.r.IntN(n) }

// isLong says whether this call takes long: each does until one outlived a lease
// that was renewed and one acted after its lease was over, and then some.
func (b *till) isLong() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.held == 0 || b.late == 0 || b.r.IntN(4) == 0
}

// takeLong lasts until the pass has been renewed for a whole lease, or, in a pass
// that is cut off, until its lease is over: it does not end with its ctx. A pass
// that was renewed and is told to stop keeps its lease until this call is over, so
// there it just ends. late says that the run is another's by now, or nobody's.
func (b *till) takeLong(ctx context.Context, h *hold) (late bool) {
	select {
	case <-h.long:
		b.mu.Lock()
		b.held++
		b.mu.Unlock()
		return false
	case <-ctx.Done():
	}
	b.w.mu.Lock()
	renewed := h.renewals > 0
	b.w.mu.Unlock()
	if renewed {
		return false
	}
	key := callKey(ctx)
	err := asked(b.ctx, func() bool {
		row, err := b.be.Get(b.ctx, workflow.RunRef{ID: h.run})
		return err == nil && (row.Status != journal.RunRunning || b.w.of(key) != h)
	})
	if err != nil { // the test is over
		return false
	}
	b.mu.Lock()
	b.late++
	b.mu.Unlock()
	return true
}

// noParcel is the order whose parcel never comes to be done, and which nobody cancels:
// what an operator asks of it once the refund was called is refused for the refund alone.
const noParcel = "o0"

// slowPaper is the order whose refund, once the money is back, waits for its paper. Its
// paper comes when an operator has reset the refund there (paper).
const slowPaper = "o1"

// unknownRefund is the order whose refund is cancelled each time its body runs, before it
// made a call (cancelUnknown): nobody knows what such a body did, so the order needs a person.
const unknownRefund = "o2"

func (b *till) act(what string) provider {
	return provider{true, func(ctx context.Context, order string) (string, error) {
		k := callKey(ctx)
		h := b.w.of(k)
		if h == nil {
			b.mu.Lock()
			b.lost = append(b.lost, k)
			b.mu.Unlock()
			return "", errors.New("whose call is this?")
		}
		switch m := b.calls[order]; what {
		case "ship":
			m.shipped.open()
		case "void":
			m.refunding.open()
			m.among.wait(ctx) // an operator comes while it is on its way
		}
		late := b.isLong() && b.takeLong(ctx, h)
		if !late && b.n(6) == 0 {
			return "", errors.New("no connection") // and nobody knows whether it acted
		}
		b.mu.Lock()
		b.asks++
		if !b.keys[what+k] {
			b.keys[what+k] = true
			b.acts[order+" "+what]++
		}
		b.mu.Unlock()
		if b.n(5) == 0 || what == "ship" && order == noParcel {
			return "", errLost
		}
		return "ok", nil
	}}
}

// TestARefundByAChildInARace: orders charge a card, call a packer whose parcels
// fail, and give the card back through a child, which may fail before or after it
// did. Three workers run them on short leases; some are cut off in the middle and
// lose their runs to another; and operators reset, resume and cancel the parcels
// and the refund, and reset the order, all the while. Nobody cancels an order: it
// would never come to its refund. Then each refund is brought to its end, so that
// for each order the card is charged under one key and given back under one,
// whatever happened; and nothing an operator asks for after the refund was called
// brings a parcel or the charge back.
//
// No time places the operators: they come before the refund, which waits for them;
// among it, since it goes on only after one got an answer; and after the order ended.
// Then one resumes the parcel that is sure to have failed (noParcel), one refund waits
// until it was reset (slowPaper), and one is cancelled each time before it made a call
// (unknownRefund).
func TestARefundByAChildInARace(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		orders := 16
		if e.Name == "sqlite" { // one writer at a time for the whole file, and slow under the race detector
			orders = 5
		}
		orders = envInt("WFTEST_REFUND_ORDERS", orders)
		seed := uint64(envInt("WFTEST_REFUND_SEED", int(time.Now().UnixNano()%1e6)))
		t.Logf("seed %d", seed)
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		w := &watch{holds: map[string]*hold{}, moved: make(chan struct{})}
		bank := &till{w: w, be: e.Open(t, loc).Backend(), ctx: ctx, r: rand.New(rand.NewPCG(seed, 1)), acts: map[string]int{}, keys: map[string]bool{}, calls: map[string]*orderBells{}}
		for n := range orders {
			bank.calls[fmt.Sprintf("o%d", n)] = &orderBells{}
		}
		closed := workflow.NewSignal[string]("closed")
		payBackNow := workflow.NewSignal[string]("pay-back")
		paperCame := workflow.NewSignal[string]("paper")
		once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})

		parcel := workflow.Define("parcel", func(ctx workflow.Ctx, in string) (string, error) {
			if strings.HasPrefix(in, "open/") { // holds its group open, so that a parcel beside it can be reset alone
				return workflow.Wait(ctx, "closed", closed)
			}
			return workflow.Do(ctx, "ship", bank.act("ship"), in, once)
		}, workflow.Accepts(closed))
		packer := workflow.Define("packer", func(ctx workflow.Ctx, in string) (string, error) {
			if strings.HasPrefix(in, "open/") {
				return workflow.Wait(ctx, "closed", closed)
			}
			_, err := workflow.Spawn(ctx, "parcels", parcel, []string{in, "open/" + in}, workflow.Detach())
			return "", err
		}, workflow.Accepts(closed))
		back := workflow.Define("back", func(ctx workflow.Ctx, in string) (string, error) {
			if in == unknownRefund {
				bank.calls[in].refunding.open()
				<-ctx.Done()
				return "", context.Cause(ctx)
			}
			if _, err := workflow.Do(ctx, "void", bank.act("void"), in, once); err != nil {
				return "", err
			}
			if in == slowPaper {
				if _, err := workflow.Wait(ctx, "paper", paperCame); err != nil {
					return "", err
				}
			}
			return workflow.Run(ctx, "receipt", func(context.Context) (string, error) {
				if bank.n(3) == 0 {
					return "", workflow.Permanent(errors.New("no paper"))
				}
				return "", nil
			}, workflow.ReadOnly())
		}, workflow.Accepts(paperCame))
		order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			_, err := workflow.Do(ctx, "charge", bank.act("charge"), in, workflow.Retry(workflow.RetryPolicy{Attempts: 20, Initial: 10 * time.Millisecond, Max: 50 * time.Millisecond}))
			if err != nil {
				return "", err
			}
			paid, _ := workflow.LastCall(ctx)
			if _, err := workflow.Spawn(ctx, "packers", packer, []string{in, "open/" + in}, workflow.Detach()); err != nil {
				return "", err
			}
			if _, err := workflow.Wait(ctx, "told", payBackNow); err != nil {
				return "", err
			}
			if _, err := workflow.Call(workflow.Compensating(ctx, paid), "refund", back, in); err != nil {
				return "", err
			}
			return "", errors.New("given back")
		}, workflow.Accepts(payBackNow))

		var cuts []*cutOff
		var ops *engine.Engine
		for i := range 3 {
			c := &cutOff{Backend: e.Open(t, loc).Backend(), w: w, r: rand.New(rand.NewPCG(seed, uint64(10+i))), pass: map[string]bool{}}
			cuts = append(cuts, c)
			worker := engine.New(c, engine.Poll(20*time.Millisecond), engine.Lease(600*time.Millisecond), engine.Grace(50*time.Millisecond), engine.MaxReclaims(100), engine.Node(fmt.Sprint("w", i)), engine.Logger(nil)).Worker(engine.Slots(20))
			if err := worker.Register(order, packer, parcel, back); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			wctx, stop := context.WithCancel(ctx)
			go func() { done <- worker.Start(wctx) }()
			t.Cleanup(func() { stop(); <-done })
		}
		ops = engine.New(e.Open(t, loc).Backend(), engine.StartOnly())
		if e.Name == "postgres" { // one lock order
			before := enginetest.Deadlocks()
			defer func() {
				if n := enginetest.Deadlocks() - before; n > 0 {
					t.Errorf("%d deadlocks: the writes do not take one lock order", n)
				}
			}()
		}

		var mu sync.Mutex
		count := map[string]int{}
		var wg sync.WaitGroup
		begun := time.Now()
		aside := func() {}         // ends what stands beside the operators of two orders
		defer func() { aside() }() // also when the test ends early
		var handles []workflow.Handle[string]
		for n := range orders {
			name := fmt.Sprintf("o%d", n)
			h, err := order.Start(ctx, ops, name)
			if err != nil {
				t.Fatal(err)
			}
			handles = append(handles, h)
			m := bank.calls[name]
			beside := func(f func(context.Context) error) {
				done, before := make(chan struct{}), aside
				fctx, stop := context.WithCancel(ctx)
				go func() {
					defer close(done)
					if err := f(fctx); err != nil {
						t.Errorf("%s: %v", name, err)
					}
				}()
				aside = func() { before(); stop(); <-done }
			}
			switch name {
			case slowPaper:
				beside(func(ctx context.Context) error {
					return paper(ctx, ops, h, w, paperCame, func() { mu.Lock(); count["refund-reset let through"]++; mu.Unlock() })
				})
			case unknownRefund:
				beside(func(ctx context.Context) error { m.refunding.wait(ctx); return cancelUnknown(ctx, ops, h, w) })
			}
			var ready sync.WaitGroup // both operators had their turn before the refund
			ready.Add(2)
			wg.Go(func() {
				ready.Wait()
				if err := workflow.Send(ctx, ops, h.Ref(), payBackNow, ""); err != nil {
					t.Errorf("%s is not told to pay back: %v", name, err)
				}
			})
			for p := range 2 {
				r := rand.New(rand.NewPCG(seed, uint64(1000+10*n+p)))
				// ask gets n answers. A run that a worker or another operator holds gives
				// none, nor does one that is not there yet: then something has to move first.
				ask := func(when string, n int, answered func()) {
					for n > 0 {
						moved := w.next()
						what, after, err := operate(ctx, ops, h.Ref().ID, r, r.IntN(14))
						if ctx.Err() != nil {
							t.Errorf("%s: the operator %s the refund still wants %d answers: %v", name, when, n, ctx.Err())
							return
						}
						how := "let through"
						switch {
						case what == "":
							how = ""
						case err == nil && after:
							t.Errorf("%s: %s was asked for after the refund was called, and was let through", name, what)
						case err == nil:
						case errors.As(err, new(*journal.ForwardError)):
							how = "refused by the rule"
						case errors.Is(err, journal.ErrLeaseLost):
							how = "held"
						case errors.Is(err, journal.ErrMisuse), errors.Is(err, workflow.ErrRunEnded), errors.Is(err, journal.ErrNotFound):
							how = "refused"
						default:
							t.Errorf("%s: %s: %v", name, what, err)
						}
						if how != "" {
							mu.Lock()
							count[what[:strings.IndexByte(what+" of", ' ')]+" "+how]++
							if how != "held" {
								count["answered "+when+" the refund"]++
							}
							mu.Unlock()
						}
						if how == "" || how == "held" {
							select {
							case <-moved:
							case <-ctx.Done():
							}
							continue
						}
						w.move() // it may have held a run that another operator wants
						answered()
						n--
					}
				}
				wg.Go(func() {
					m.shipped.wait(ctx)
					ask("before", 15, func() {})
					ready.Done()
					m.refunding.wait(ctx)
					ask("among", 15, m.among.open)
					if err := failed(ctx, ops, h); err != nil {
						t.Errorf("%s: %v", name, err)
						return
					}
					ask("after", 30, func() {})
					if name == noParcel && p == 0 {
						if err := resumeRefused(ctx, ops, h, w, r); err != nil {
							t.Errorf("%s: %v", name, err)
							return
						}
						mu.Lock()
						count["parcel-resume refused by the rule"]++
						mu.Unlock()
					}
				})
			}
		}
		wg.Wait()
		again := 0
		person := map[string]bool{} // the orders that need one: their card may not have its money back
		for n, h := range handles {
			tries, err := payBack(ctx, ops, h)
			if errors.Is(err, errNeedsPerson) { // operate avoids it, and another operator may come between
				person[fmt.Sprintf("o%d void", n)] = true
				count["orders that need a person"]++
			} else if err != nil {
				t.Fatalf("o%d: its refund came to no end: %v", n, err)
			}
			again += tries
		}
		aside()
		t.Logf("%v for %d orders", time.Since(begun).Round(time.Millisecond), orders)
		bank.mu.Lock()
		defer bank.mu.Unlock()
		for n := range orders {
			for _, what := range []string{"charge", "void"} { // one that never came has no line in acts
				k := fmt.Sprintf("o%d %s", n, what)
				if got := bank.acts[k]; got != 1 && !(got == 0 && person[k]) {
					t.Errorf("%s: acted under %d keys, want one", k, got)
				}
			}
		}
		for k, n := range bank.acts {
			count["acted: "+k[strings.IndexByte(k, ' ')+1:]] += n
		}
		count["calls that outlived a lease"], count["calls that acted after their lease"] = bank.held, bank.late
		if len(bank.lost) > 0 {
			t.Errorf("no lease is known of the calls %q", bank.lost)
		}
		for _, c := range cuts {
			c.mu.Lock()
			count["passes cut off"] += c.cut
			c.mu.Unlock()
		}
		reached := []string{"acted: void", "passes cut off", "parcel-reset refused by the rule", "parcel-resume refused by the rule", "order-reset refused by the rule", "refund-reset let through", "orders that need a person",
			"answered before the refund", "answered among the refund", "answered after the refund", "calls that outlived a lease", "calls that acted after their lease"}
		if e.Name == "postgres" { // enough orders for the rest too
			reached = append(reached, "acted: ship", "parcel-reset let through", "refund-cancel let through", "order-again let through")
		}
		for _, k := range reached {
			if count[k] == 0 {
				t.Errorf("no %q: the test did not reach what it is for", k)
			}
		}
		t.Logf("%s: %d asked of the bank, %d refunds asked for again at the end, %v", e.Name, bank.asks, again, count)
	})
}

// resumeRefused resumes the parcel of noParcel until it is refused for the refund. A
// parcel that still runs, or that the other operator holds, is asked about again when
// something moved.
func resumeRefused(ctx context.Context, ops *engine.Engine, h workflow.Handle[string], w *watch, r *rand.Rand) error {
	for {
		moved := w.next()
		what, after, err := operate(ctx, ops, h.Ref().ID, r, 0)
		switch {
		case errors.As(err, new(*journal.ForwardError)):
			return nil
		case what != "" && err == nil && after:
			return fmt.Errorf("%s was asked for after the refund was called, and was let through", what)
		}
		select {
		case <-moved:
		case <-ctx.Done():
			return fmt.Errorf("no resume of its parcel was refused for the refund, the last one: %s, %v%s",
				what, err, treeOf(context.WithoutCancel(ctx), ops, h.Ref().ID, "\n  "))
		}
	}
}

// paper resets the refund of slowPaper once it waits for its paper, and then lets each
// refund of that order have its paper, until ctx ends: one that was cancelled, or
// asked for again, waits for it again. was hears of the reset.
func paper(ctx context.Context, ops *engine.Engine, h workflow.Handle[string], w *watch, came workflow.Signal[string], was func()) error {
	wasReset := false
	for {
		moved := w.next()
		err := eachRefund(ctx, ops, h, func(v journal.View) error {
			if v.Status != journal.RunWaiting {
				return nil
			}
			ref := workflow.RunRef{ID: v.Run}
			if !wasReset {
				err := ops.Reset(ctx, ref, journal.ResetRequest{From: "void#0"})
				if err == nil {
					wasReset = true
					was()
					w.move() // an operator may have met it held
				}
				return err
			}
			return workflow.Send(ctx, ops, ref, came, "")
		})
		switch {
		case ctx.Err() != nil:
			return nil // the counts say whether it was reset
		case err == nil, errors.Is(err, journal.ErrLeaseLost), // an operator or a worker has it
			errors.Is(err, workflow.ErrRunEnded), errors.Is(err, journal.ErrMisuse): // or it was cancelled meanwhile
		default:
			return fmt.Errorf("the paper of its refund: %w", err)
		}
		select {
		case <-moved:
		case <-ctx.Done():
		}
	}
}

// cancelUnknown cancels the refund of unknownRefund, whose body has begun, and again
// whenever an operator had it run once more, until ctx ends.
func cancelUnknown(ctx context.Context, ops *engine.Engine, h workflow.Handle[string], w *watch) error {
	for {
		moved := w.next()
		err := eachRefund(ctx, ops, h, func(v journal.View) error {
			if v.Status != journal.RunRunning || v.CancelAsked {
				return nil
			}
			return ops.Cancel(ctx, workflow.RunRef{ID: v.Run})
		})
		switch {
		case ctx.Err() != nil:
			return nil
		case err != nil && !errors.Is(err, journal.ErrLeaseLost) && !errors.Is(err, workflow.ErrRunEnded):
			return fmt.Errorf("the cancel of its refund: %w", err)
		}
		select {
		case <-moved:
		case <-ctx.Done():
		}
	}
}

// eachRefund calls fn with each refund the order called, until one is an error.
func eachRefund(ctx context.Context, ops *engine.Engine, h workflow.Handle[string], fn func(journal.View) error) error {
	order, err := history.Read(ctx, ops.Backend(), h.Ref())
	if err != nil {
		return err
	}
	for _, l := range order.Children {
		if l.Record != "refund#0" {
			continue
		}
		v, err := history.Read(ctx, ops.Backend(), workflow.RunRef{ID: l.Run})
		if err == nil {
			err = fn(v)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// failed waits for the order to fail. One that does not is an error that shows the
// order and the runs below it as they stand.
func failed(ctx context.Context, ops *engine.Engine, h workflow.Handle[string]) error {
	short, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, err := h.Result(short)
	if ended := (*workflow.RunError)(nil); errors.As(err, &ended) && ended.Status == journal.RunFailed {
		return nil
	}
	return fmt.Errorf("the order came to %w, want it failed%s", err, treeOf(context.WithoutCancel(ctx), ops, h.Ref().ID, "\n  "))
}

// treeOf is a run and those below it, for the message of a failed test.
func treeOf(ctx context.Context, ops *engine.Engine, id workflow.RunID, line string) string {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	v, err := history.Read(ctx, ops.Backend(), workflow.RunRef{ID: id})
	if err != nil {
		return line + err.Error()
	}
	row, err := ops.Backend().Get(ctx, workflow.RunRef{ID: id})
	s := fmt.Sprintf("%s%s %s is %s, attempt %d, due %v, lease of %q until %v, cancel asked %v, waits %+v, error %+v (%v)",
		line, v.Flow, id, v.Status, v.Attempt, v.DueAt, row.Node, row.LeaseEnd, v.CancelAsked, v.Waits, v.Err, err)
	for _, r := range v.Records {
		s += fmt.Sprintf("%s  %s %s of attempt %d, try %d, took %q", line, r.Key, r.Status, r.Attempt, r.Tries, r.Took)
	}
	for _, r := range v.Page {
		s += fmt.Sprintf("%s  page: %v %s%s", line, r.At, r.ID, r.Output)
	}
	for _, l := range v.Children {
		s += treeOf(ctx, ops, l.Run, line+"    ")
	}
	return s
}

// errNeedsPerson: the refund of an order was cancelled in an attempt that had saved no
// call, while its worker was cut off. Nobody knows what that attempt did, so the order is
// not reset from its refund any more.
var errNeedsPerson = errors.New("the refund was cancelled, and nobody knows what it did")

// payBack brings the refund of an order to its end, now that no operator comes any
// more: while it has not worked, it is asked for again, and tries says how often.
// The workers are still cut off meanwhile.
func payBack(ctx context.Context, ops *engine.Engine, h workflow.Handle[string]) (tries int, err error) {
	const most = 100 // each works with a chance of about four in nine
	for ; ; tries++ {
		if err := failed(ctx, ops, h); err != nil {
			return tries, err
		}
		done := false
		err := eachRefund(ctx, ops, h, func(back journal.View) error { done = done || back.Status == journal.RunDone; return nil })
		if err != nil || done {
			return tries, err
		}
		if tries == most {
			return tries, fmt.Errorf("asked for %d times%s", tries, treeOf(ctx, ops, h.Ref().ID, "\n  "))
		}
		if err := ops.Reset(ctx, h.Ref(), journal.ResetRequest{From: "refund#0"}); err != nil {
			unknown := false
			if errors.As(err, new(*journal.ForwardError)) {
				_ = eachRefund(ctx, ops, h, func(back journal.View) error {
					unknown = unknown || back.Status == journal.RunCancelled && len(back.Records) == 0
					return nil
				})
			}
			if unknown {
				return tries, errNeedsPerson
			}
			return tries, fmt.Errorf("asked for again: %w", err)
		}
	}
}

// operate does one thing an operator may do to a run of the order, by n from 0 to 13: 0
// resumes the parcel, and the others may do another one than n says. what is "" when
// the run it chose is not there, or did nothing yet. after says that the refund had
// been called before it was asked, and that it would bring back what the refund speaks
// for.
func operate(ctx context.Context, ops *engine.Engine, id workflow.RunID, r *rand.Rand, n int) (what string, after bool, err error) {
	order, err := history.Read(ctx, ops.Backend(), workflow.RunRef{ID: id})
	if err != nil {
		return "export", false, err
	}
	called := slices.ContainsFunc(order.Records, func(x journal.Record) bool { return x.Key == "refund#0" })
	child := func(v journal.View, key string) (journal.View, bool) {
		for _, l := range v.Children {
			if l.Record == key {
				if c, err := history.Read(ctx, ops.Backend(), workflow.RunRef{ID: l.Run}); err == nil && !strings.Contains(string(c.Input), "open/") {
					return c, true
				}
			}
		}
		return journal.View{}, false
	}
	reset := func(v journal.View, from string) error {
		return ops.Reset(ctx, workflow.RunRef{ID: v.Run}, journal.ResetRequest{From: from})
	}
	pick := func(keys ...string) string { return keys[r.IntN(len(keys))] }
	noCancel := r.IntN(4) != 0 || strings.Contains(string(order.Input), `"`+noParcel+`"`)
	switch { // else a parcel
	case n >= 5 && n != 9 && n != 12 && !called, // there is no refund yet
		n == 9 && !called && r.IntN(12) != 0, // or the order never comes to its refund
		n == 12 && noCancel:                  // a cancelled parcel is over, and no reset of it says anything more
		n = r.IntN(5)
	}
	switch {
	case n < 5: // a parcel
		p, ok := child(order, "packers#0")
		if !ok {
			return "", false, nil
		}
		k, ok := child(p, "parcels#0")
		if !ok {
			return "", false, nil
		}
		if n == 0 {
			return "parcel-resume of " + string(k.Run), called, ops.Resume(ctx, workflow.RunRef{ID: k.Run})
		}
		return "parcel-reset of " + string(k.Run), called, reset(k, pick(journal.FromStart, "ship#0"))
	case n < 9: // the refund
		b, ok := child(order, "refund#0")
		if !ok {
			return "", false, nil
		}
		if n == 5 {
			return "refund-resume of " + string(b.Run), false, ops.Resume(ctx, workflow.RunRef{ID: b.Run})
		}
		return "refund-reset of " + string(b.Run), false, reset(b, pick(journal.FromStart, "void#0", "receipt#0"))
	case n < 10:
		return "order-reset of " + string(id), called, reset(order, pick(journal.FromStart, "charge#0", "packers#0"))
	case n < 12:
		return "order-again of " + string(id), false, reset(order, "refund#0")
	case n < 13:
		p, ok := child(order, "packers#0")
		if !ok {
			return "", false, nil
		}
		k, ok := child(p, "parcels#0")
		if !ok {
			return "", false, nil
		}
		return "parcel-cancel of " + string(k.Run), false, ops.Cancel(ctx, workflow.RunRef{ID: k.Run})
	default:
		// One cancelled before it saved a call: in its first attempt it gave nothing back,
		// and the order may be reset over it, so after would say nothing. In a later one
		// nobody knows what it did, and the order needs a person (errNeedsPerson).
		b, ok := child(order, "refund#0")
		if !ok {
			return "", false, nil
		}
		if len(b.Records) == 0 { // ask for something that gets an answer: once all else is over, nobody wakes who waits
			return "refund-resume of " + string(b.Run), false, ops.Resume(ctx, workflow.RunRef{ID: b.Run})
		}
		return "refund-cancel of " + string(b.Run), false, ops.Cancel(ctx, workflow.RunRef{ID: b.Run})
	}
}
