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
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// cutOff is a store whose renewals fail for some passes for good, as for a
// worker the network cut off: another worker takes the run over while the first
// one may still be in the middle of a call. The first pass it renews is one of them, so
// that a short race has one too.
type cutOff struct {
	*sqlstore.Backend
	mu   sync.Mutex
	r    *rand.Rand
	pass map[string]bool // run and lease: it is cut off
	cut  int
}

func (c *cutOff) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	c.mu.Lock()
	k := string(run) + "/" + l.Token
	off, met := c.pass[k]
	if !met {
		off = c.r.IntN(3) == 0 || len(c.pass) == 0
		c.pass[k] = off
		if off {
			c.cut++
		}
	}
	c.mu.Unlock()
	if off {
		return false, errDatabase
	}
	return c.Backend.Renew(ctx, run, l, d)
}

// till is a provider that acts once per key and may act late, after the worker
// that asked has lost its run.
type till struct {
	mu   sync.Mutex
	r    *rand.Rand
	acts map[string]int // by order and what: under how many keys it acted
	keys map[string]bool
	asks int
}

func (b *till) n(n int) int { b.mu.Lock(); defer b.mu.Unlock(); return b.r.IntN(n) }

func (b *till) act(what string) provider {
	return provider{true, func(ctx context.Context, order string) (string, error) {
		k := callKey(ctx)
		if b.n(4) == 0 {
			time.Sleep(time.Duration(b.n(900)) * time.Millisecond) // it does not look at its ctx
		}
		if b.n(6) == 0 {
			return "", errors.New("no connection") // and nobody knows whether it acted
		}
		b.mu.Lock()
		b.asks++
		if !b.keys[what+k] {
			b.keys[what+k] = true
			b.acts[order+" "+what]++
		}
		b.mu.Unlock()
		if b.n(5) == 0 {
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
		bank := &till{r: rand.New(rand.NewPCG(seed, 1)), acts: map[string]int{}, keys: map[string]bool{}}
		closed := workflow.NewSignal[string]("closed")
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
			if _, err := workflow.Do(ctx, "void", bank.act("void"), in, once); err != nil {
				return "", err
			}
			return workflow.Run(ctx, "receipt", func(context.Context) (string, error) {
				if bank.n(3) == 0 {
					return "", workflow.Permanent(errors.New("no paper"))
				}
				return "", nil
			}, workflow.ReadOnly())
		})
		order := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			_, err := workflow.Do(ctx, "charge", bank.act("charge"), in, workflow.Retry(workflow.RetryPolicy{Attempts: 20, Initial: 10 * time.Millisecond, Max: 50 * time.Millisecond}))
			if err != nil {
				return "", err
			}
			paid, _ := workflow.LastCall(ctx)
			if _, err := workflow.Spawn(ctx, "packers", packer, []string{in, "open/" + in}, workflow.Detach()); err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, "nap", 1200*time.Millisecond); err != nil {
				return "", err
			}
			if _, err := workflow.Call(workflow.Compensating(ctx, paid), "refund", back, in); err != nil {
				return "", err
			}
			return "", errors.New("given back")
		})

		var cuts []*cutOff
		var ops *engine.Engine
		for i := range 3 {
			c := &cutOff{Backend: e.Open(t, loc).Backend(), r: rand.New(rand.NewPCG(seed, uint64(10+i))), pass: map[string]bool{}}
			cuts = append(cuts, c)
			w := engine.New(c, engine.Poll(20*time.Millisecond), engine.Lease(600*time.Millisecond), engine.Grace(50*time.Millisecond), engine.MaxReclaims(100), engine.Node(fmt.Sprint("w", i)), engine.Logger(nil)).Worker()
			if err := w.Register(order, packer, parcel, back); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			wctx, stop := context.WithCancel(ctx)
			go func() { done <- w.Start(wctx) }()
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
		var handles []workflow.Handle[string]
		for n := range orders {
			name := fmt.Sprintf("o%d", n)
			h, err := order.Start(ctx, ops, name)
			if err != nil {
				t.Fatal(err)
			}
			handles = append(handles, h)
			for p := range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					r := rand.New(rand.NewPCG(seed, uint64(1000+10*n+p)))
					for range 60 {
						time.Sleep(time.Duration(r.IntN(120)) * time.Millisecond) // the operators come at any moment of the order
						what, after, err := operate(ctx, ops, h.Ref().ID, r)
						switch {
						case what == "":
							continue
						case err == nil && after:
							t.Errorf("%s: %s was asked for after the refund was called, and was let through", name, what)
							err = errors.New("wrong")
						case err != nil && !errors.Is(err, journal.ErrMisuse) && !errors.Is(err, journal.ErrLeaseLost) && !errors.Is(err, workflow.ErrRunEnded) && !errors.Is(err, journal.ErrNotFound):
							t.Errorf("%s: %s: %v", name, what, err)
						}
						how := "let through"
						if errors.As(err, new(*journal.ForwardError)) {
							how = "refused by the rule"
						} else if err != nil {
							how = "refused"
						}
						mu.Lock()
						count[what[:strings.IndexByte(what+" of", ' ')]+" "+how]++
						mu.Unlock()
					}
				}()
			}
		}
		wg.Wait()
		again := 0
		for n, h := range handles {
			tries, err := payBack(ctx, ops, h)
			if err != nil {
				t.Errorf("o%d: its refund came to no end: %v", n, err)
			}
			again += tries
		}
		t.Logf("%v for %d orders", time.Since(begun).Round(time.Millisecond), orders)
		bank.mu.Lock()
		defer bank.mu.Unlock()
		for n := range orders {
			for _, what := range []string{"charge", "void"} { // one that never came has no line in acts
				k := fmt.Sprintf("o%d %s", n, what)
				if got := bank.acts[k]; got != 1 {
					t.Errorf("%s: acted under %d keys, want one", k, got)
				}
			}
		}
		for k, n := range bank.acts {
			count["acted: "+k[strings.IndexByte(k, ' ')+1:]] += n
		}
		for _, c := range cuts {
			c.mu.Lock()
			count["passes cut off"] += c.cut
			c.mu.Unlock()
		}
		reached := []string{"acted: void", "passes cut off", "parcel-reset refused by the rule", "order-reset refused by the rule"}
		if e.Name == "postgres" { // enough orders for the rest too
			reached = append(reached, "acted: ship", "parcel-reset let through", "parcel-resume refused by the rule", "refund-reset let through", "refund-cancel let through", "order-again let through")
		}
		for _, k := range reached {
			if count[k] == 0 {
				t.Errorf("no %q: the test did not reach what it is for", k)
			}
		}
		t.Logf("%s: %d asked of the bank, %d refunds asked for again at the end, %v", e.Name, bank.asks, again, count)
	})
}

// payBack brings the refund of an order to its end, now that no operator comes any
// more: while it has not worked, it is asked for again, and tries says how often.
// The workers are still cut off meanwhile.
func payBack(ctx context.Context, ops *engine.Engine, h workflow.Handle[string]) (tries int, err error) {
	const most = 100 // each works with a chance of about four in nine
	for ; ; tries++ {
		_, err := h.Result(ctx)
		var ended *workflow.RunError
		if !errors.As(err, &ended) {
			return tries, fmt.Errorf("the order came to %w, want it failed", err)
		}
		order, err := history.Read(ctx, ops.Backend(), h.Ref())
		if err != nil {
			return tries, err
		}
		if order.Status != journal.RunFailed {
			return tries, fmt.Errorf("the order is %s, want it failed: %w", order.Status, ended)
		}
		for _, l := range order.Children {
			if l.Record != "refund#0" {
				continue
			}
			back, err := history.Read(ctx, ops.Backend(), workflow.RunRef{ID: l.Run})
			if err != nil {
				return tries, err
			}
			if back.Status == journal.RunDone {
				return tries, nil
			}
		}
		if tries == most {
			return tries, fmt.Errorf("asked for %d times: %w", tries, ended)
		}
		if err := ops.Reset(ctx, h.Ref(), journal.ResetRequest{From: "refund#0"}); err != nil {
			return tries, fmt.Errorf("asked for again: %w", err)
		}
	}
}

// operate does one thing an operator may do to a run of the order. after says
// that the refund had been called before it was asked, and that it would bring
// back what the refund speaks for.
func operate(ctx context.Context, ops *engine.Engine, id workflow.RunID, r *rand.Rand) (what string, after bool, err error) {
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
	switch n := r.IntN(14); {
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
		if !called && r.IntN(12) != 0 { // or the order never comes to its refund
			return "", false, nil
		}
		return "order-reset of " + string(id), called, reset(order, pick(journal.FromStart, "charge#0", "packers#0"))
	case n < 12:
		return "order-again of " + string(id), false, reset(order, "refund#0")
	case n < 13:
		p, ok := child(order, "packers#0")
		if !ok {
			return "", false, nil
		}
		k, ok := child(p, "parcels#0")
		if !ok || r.IntN(4) != 0 { // it is over then, and no reset of it says anything more
			return "", false, nil
		}
		return "parcel-cancel of " + string(k.Run), false, ops.Cancel(ctx, workflow.RunRef{ID: k.Run})
	default:
		// One cancelled before it did anything gave nothing back, and the order may
		// be reset over it: then after says nothing.
		b, ok := child(order, "refund#0")
		if !ok || b.Attempt == 1 && len(b.Records) == 0 {
			return "", false, nil
		}
		return "refund-cancel of " + string(b.Run), false, ops.Cancel(ctx, workflow.RunRef{ID: b.Run})
	}
}
