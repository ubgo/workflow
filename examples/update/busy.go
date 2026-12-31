package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
	"github.com/ubgo/workflow/update"
)

// Month is the fee of one month.
type Month struct {
	Member string `json:"member"`
	Month  string `json:"month"`
	Euros  int    `json:"euros"`
}

// bank is the provider: it does the work of one key once.
type bank struct {
	mu    sync.Mutex
	w     io.Writer
	down  bool
	asked chan struct{} // closed when a charge met the closed bank
	seen  map[string]string
}

func (b *bank) request(key, what, answer string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.down {
		if b.asked != nil {
			fmt.Fprintln(b.w, "bank: closed")
			close(b.asked)
			b.asked = nil
		}
		return "", errors.New("the bank is closed")
	}
	if old, ok := b.seen[key]; ok {
		fmt.Fprintln(b.w, "bank: did that already:", what)
		return old, nil
	}
	b.seen[key] = answer
	fmt.Fprintln(b.w, "bank:", what)
	return answer, nil
}

func (b *bank) open() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.down = false
}

// chargeFee takes the fee of a month.
type chargeFee struct{ *bank }

func (chargeFee) Name() string { return "gym.charge" }
func (chargeFee) Keyed() bool  { return true }

func (a chargeFee) Run(ctx context.Context, m Month) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("gym.charge: called outside a flow, so there is no key")
	}
	return a.request(key, fmt.Sprintf("took %d EUR from %s for %s", m.Euros, m.Member, m.Month), "ch_1")
}

func (chargeFee) CanUndo() bool { return true }

// Undo gives a charge back as the flow does, so both are one request.
func (a chargeFee) Undo(ctx context.Context, _ Month, charge string) error {
	_, err := refundFee(a).Run(ctx, charge)
	return err
}

// snippet:busy
// refundFee gives a charge back. Its key is made from the charge.
type refundFee struct{ *bank }

func (refundFee) Name() string { return "gym.refund" }
func (refundFee) Keyed() bool  { return true } // a repeat is safe: the bank knows the key below

func (a refundFee) Run(_ context.Context, charge string) (string, error) {
	return a.request("refund-"+charge, "gave "+charge+" back", "re_1")
}

var (
	Change = workflow.NewSignal[update.Request[string]]("change-plan")
	Leave  = workflow.NewSignal[string]("leave")
)

func gym(b *bank) (member, month workflow.Flow[Month, string]) {
	patient := workflow.RetryPolicy{Until: 24 * time.Hour, Initial: 20 * time.Millisecond, Max: time.Minute}
	month = workflow.Define("gym.month", func(ctx workflow.Ctx, m Month) (string, error) {
		return workflow.Do(ctx, "charge", chargeFee{b}, m)
	}, workflow.Retry(patient))

	member = workflow.Define("gym.member", func(ctx workflow.Ctx, m Month) (string, error) {
		fee, err := workflow.Spawn(ctx, "month", month, []Month{m})
		if err != nil {
			return "", err
		}
		plan, charge := "basic", ""
		for charge == "" {
			_, err := workflow.Select(ctx, "next",
				workflow.On(Change, func(ctx workflow.Ctx, r update.Request[string]) (string, error) {
					was := plan
					plan = r.Body
					return update.Reply(ctx, r, func(_ context.Context, to string) (string, error) {
						return was + " is now " + to, nil
					})
				}),
				workflow.On(fee.Done(), func(_ workflow.Ctx, g workflow.GroupResult[string]) (string, error) {
					one := g.Children[0]
					if one.Status != workflow.StatusDone {
						return "", fmt.Errorf("the charge failed, and it may have been made: %s", one.Err)
					}
					charge = one.Out
					return charge, nil
				}),
			)
			if err != nil {
				return "", err
			}
		}
		if _, err := workflow.Wait(ctx, "leave", Leave); err != nil {
			return "", err
		}
		_, err = workflow.Do(ctx, "refund", refundFee{b}, charge, workflow.Retry(patient))
		return "left with the plan " + plan, err
	}, workflow.Accepts(Change, Leave))
	return member, month
}

// snippet:end

// busy changes a plan while the bank is closed, and gives the fee back twice.
func busy(ctx context.Context, w io.Writer) error {
	asked := make(chan struct{})
	b := &bank{w: w, down: true, asked: asked, seen: map[string]string{}}
	member, month := gym(b)
	be := memory.New()
	eng := engine.New(be)
	worker := eng.Worker()
	if err := worker.Register(member, month); err != nil {
		return err
	}
	ctx, stop := context.WithCancelCause(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); stop(worker.Start(ctx)) }()
	defer func() { stop(nil); <-ended }()

	bob, err := member.Start(ctx, eng, Month{Member: "bob", Month: "May", Euros: 30}, workflow.Key("gym-bob"))
	if err != nil {
		return err
	}
	select {
	case <-asked:
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	limit, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	plan, err := update.Ask[string, string](limit, history.Of(eng), bob.Ref(), Change, "gold")
	if err != nil {
		return err
	}
	fmt.Fprintln(w, "page:", plan)
	b.open()
	if err := workflow.Send(ctx, eng, bob.Ref(), Leave, "moves away"); err != nil {
		return err
	}
	out, err := bob.Result(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintln(w, "bob", out)

	// Somebody undoes the run too, and names only the refund: the bank pays nothing twice.
	charge, _ := undo.Undoable(chargeFee{b})
	_, err = undo.Run(ctx, be.Inline(), bob.Ref().ID, []undo.Action{charge}, undo.Skip("refund#0"))
	return err
}
