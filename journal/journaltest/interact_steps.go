package journaltest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

// undoing is the kind of call that undoes an effect.
type undoing int

const (
	byDo undoing = iota
	byCall
	byRun
)

// made is an effect a pass may have to undo.
type made struct {
	call workflow.CallRef
	owed string // what a refund of it asks for
	how  undoing
	step string
}

// bankRun is one pass of a bank's flow: what its steps leave for each other.
type bankRun struct {
	b     *bank
	kids  bankFlows
	st    interactState
	price string
	made  []made
}

// flow is a program as a flow's body.
func (b *bank) flow(p program) func(workflow.Ctx, interactState) (interactState, error) {
	self := workflow.Ref[interactState, interactState]("interact")
	kids := b.flows()
	return func(ctx workflow.Ctx, st interactState) (interactState, error) {
		run := &bankRun{b: b, kids: kids, st: st, price: "0"}
		for _, x := range p.steps {
			item := fmt.Sprintf("%s %s round %d price %s", x.kind, x.id, run.st.Round, run.price) // the kind: another program may give this id to another request
			failed, err := bankSteps[x.kind](run, ctx, x, item)
			if err != nil {
				return run.st, err
			}
			if failed != nil {
				return run.st, run.undo(ctx, failed)
			}
		}
		if run.st.Round+1 < p.rounds {
			run.st.Round++
			return run.st, self.ContinueAsNew(ctx, run.st)
		}
		return run.st, nil
	}
}

// keep notes the effect of the call just made, for undo.
func (run *bankRun) keep(ctx workflow.Ctx, x step, owed string, how undoing) {
	ref, _ := workflow.LastCall(ctx)
	run.made = append(run.made, made{ref, owed, how, x.id})
}

// undo gives back what the run made, newest first. A refund that fails ends it.
func (run *bankRun) undo(ctx workflow.Ctx, cause error) error {
	for _, m := range slices.Backward(run.made) {
		back := workflow.Compensating(ctx, m.call)
		var err error
		switch m.how {
		case byCall:
			_, err = workflow.Call(back, "unbook", run.kids.unbook, m.owed)
		case byRun:
			_, err = inRun(back, "unrun-"+m.step, run.b.refund(), m.owed)
		default:
			_, err = workflow.Do(back, "undo", run.b.refund(), m.owed, run.b.refunds())
		}
		if err != nil {
			return errors.Join(cause, err)
		}
	}
	return cause
}

// stepFunc makes the calls of one step. With failed the run undoes everything it
// made; with err it ends as it stands.
type stepFunc func(run *bankRun, ctx workflow.Ctx, x step, item string) (failed, err error)

// bankSteps are the kinds of step a program is made of.
var bankSteps = map[string]stepFunc{
	"price":     (*bankRun).readPrice,
	"charge":    (*bankRun).charge,
	"booked":    (*bankRun).book,
	"chit":      (*bankRun).chit,
	"hold":      (*bankRun).hold,
	"call":      (*bankRun).callChild,
	"deep":      (*bankRun).callDeep,
	"wide":      (*bankRun).callWide,
	"again":     (*bankRun).callAgain,
	"cards":     (*bankRun).callCards,
	"swap":      (*bankRun).swap,
	"job":       (*bankRun).callJob,
	"other":     (*bankRun).payAnotherWay,
	"unsure":    (*bankRun).payUnsurely,
	"renew":     (*bankRun).callRenewal,
	"shelf":     (*bankRun).payFromShelf,
	"branches":  (*bankRun).chargeInBranches,
	"payouts":   (*bankRun).spawnPayouts,
	"spawn":     (*bankRun).spawnAndWait,
	"impatient": (*bankRun).spawnImpatiently,
	"hurry":     (*bankRun).callInAHurry,
	"stoppable": (*bankRun).spawnStoppable,
	"wait":      (*bankRun).takeNumber,
}

// readPrice reads the price of the day, which later steps name.
func (run *bankRun) readPrice(ctx workflow.Ctx, x step, _ string) (failed, err error) {
	b := run.b
	price, err := workflow.Run(ctx, x.id, func(context.Context) (string, error) {
		b.mu.Lock()
		defer b.mu.Unlock()
		return fmt.Sprint(b.price), nil
	}, workflow.ReadOnly())
	if err == nil {
		run.price = price
	}
	return nil, err
}

// chargeAs makes a charge under id, and notes how it is undone.
func (run *bankRun) chargeAs(ctx workflow.Ctx, id string, x step, item string, how undoing) error {
	effect, err := run.b.pay(ctx, id, item)
	if err == nil {
		run.keep(ctx, x, run.b.owed("charge", item, effect), how)
	}
	return err
}

// charge is a charge that a Do undoes.
func (run *bankRun) charge(ctx workflow.Ctx, x step, item string) (failed, err error) {
	return run.chargeAs(ctx, "charge", x, item, byDo), nil
}

// book is a charge that a child flow undoes.
func (run *bankRun) book(ctx workflow.Ctx, x step, item string) (failed, err error) {
	return run.chargeAs(ctx, "book", x, item, byCall), nil
}

// chit is a charge that a Run undoes.
func (run *bankRun) chit(ctx workflow.Ctx, x step, item string) (failed, err error) {
	return run.chargeAs(ctx, "chit", x, item, byRun), nil
}

// hold is a charge made in a Run.
func (run *bankRun) hold(ctx workflow.Ctx, x step, item string) (failed, err error) {
	effect, failed := inRun(ctx, "hold-"+x.id, run.b.hold(), item)
	if failed == nil {
		run.keep(ctx, x, run.b.owed("hold", item, effect), byDo)
	}
	return failed, nil
}

// callAs calls a child under id, and notes how what it made is undone.
func (run *bankRun) callAs(ctx workflow.Ctx, id string, child workflow.Flow[string, string], x step, item string, how undoing) error {
	out, err := workflow.Call(ctx, id, child, item)
	run.b.believe(err, item, true)
	if err == nil {
		run.keep(ctx, step{x.kind, id}, out, how)
	}
	return err
}

func (run *bankRun) callChild(ctx workflow.Ctx, x step, item string) (failed, err error) {
	return run.callAs(ctx, "call", run.kids.child, x, item, byDo), nil
}

func (run *bankRun) callDeep(ctx workflow.Ctx, x step, item string) (failed, err error) {
	how := byDo
	if x.id > "s3" {
		how = byCall
	}
	return run.callAs(ctx, "deep", run.kids.deep, x, item, how), nil
}

func (run *bankRun) callWide(ctx workflow.Ctx, x step, item string) (failed, err error) {
	return run.callAs(ctx, "wide", run.kids.wide, x, item, byDo), nil
}

func (run *bankRun) callAgain(ctx workflow.Ctx, x step, item string) (failed, err error) {
	return run.callAs(ctx, "again", run.kids.again, x, item, byDo), nil
}

func (run *bankRun) callRenewal(ctx workflow.Ctx, x step, item string) (failed, err error) {
	return run.callAs(ctx, "renew", run.kids.renew, x, item, byDo), nil
}

func (run *bankRun) callCards(ctx workflow.Ctx, x step, item string) (failed, err error) {
	return run.callAs(ctx, "cards", run.kids.cards, x, item, byDo), nil
}

func (run *bankRun) callJob(ctx workflow.Ctx, x step, item string) (failed, err error) {
	return run.callAs(ctx, "job", run.kids.job, x, item, byDo), nil
}

// payAnotherWay calls a child that charges and may be refused after it. When the child
// says that nothing is left of it, the customer pays at the counter; when only its last
// call was refused, the money goes back first; else the run fails.
func (run *bankRun) payAnotherWay(ctx workflow.Ctx, x step, item string) (failed, err error) {
	b, parcel := run.b, item+" parcel"
	failed = run.callAs(ctx, "parcel", run.kids.parcel, x, parcel, byDo)
	paid, _ := workflow.LastCall(ctx)
	ways := &b.otherWay
	switch {
	case failed == nil:
		return nil, nil
	case workflow.IsPermanent(failed):
	case errors.Is(failed, errNoCourier):
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "parcel-back", b.refund(), orderPrefix+"charge "+parcel+" card", b.refunds()); err != nil {
			return nil, err
		}
		b.isBack(parcel)
		ways = &b.backFirst
	default:
		return failed, nil
	}
	b.mu.Lock()
	*ways++
	b.mu.Unlock()
	return run.chargeAs(ctx, "counter", x, item+" counter", byDo), nil
}

// payFromShelf calls a child that charges, and when the child failed gives back what of the
// things that its error names stands, and nothing else: an attempt before a reset paid with that
// card, or this one, and the child may have given back the other card itself. The error says only
// that they may stand, so the flow asks the bank first. The slip
// after it may be lost with nothing given back, so that a reset goes back to the child.
func (run *bankRun) payFromShelf(ctx workflow.Ctx, x step, item string) (failed, err error) {
	b := run.b
	failed = run.callAs(ctx, "shelf", run.kids.shelf, x, item, byDo)
	if failed == nil {
		return nil, b.look(ctx, "shelf-slip", errors.New("the slip is lost"))
	}
	call, _ := workflow.LastCall(ctx)
	cards, err := workflow.Run(ctx, "shelf-ask", func(context.Context) ([]string, error) {
		return b.charged(cardsLeft(failed.Error(), item)), nil
	}, workflow.ReadOnly())
	if err != nil || len(cards) == 0 {
		return failed, err
	}
	orders := orderPrefix + "charge " + strings.Join(cards, ordersAnd+"charge ")
	if _, err := workflow.Do(workflow.Compensating(ctx, call), "shelf-back", b.refund(), orders, b.refunds()); err != nil {
		return nil, err
	}
	for _, card := range cards {
		b.isBack(card)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.olderBack++
	return failed, nil
}

// cardsLeft are the charges of a shelfFlow for the item that its error names.
func cardsLeft(text, item string) (out []string) {
	_, left, _ := strings.Cut(text, "may still stand: ")
	for name := range strings.SplitSeq(left, ", ") {
		switch {
		case strings.HasPrefix(name, "card#0"):
			out = append(out, item+" card A")
		case strings.HasPrefix(name, "other-card#0"):
			out = append(out, item+" card B")
		}
	}
	return out
}

// payUnsurely makes a charge and gives it back when nobody can say whether it was made:
// its reply was lost, or it was refused and an earlier attempt had made it. The slip
// after it may be lost with nothing given back, so that a reset asks for the charge again.
func (run *bankRun) payUnsurely(ctx workflow.Ctx, x step, item string) (failed, err error) {
	b := run.b
	effect, failed := b.pay(ctx, "unsure", item)
	switch {
	case failed == nil:
		run.keep(ctx, x, b.owed("charge", item, effect), byDo)
		return nil, b.slip(ctx)
	case workflow.IsPermanent(failed):
		return failed, nil
	}
	call, _ := workflow.LastCall(ctx)
	if _, err := workflow.Do(workflow.Compensating(ctx, call), "unsure-back", b.refund(), orderPrefix+"charge "+item, b.refunds()); err != nil {
		return nil, err
	}
	b.isBack(item)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.mayBe++
	if strings.Contains(failed.Error(), "but an earlier attempt") {
		b.refused++
	}
	return failed, nil
}

// slip is a step after a charge that only looks, and fails for good now and then.
func (b *bank) slip(ctx workflow.Ctx) error {
	_, err := workflow.Run(ctx, "slip-seen", func(context.Context) (bool, error) {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.chaos && b.unclear.IntN(3) == 0 {
			return false, workflow.Permanent(errors.New("the slip is lost"))
		}
		return true, nil
	}, workflow.ReadOnly())
	return err
}

// swap gives a charge back, calls a child that does the same and ends done, and
// prints a slip, which may fail with nothing undone: only a reset with KeepDone
// goes back to the child then.
func (run *bankRun) swap(ctx workflow.Ctx, _ step, item string) (failed, err error) {
	b := run.b
	id, failed := b.pay(ctx, "old", item+" old")
	if failed != nil {
		return failed, nil
	}
	ref, _ := workflow.LastCall(ctx)
	if _, err := workflow.Do(workflow.Compensating(ctx, ref), "old-back", b.refund(), b.owed("charge", item+" old", id), b.refunds()); err != nil {
		return nil, err
	}
	if _, failed := workflow.Call(ctx, "swap", run.kids.swap, item); failed != nil {
		return failed, nil
	}
	return nil, b.print(ctx, "slip")
}

// chargeInBranches makes two charges beside each other, which nothing undoes.
func (run *bankRun) chargeInBranches(ctx workflow.Ctx, x step, item string) (failed, err error) {
	var fs []*workflow.Future[string]
	for _, n := range []string{"a", "b"} {
		fs = append(fs, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return run.b.pay(ctx, x.id+n, item+n)
		}))
	}
	for _, f := range fs {
		if _, failed := f.Get(ctx); failed != nil {
			return failed, nil
		}
	}
	return nil, nil
}

// spawnPayouts starts children that must all be done.
func (run *bankRun) spawnPayouts(ctx workflow.Ctx, _ step, item string) (failed, err error) {
	g, err := workflow.Spawn(ctx, "payouts", run.kids.child, []string{item + " one", item + " two", item + " three"})
	if err != nil {
		return nil, err
	}
	r, err := workflow.Wait(ctx, "paid", g.Done())
	if err == nil && r.Failed+r.Cancelled > 0 {
		failed = fmt.Errorf("%d payouts failed", r.Failed+r.Cancelled)
	}
	return failed, err
}

// spawnAndWait starts children, and goes on however they end.
func (run *bankRun) spawnAndWait(ctx workflow.Ctx, _ step, item string) (failed, err error) {
	g, err := workflow.Spawn(ctx, "spawn", run.kids.child, []string{item + " one", item + " two waits"})
	if err != nil {
		return nil, err
	}
	_, err = workflow.Wait(ctx, "spawned", g.Done())
	return nil, err
}

// spawnImpatiently waits a second for its children: the run may end done while
// the group is still open.
func (run *bankRun) spawnImpatiently(ctx workflow.Ctx, _ step, item string) (failed, err error) {
	g, err := workflow.Spawn(ctx, "impatient", run.kids.child, []string{item + " one", item + " two waits"})
	if err != nil {
		return nil, err
	}
	if _, err = workflow.Wait(ctx, "patience", g.Done(), workflow.Timeout(time.Second)); errors.Is(err, workflow.ErrTimeout) {
		return nil, nil
	}
	return nil, err
}

// callInAHurry is a hard stop: the child tidies nothing up.
func (run *bankRun) callInAHurry(ctx workflow.Ctx, _ step, item string) (failed, err error) {
	_, failed = workflow.Call(ctx, "hurry", run.kids.child, item+" waits", workflow.Timeout(time.Minute))
	if errors.Is(failed, workflow.ErrTimeout) {
		return nil, nil
	}
	return failed, nil
}

// spawnStoppable passes a stop on to its child, and waits for the child's end.
func (run *bankRun) spawnStoppable(ctx workflow.Ctx, _ step, item string) (failed, err error) {
	g, err := workflow.Spawn(ctx, "stoppable", run.kids.stoppable, []string{item})
	if err != nil {
		return nil, err
	}
	r, err := workflow.Select(ctx, "seated-or-stop",
		workflow.On(g.Done(), func(_ workflow.Ctx, r workflow.GroupResult[string]) (workflow.GroupResult[string], error) {
			return r, nil
		}),
		workflow.On(halt, func(ctx workflow.Ctx, _ string) (workflow.GroupResult[string], error) {
			if _, err := workflow.Do(ctx, "forward", forward{run.b}, g.Child(0).Key); err != nil {
				return workflow.GroupResult[string]{}, err
			}
			return workflow.Wait(ctx, "tidied", g.Done())
		}))
	if err == nil && r.Failed+r.Cancelled > 0 {
		failed = errors.New("the seat failed")
	}
	return failed, err
}

// takeNumber waits for the next number.
func (run *bankRun) takeNumber(ctx workflow.Ctx, _ step, _ string) (failed, err error) {
	n, err := workflow.Wait(ctx, "number", numbers)
	if err == nil {
		run.st.Seen = append(slices.Clone(run.st.Seen), n)
	}
	return nil, err
}
