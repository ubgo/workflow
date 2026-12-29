package workflowtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
)

// bank is a payment provider that fails in every way one can.
type bank struct {
	mu      sync.Mutex
	r       *rand.Rand
	chaos   bool
	price   int
	answers map[string]string // by key
	asked   map[string]string // the request a key named first
	effects map[string]string // effect id: its request
	undone  map[string]bool
	extra   map[string]int // requests an operator gave a new key while their effect stood
	said    int            // times it answered that a refund was made already
	flaky   bool           // it is worse than chaos: one call in three gets nothing done, and the printer is out of paper for the first card
	hasty   bool           // refunds are tried once
	byOrder int            // refunds that named the order
	outside outside        // what was paid another way
	broken  string
	stop    func(childKey, delivery string) error
}

func (b *bank) calm() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.chaos, b.outside.trouble = false, false
}

type bankAction struct {
	b    *bank
	name string
}

func (b *bank) charge() bankAction { return bankAction{b, "charge"} }
func (b *bank) refund() bankAction { return bankAction{b, "refund"} }

// hold is a charge made in a Run, which has a new key in every attempt.
func (b *bank) hold() bankAction { return bankAction{b, "hold"} }

// inRun makes a provider's call in a Run.
func inRun(ctx workflow.Ctx, id string, a bankAction, in string) (string, error) {
	return workflow.Run(ctx, id, func(ctx context.Context) (string, error) { return a.Run(ctx, in) })
}

// print is a step that costs nothing and fails now and then.
func (b *bank) print(ctx workflow.Ctx, id string) error {
	_, err := workflow.Run(ctx, id, func(context.Context) (bool, error) {
		if b.unlucky() || id == "receipt-A" && b.outOfPaper() {
			return false, workflow.Permanent(errors.New("the printer is out of paper"))
		}
		return true, nil
	})
	return err
}

// unlucky is a body that fails between its calls, now and then.
func (b *bank) unlucky() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.chaos && b.r.IntN(3) == 0 || b.inTrouble()
}

func (b *bank) outOfPaper() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.chaos && b.flaky
}

func (a bankAction) Name() string { return a.name }
func (a bankAction) Keyed() bool  { return true }

func (a bankAction) Run(ctx context.Context, in string) (string, error) {
	key, _ := workflow.CallKey(ctx)
	b, req := a.b, a.name+" "+in
	b.mu.Lock()
	defer b.mu.Unlock()
	if was, ok := b.asked[key]; ok && was != req {
		b.broken = fmt.Sprintf("key %s named %q and then %q", key, was, req)
	}
	b.asked[key] = req
	if ans, ok := b.answers[key]; ok {
		if ans == saidNo { // for good: only another key is another question
			return "", workflow.Permanent(errors.New(saidNo))
		}
		return ans, nil
	}
	if a.name == "refund" && b.chaos && b.undone[strings.Split(b.meant(in), "+")[0]] && b.r.IntN(2) == 0 { // another key for what is undone: a no that undid nothing, and says nothing about the first
		b.said++
		return "", workflow.Permanent(errors.New("refunded already"))
	}
	if a.name != "refund" && b.inTrouble() {
		b.answers[key] = saidNo
		return "", workflow.Permanent(errors.New(saidNo))
	}
	if b.chaos && b.flaky && b.r.IntN(3) == 0 {
		if a.name == "refund" {
			return "", errors.New("connection refused")
		}
		b.answers[key] = saidNo
		return "", workflow.Permanent(errors.New(saidNo))
	}
	luck := 0
	if b.chaos {
		luck = b.r.IntN(100)
		if a.name == "refund" { // where the rules about what nobody knows are
			luck = 50 + luck/2
		}
	}
	switch {
	case luck >= 92:
		b.answers[key] = saidNo
		return "", workflow.Permanent(errors.New(saidNo))
	case luck >= 84:
		return "", errors.New("connection refused")
	case luck >= 81:
		panic("a nil reply")
	case luck >= 80:
		return "", workflow.Snooze(time.Second)
	}
	id := fmt.Sprintf("e%d", len(b.effects)+len(b.undone)+1)
	if a.name == "refund" {
		byOrder := strings.HasPrefix(in, orderPrefix)
		if byOrder {
			b.byOrder++
		}
		in = b.meant(in)
		for _, e := range strings.Split(in, "+") {
			b.giveBack(e, byOrder)
		}
		id = "refunded " + in
	} else {
		b.effects[id] = req
	}
	b.answers[key] = id
	if luck >= 74 {
		return "", errors.New("the reply was lost")
	}
	return id, nil
}

const orderPrefix = "order "

// saidNo is the answer of a bank that will not: a key that got it gets it again.
const saidNo = "declined"

// owed is what a refund asks for: the effect by its id, or the order it was
// made for, which reads the same when that order is charged again.
func (b *bank) owed(name, order, id string) string {
	h := fnv.New32a()
	h.Write([]byte(order))
	if h.Sum32()%2 == 0 {
		return id
	}
	return orderPrefix + name + " " + order
}

// meant are the effects a refund's input stands for: an order's are those that
// stand now, or every one it had when none does (the bank is locked).
func (b *bank) meant(in string) string {
	order, ok := strings.CutPrefix(in, orderPrefix)
	if !ok { // each of these, or what was paid in its place
		ids := strings.Split(in, "+")
		for i, id := range ids {
			ids[i] = b.now(id)
		}
		return strings.Join(ids, "+")
	}
	var live, all []string
	for id, req := range b.effects {
		if req != order {
			continue
		}
		all = append(all, id)
		if !b.undone[id] {
			live = append(live, id)
		}
	}
	if len(live) == 0 {
		live = all
	}
	slices.Sort(live)
	return strings.Join(live, "+")
}

func (b *bank) wasUndone(id string) bool {
	id, _, _ = strings.Cut(id, "+") // a child's effects are undone together
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.gone(id)
}

// allow notes that an operator gave new keys to the requests made under keys
// that start so: each effect of theirs that stands may be made once more.
func (b *bank) allow(prefix string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for key, id := range b.answers {
		if req, ok := b.effects[id]; ok && strings.HasPrefix(key, prefix) && !b.gone(id) {
			b.extra[req]++
		}
	}
}

func (b *bank) policy() workflow.CallOption {
	return workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Second})
}

// refunds is how a refund is tried again: not at all in a hasty story, so that
// more of them end with nobody knowing.
func (b *bank) refunds() workflow.CallOption {
	if b.hasty {
		return workflow.Retry(workflow.RetryPolicy{Attempts: 1})
	}
	return b.policy()
}

// forward is the action that passes a stop on to a child.
type forward struct{ b *bank }

func (forward) Name() string { return "forward" }
func (forward) Keyed() bool  { return true }
func (a forward) Run(ctx context.Context, child string) (string, error) {
	key, _ := workflow.CallKey(ctx)
	return "sent", a.b.stop(child, key)
}

var (
	numbers = workflow.NewSignal[int]("n")
	halt    = workflow.NewSignal[string]("halt")
)

// bankFlows are the children a program starts.
type bankFlows struct {
	child, deep, wide, again, cards, stoppable, unbook workflow.Flow[string, string]
}

func (b *bank) flows() bankFlows {
	var f bankFlows
	// two effects, and a saga over the first
	f.child = workflow.Define("interact-child", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "child", b.charge(), in, b.policy())
		if err != nil {
			return out, err
		}
		call, _ := workflow.LastCall(ctx)
		ship, err := workflow.Do(ctx, "ship", b.charge(), in+" ship", b.policy())
		if err != nil {
			_, uerr := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), b.owed("charge", in, out), b.refunds())
			return "", errors.Join(err, uerr)
		}
		out += "+" + ship // whoever undoes this child undoes both
		if !strings.Contains(in, "waits") {
			return out, nil
		}
		_, err = workflow.Wait(ctx, "w", numbers)
		return out, err
	}, workflow.Accepts(numbers))
	// a child of its own, and a saga over it
	f.deep = workflow.Define("interact-deep", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Call(ctx, "inner", f.child, in+" inner")
		if err != nil {
			return out, err
		}
		call, _ := workflow.LastCall(ctx)
		last, err := workflow.Do(ctx, "last", b.charge(), in+" last", b.policy())
		if err != nil {
			_, uerr := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), out, b.refunds())
			return "", errors.Join(err, uerr)
		}
		return out + "+" + last, nil
	})
	// children of its own, all or nothing
	f.wide = workflow.Define("interact-wide", func(ctx workflow.Ctx, in string) (string, error) {
		g, err := workflow.Spawn(ctx, "each", f.child, []string{in + " one", in + " two"})
		if err != nil {
			return "", err
		}
		r, err := workflow.Wait(ctx, "all", g.Done())
		if err != nil {
			return "", err
		}
		if r.Failed+r.Cancelled > 0 {
			return "", fmt.Errorf("%d of a child's children failed", r.Failed+r.Cancelled)
		}
		return r.Children[0].Out + "+" + r.Children[1].Out, nil
	})
	// two generations, each with a saga over what it made. The first goes on
	// whatever became of its refund; the second carries what the first kept.
	self := workflow.Ref[string, string]("interact-again")
	f.again = workflow.Define("interact-again", func(ctx workflow.Ctx, in string) (string, error) {
		in, before, second := strings.Cut(in, "|")
		order := in + " first"
		if second { // another start of this generation is another request
			order = in + " after " + before
		}
		out, err := workflow.Do(ctx, "part", b.charge(), order, b.policy())
		if err != nil {
			return "", err
		}
		call, _ := workflow.LastCall(ctx)
		if err := b.print(ctx, "label"); err != nil {
			_, uerr := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), b.owed("charge", order, out), b.refunds())
			if second {
				return "", errors.Join(err, uerr)
			}
			if uerr == nil {
				out = ""
			} // else it may stand, and whoever undoes this child undoes it too
		}
		if !second {
			return "", self.ContinueAsNew(ctx, in+"|"+out)
		}
		return strings.TrimPrefix(before+"+"+out, "+"), nil
	})
	// a second card when the first one's receipt fails: it gives back what it
	// took, and ends done
	f.cards = workflow.Define("interact-cards", func(ctx workflow.Ctx, in string) (string, error) {
		for _, card := range []string{"A", "B"} {
			out, err := workflow.Do(ctx, "card", b.charge(), in+" card "+card, b.policy())
			if err != nil {
				return "", err
			}
			call, _ := workflow.LastCall(ctx)
			if err := b.print(ctx, "receipt-"+card); err == nil {
				return out, nil
			}
			if _, err := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), b.owed("charge", in+" card "+card, out), b.refunds()); err != nil {
				return "", err
			}
		}
		return "", errors.New("both cards failed")
	})
	// waits, and tidies up when it is asked to stop
	f.stoppable = workflow.Define("interact-stoppable", func(ctx workflow.Ctx, in string) (string, error) {
		out, err := workflow.Do(ctx, "seat", b.charge(), in, b.policy())
		if err != nil {
			return "", err
		}
		call, _ := workflow.LastCall(ctx)
		return workflow.Select(ctx, "paid-or-stop",
			workflow.On(numbers, func(workflow.Ctx, int) (string, error) { return out, nil }),
			workflow.On(halt, func(ctx workflow.Ctx, why string) (string, error) {
				_, err := workflow.Do(workflow.Compensating(ctx, call), "release", b.refund(), b.owed("charge", in, out), b.refunds())
				return "stopped: " + why, err
			}))
	}, workflow.Accepts(numbers, halt))
	// a compensation that is itself a child, with work after the refund: in the
	// same generation, or in one that fails on its own
	rest := workflow.Ref[string, string]("interact-unbook")
	f.unbook = workflow.Define("interact-unbook", func(ctx workflow.Ctx, in string) (string, error) {
		in, _, second := strings.Cut(in, "|")
		if second {
			if b.unlucky() {
				return "", workflow.Permanent(errors.New("no such mailbox"))
			}
			return workflow.Do(ctx, "mail", b.charge(), in+" mail", b.policy())
		}
		// the mail names what was given back: the refund of another charge of the
		// same order has a mail of its own
		out, err := workflow.Do(ctx, "undo", b.refund(), in, b.refunds())
		switch {
		case err != nil || len(in)%3 == 0:
			return out, err
		case len(in)%3 == 1:
			return workflow.Do(ctx, "mail", b.charge(), out+" mail", b.policy())
		}
		return "", rest.ContinueAsNew(ctx, out+"|mail")
	})
	return f
}

// undoing is the kind of call that undoes an effect.
type undoing int

const (
	byDo undoing = iota
	byCall
	byRun
)

// flow is a program as a flow's body.
func (b *bank) flow(p program) func(workflow.Ctx, interactState) (interactState, error) {
	self := workflow.Ref[interactState, interactState]("interact")
	kids := b.flows()
	return func(ctx workflow.Ctx, st interactState) (interactState, error) {
		type made struct {
			call workflow.CallRef
			owed string // what a refund of it asks for
			how  undoing
			step string
		}
		var all []made
		undo := func(cause error) (interactState, error) {
			for _, m := range slices.Backward(all) {
				back := workflow.Compensating(ctx, m.call)
				var err error
				switch m.how {
				case byCall:
					_, err = workflow.Call(back, "unbook", kids.unbook, m.owed)
				case byRun:
					_, err = inRun(back, "unrun-"+m.step, b.refund(), m.owed)
				default:
					_, err = workflow.Do(back, "undo", b.refund(), m.owed, b.refunds())
				}
				if err != nil {
					return st, errors.Join(cause, err)
				}
			}
			return st, cause
		}
		call := func(id string, child workflow.Flow[string, string], item string, how undoing) error {
			out, err := workflow.Call(ctx, id, child, item)
			if err == nil {
				ref, _ := workflow.LastCall(ctx)
				all = append(all, made{ref, out, how, id})
			}
			return err
		}
		price := "0"
		for _, x := range p.steps {
			item := fmt.Sprintf("%s %s round %d price %s", x.kind, x.id, st.Round, price) // the kind: another program may give this id to another request
			var failed error                                                              // what the saga undoes everything for
			switch x.kind {
			case "price":
				v, err := workflow.Run(ctx, x.id, func(context.Context) (string, error) {
					b.mu.Lock()
					defer b.mu.Unlock()
					return fmt.Sprint(b.price), nil
				}, workflow.ReadOnly())
				if err != nil {
					return st, err
				}
				price = v
			case "charge":
				id, err := workflow.Do(ctx, "charge", b.charge(), item, b.policy())
				if err == nil {
					ref, _ := workflow.LastCall(ctx)
					all = append(all, made{ref, b.owed("charge", item, id), byDo, x.id})
				}
				failed = err
			case "booked": // a charge that a child flow undoes
				id, err := workflow.Do(ctx, "book", b.charge(), item, b.policy())
				if err == nil {
					ref, _ := workflow.LastCall(ctx)
					all = append(all, made{ref, b.owed("charge", item, id), byCall, x.id})
				}
				failed = err
			case "chit": // a charge that a Run undoes
				id, err := workflow.Do(ctx, "chit", b.charge(), item, b.policy())
				if err == nil {
					ref, _ := workflow.LastCall(ctx)
					all = append(all, made{ref, b.owed("charge", item, id), byRun, x.id})
				}
				failed = err
			case "hold": // a charge made in a Run
				id, err := inRun(ctx, "hold-"+x.id, b.hold(), item)
				if err == nil {
					ref, _ := workflow.LastCall(ctx)
					all = append(all, made{ref, b.owed("hold", item, id), byDo, x.id})
				}
				failed = err
			case "call":
				failed = call("call", kids.child, item, byDo)
			case "deep":
				how := byDo
				if x.id > "s3" {
					how = byCall
				}
				failed = call("deep", kids.deep, item, how)
			case "wide":
				failed = call("wide", kids.wide, item, byDo)
			case "again":
				failed = call("again", kids.again, item, byDo)
			case "cards":
				failed = call("cards", kids.cards, item, byDo)
			case "branches":
				var fs []*workflow.Future[string]
				for _, n := range []string{"a", "b"} {
					fs = append(fs, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
						return workflow.Do(ctx, x.id+n, b.charge(), item+n, b.policy())
					}))
				}
				for _, f := range fs {
					if _, err := f.Get(ctx); err != nil {
						return undo(err)
					}
				}
			case "payouts": // every child must be done
				g, err := workflow.Spawn(ctx, "payouts", kids.child, []string{item + " one", item + " two", item + " three"})
				if err != nil {
					return st, err
				}
				r, err := workflow.Wait(ctx, "paid", g.Done())
				if err != nil {
					return st, err
				}
				if r.Failed+r.Cancelled > 0 {
					failed = fmt.Errorf("%d payouts failed", r.Failed+r.Cancelled)
				}
			case "spawn":
				g, err := workflow.Spawn(ctx, "spawn", kids.child, []string{item + " one", item + " two waits"})
				if err != nil {
					return st, err
				}
				if _, err := workflow.Wait(ctx, "spawned", g.Done()); err != nil {
					return st, err
				}
			case "impatient": // it may end done while its group is still open
				g, err := workflow.Spawn(ctx, "impatient", kids.child, []string{item + " one", item + " two waits"})
				if err != nil {
					return st, err
				}
				if _, err := workflow.Wait(ctx, "patience", g.Done(), workflow.Timeout(time.Second)); err != nil && !errors.Is(err, workflow.ErrTimeout) {
					return st, err
				}
			case "hurry": // a hard stop: the child tidies nothing up
				_, err := workflow.Call(ctx, "hurry", kids.child, item+" waits", workflow.Timeout(time.Minute))
				if err != nil && !errors.Is(err, workflow.ErrTimeout) {
					failed = err
				}
			case "stoppable": // the stop is passed on, and its end waited for
				g, err := workflow.Spawn(ctx, "stoppable", kids.stoppable, []string{item})
				if err != nil {
					return st, err
				}
				r, err := workflow.Select(ctx, "seated-or-stop",
					workflow.On(g.Done(), func(_ workflow.Ctx, r workflow.GroupResult[string]) (workflow.GroupResult[string], error) {
						return r, nil
					}),
					workflow.On(halt, func(ctx workflow.Ctx, _ string) (workflow.GroupResult[string], error) {
						if _, err := workflow.Do(ctx, "forward", forward{b}, g.Child(0).Key); err != nil {
							return workflow.GroupResult[string]{}, err
						}
						return workflow.Wait(ctx, "tidied", g.Done())
					}))
				if err != nil {
					return st, err
				}
				if r.Failed+r.Cancelled > 0 {
					failed = errors.New("the seat failed")
				}
			case "wait":
				n, err := workflow.Wait(ctx, "number", numbers)
				if err != nil {
					return st, err
				}
				st.Seen = append(slices.Clone(st.Seen), n)
			}
			if failed != nil {
				return undo(failed)
			}
		}
		if st.Round+1 < p.rounds {
			st.Round++
			return st, self.ContinueAsNew(ctx, st)
		}
		return st, nil
	}
}

// errKeyService is an outage that passes.
var errKeyService error = outage{}

type outage struct{}

func (outage) Error() string   { return "the key service does not answer" }
func (outage) Temporary() bool { return true }

// vault is an encrypting codec whose key service comes and goes, and whose keys
// rotate.
type vault struct {
	mu    sync.Mutex
	r     *rand.Rand
	chaos bool
	codec workflow.Codec // the one that never fails
	keys  codec.Keys
	made  int
}

func newVault(r *rand.Rand) *vault {
	v := &vault{r: r, chaos: true}
	v.keys = codec.Keys{Seal: []codec.Key{v.key("s")}, Hash: []codec.Key{v.key("h")}}
	v.build()
	return v
}

// key makes up a key: its bytes say so.
func (v *vault) key(kind string) codec.Key {
	v.made++
	return codec.Key{ID: fmt.Sprintf("%s%d", kind, v.made), Secret: bytes.Repeat([]byte{byte(v.made)}, 32)}
}

func (v *vault) build() {
	c, err := codec.Encrypted(codec.JSON(), v.keys)
	if err != nil {
		panic(err)
	}
	v.codec = c
}

func (v *vault) rotate(seal bool) string {
	list := &v.keys.Hash
	kind := "h"
	if seal {
		list, kind = &v.keys.Seal, "s"
	}
	k := v.key(kind)
	*list = append([]codec.Key{k}, *list...)
	v.build()
	return k.ID
}

// foreign gives the vault keys nobody else has.
func (v *vault) foreign() {
	v.chaos, v.made = false, 100
	v.keys = codec.Keys{Seal: []codec.Key{v.key("x")}, Hash: []codec.Key{v.key("y")}}
	v.build()
}

func (v *vault) calm() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.chaos = false
}

func (v *vault) down() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.chaos && v.r.IntN(150) == 0
}

func (v *vault) Name() string { return v.codec.Name() }

func (v *vault) Marshal(ctx context.Context, i workflow.CodecInfo, x any) ([]byte, error) {
	if v.down() {
		return nil, errKeyService
	}
	return v.codec.Marshal(ctx, i, x)
}

func (v *vault) Unmarshal(ctx context.Context, i workflow.CodecInfo, b []byte, x any) error {
	if v.down() {
		return errKeyService
	}
	return v.codec.Unmarshal(ctx, i, b, x)
}

func (v *vault) KeyHashID() string { return v.codec.(workflow.KeyHasher).KeyHashID() }

func (v *vault) KeyHash(ctx context.Context, id string, b []byte) ([]byte, error) {
	if v.down() {
		return nil, errKeyService
	}
	return v.codec.(workflow.KeyHasher).KeyHash(ctx, id, b)
}
