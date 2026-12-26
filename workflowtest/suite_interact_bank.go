package workflowtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
	broken  string
	stop    func(childKey, delivery string) error
}

func (b *bank) calm() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.chaos = false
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

// unlucky is a body that fails between its calls, now and then.
func (b *bank) unlucky() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.chaos && b.r.IntN(3) == 0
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
		return ans, nil
	}
	if a.name == "refund" && b.chaos && b.undone[strings.Split(in, "+")[0]] && b.r.IntN(2) == 0 { // another key for what is undone: a no that undid nothing, and says nothing about the first
		b.said++
		return "", workflow.Permanent(errors.New("refunded already"))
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
		return "", workflow.Permanent(errors.New("declined"))
	case luck >= 84:
		return "", errors.New("connection refused")
	case luck >= 81:
		panic("a nil reply")
	case luck >= 80:
		return "", workflow.Snooze(time.Second)
	}
	id := fmt.Sprintf("e%d", len(b.effects)+len(b.undone)+1)
	if a.name == "refund" {
		for _, e := range strings.Split(in, "+") {
			b.undone[e] = true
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

func (b *bank) wasUndone(id string) bool {
	id, _, _ = strings.Cut(id, "+") // a child's effects are undone together
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.undone[id]
}

// allow notes that an operator gave new keys to the requests made under keys
// that start so: each effect of theirs that stands may be made once more.
func (b *bank) allow(prefix string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for key, id := range b.answers {
		if req, ok := b.effects[id]; ok && strings.HasPrefix(key, prefix) && !b.undone[id] {
			b.extra[req]++
		}
	}
}

func (b *bank) policy() workflow.CallOption {
	return workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Second})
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
	child, deep, wide, again, stoppable, unbook workflow.Flow[string, string]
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
			_, uerr := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), out, b.policy())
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
			_, uerr := workflow.Do(workflow.Compensating(ctx, call), "undo", b.refund(), out, b.policy())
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
	// two generations: the second carries what the first made
	self := workflow.Ref[string, string]("interact-again")
	f.again = workflow.Define("interact-again", func(ctx workflow.Ctx, in string) (string, error) {
		in, before, second := strings.Cut(in, "|")
		out, err := workflow.Do(ctx, "part", b.charge(), fmt.Sprintf("%s second %v", in, second), b.policy())
		switch {
		case err != nil:
			return "", err
		case !second:
			return "", self.ContinueAsNew(ctx, in+"|"+out)
		}
		return before + "+" + out, nil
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
				_, err := workflow.Do(workflow.Compensating(ctx, call), "release", b.refund(), out, b.policy())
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
		out, err := workflow.Do(ctx, "undo", b.refund(), in, b.policy())
		switch {
		case err != nil || len(in)%3 == 0:
			return out, err
		case len(in)%3 == 1:
			return workflow.Do(ctx, "mail", b.charge(), in+" mail", b.policy())
		}
		return "", rest.ContinueAsNew(ctx, in+"|mail")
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
			call   workflow.CallRef
			effect string
			how    undoing
			step   string
		}
		var all []made
		undo := func(cause error) (interactState, error) {
			for _, m := range slices.Backward(all) {
				back := workflow.Compensating(ctx, m.call)
				var err error
				switch m.how {
				case byCall:
					_, err = workflow.Call(back, "unbook", kids.unbook, m.effect)
				case byRun:
					_, err = inRun(back, "unrun-"+m.step, b.refund(), m.effect)
				default:
					_, err = workflow.Do(back, "undo", b.refund(), m.effect, b.policy())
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
					all = append(all, made{ref, id, byDo, x.id})
				}
				failed = err
			case "booked": // a charge that a child flow undoes
				id, err := workflow.Do(ctx, "book", b.charge(), item, b.policy())
				if err == nil {
					ref, _ := workflow.LastCall(ctx)
					all = append(all, made{ref, id, byCall, x.id})
				}
				failed = err
			case "chit": // a charge that a Run undoes
				id, err := workflow.Do(ctx, "chit", b.charge(), item, b.policy())
				if err == nil {
					ref, _ := workflow.LastCall(ctx)
					all = append(all, made{ref, id, byRun, x.id})
				}
				failed = err
			case "hold": // a charge made in a Run
				id, err := inRun(ctx, "hold-"+x.id, b.hold(), item)
				if err == nil {
					ref, _ := workflow.LastCall(ctx)
					all = append(all, made{ref, id, byDo, x.id})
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
