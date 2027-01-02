package journaltest

import (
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
)

// bank is a payment provider that fails in every way one can.
type bank struct {
	mu      sync.Mutex
	r       *rand.Rand
	chaos   bool
	price   int
	answers map[string]string   // by key
	asked   map[string]string   // the request a key named first
	effects map[string]string   // effect id: its request
	made    map[string][]string // by key: the ids of the effects made under it
	undone  map[string]bool
	// together are the effects that one refund of an order gave back with others of it, or
	// instead of the one it was for: an operator had given the charge a new key.
	together map[string]bool
	last     map[string]string // the newest key that each request was asked under, "" since an operator gave it another
	unmade   map[string]bool   // the effects that package undo gave back
	nothing  int               // refunds of an order that this run never charged
	// forgot are the keys that acted and that it no longer knows. Asked again it says
	// no, or makes the request a second time; the first effect is written off then,
	// since no library can keep a provider from that.
	forgot   map[string]bool
	writeOff map[string]bool // by effect id
	extra    map[string]int  // requests an operator gave a new key while their effect stood
	// acted are the requests that did their work once, whoever heard of it. With closing
	// set, an action that comes back with one of them now and then says a definite no of
	// its own before it reads its key: true of itself, and no answer to the first try.
	acted     map[string]bool
	closing   *rand.Rand
	paying    *rand.Rand      // nil: no program has the step "other"; its draws say which parcel is refused
	otherWay  int             // times a flow paid another way since its child had done nothing
	backFirst int             // and since it had given back what the child did
	believed  int             // times a flow was told that nothing of a request stands
	closed    map[string]int  // times an action said that no, by its name; a plain job's body is "job"
	said      int             // times it answered that a refund was made already
	flaky     bool            // it is worse than chaos: one call in three gets nothing done, and the printer is out of paper for the first card
	hasty     bool            // refunds are tried once
	renewing  *rand.Rand      // nil: no program has the step "renew"; its draws are the day of the renewal, and say when its letter is lost
	told      map[string]bool // the renewals that a plan named and a reset was made over: their orders may be charged again
	unclear   *rand.Rand      // nil: no program has the step "unsure"; its draws say when the slip after it is lost
	shelf     *rand.Rand      // nil: no program has the step "shelf"; its draws say when a thing is sold out, and when the slip after it is lost
	twoCards  bool            // in that step a card that is refused after it paid is followed by another
	olderBack int             // refunds of what a child had done before a reset, when it failed before it came there again
	otherCard int             // times a child charged another card, since the first was refused after it had paid
	mayBe     int             // refunds of a charge that got no plain answer
	refused   int             // those of them whose charge was refused, and an older attempt had made it
	byOrder   int             // refunds that named the order
	twice     string          // an effect that a second refund gave back once more
	broken    string
	did       []string // the work it did, for the story of a failure
	stop      func(childKey, delivery string) error
}

func (b *bank) calm() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.chaos = false
	for key := range b.forgot {
		if b.answers[key] == saidNo {
			delete(b.answers, key)
		}
	}
}

// stands reports whether an effect is there and counts (the bank is locked).
func (b *bank) stands(id string) bool {
	_, made := b.effects[id]
	return made && !b.undone[id] && !b.writeOff[id]
}

// charged are those of the items of which a charge stands.
func (b *bank) charged(items []string) (out []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, item := range items {
		for id, req := range b.effects {
			if req == "charge "+item && b.stands(id) {
				out = append(out, item)
				break
			}
		}
	}
	return out
}

// standing are the effects made under a key that stand (the bank is locked).
func (b *bank) standing(key string) (ids []string) {
	for _, id := range b.made[key] {
		if b.stands(id) {
			ids = append(ids, id)
		}
	}
	return ids
}

// isPlainDo reports whether an effect is a charge of a Do whose key the bank never forgot,
// so what the run saved of the call names all that was done for it (the bank is locked).
func (b *bank) isPlainDo(id string) bool {
	for _, ids := range b.made {
		if slices.Contains(ids, id) {
			return strings.HasPrefix(b.effects[id], "charge ") && !slices.ContainsFunc(ids, func(o string) bool { return b.writeOff[o] })
		}
	}
	return false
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
	return b.chaos && b.r.IntN(3) == 0
}

func (b *bank) outOfPaper() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.chaos && b.flaky
}

func (a bankAction) Name() string { return a.name }
func (a bankAction) Keyed() bool  { return true }

func (a bankAction) Run(ctx context.Context, in string) (string, error) {
	b, req := a.b, a.name+" "+in
	if b.isClosed(a.name, req) {
		return "", workflow.Permanent(errClosed)
	}
	key, _ := workflow.CallKey(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	if was, ok := b.asked[key]; ok && was != req {
		b.broken = fmt.Sprintf("key %s named %q and then %q", key, was, req)
	}
	b.asked[key], b.last[req] = req, key
	if ans, ok := b.answers[key]; ok {
		if ans == saidNo { // for good: only another key is another question
			return "", workflow.Permanent(errors.New(saidNo))
		}
		return ans, nil
	}
	if b.forgot[key] && b.chaos && b.r.IntN(2) == 0 { // to the bank it is a new request, and the card is refused now
		b.answers[key] = saidNo
		return "", workflow.Permanent(errors.New(saidNo))
	}
	// Another key for what is undone: a no that undid nothing, and says nothing about the first.
	if a.name == "refund" && b.chaos && b.isUndone(in) && b.r.IntN(2) == 0 {
		b.said++
		return "", workflow.Permanent(errors.New("refunded already"))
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
	id := b.work(a.name, key, in)
	b.answers[key], b.acted[req] = id, true
	if luck >= 74 {
		return "", errors.New("the reply was lost")
	}
	return id, nil
}

// work does what an action asks for under the key, and names it (b.mu held).
func (b *bank) work(name, key, in string) string {
	id := fmt.Sprintf("e%d", len(b.effects)+len(b.undone)+1)
	if name == "refund" {
		byOrder := strings.HasPrefix(in, orderPrefix)
		if byOrder {
			b.byOrder++
		}
		in = b.meant(in)
		meant := strings.Split(in, "+")
		for _, e := range meant {
			if e == "" || byOrder && b.undone[e] && b.isOfOlderRun(e, key) { // this run never charged the order: nothing to give back
				b.nothing++
				continue
			}
			if byOrder && (b.ofOneOrder(meant, b.effects[e]) > 1 || !slices.Contains(b.made[b.last[b.effects[e]]], e)) && !b.undone[e] {
				b.together[e] = true
			}
			// The first generation of again goes on over a refund nobody knows about,
			// and whoever undoes it undoes that too.
			if b.undone[e] && !strings.HasSuffix(b.effects[e], " first") {
				b.twice = e + ", " + b.effects[e]
			}
			b.undone[e] = true
		}
		id = "refunded " + in
	} else {
		for _, first := range b.standing(key) {
			b.writeOff[first] = true
		}
		b.effects[id] = name + " " + in
		b.made[key] = append(b.made[key], id)
		delete(b.forgot, key)
	}
	b.did = append(b.did, fmt.Sprintf("%s: %s %s under %s", id, name, in, key))
	return id
}

// isOfOlderRun reports whether the effect of a step "unsure", whose run gives its own
// charge back itself, was made by another run than the one that sent this key: by one the
// operator gave up (the bank is locked).
func (b *bank) isOfOlderRun(id, key string) bool {
	if !strings.HasPrefix(b.effects[id], "charge unsure ") {
		return false
	}
	instance, _, _ := strings.Cut(key, "/")
	for made, ids := range b.made {
		if strings.HasPrefix(made, instance+"/") && slices.Contains(ids, id) {
			return false
		}
	}
	return true
}

// undo gives an effect back for package undo. The bank did it before when a refund named
// an order that was charged, or was to be, under two keys, which gave back all of it, or when a parent gave
// back a first generation of again whose own refund had failed: no history says so. Each
// excuses one undo, and a second undo of the same effect none.
func (b *bank) undo(id string, run string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	excused := (b.together[id] || strings.HasSuffix(b.effects[id], " first")) && !b.unmade[id]
	if b.undone[id] && !excused {
		b.twice = fmt.Sprintf("%s, %s, by the undo of %s", id, b.effects[id], run)
	}
	b.undone[id], b.unmade[id] = true, true
	b.did = append(b.did, "undone: "+id)
}

// errClosed is the no of an action that asked its provider for nothing.
var errClosed = errors.New("the customer is closed")

// isClosed reports whether an action says no by itself, now and then, to a request
// that did its work before.
func (b *bank) isClosed(name, req string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closing == nil || !b.chaos || !b.acted[req] || b.closing.IntN(2) == 0 {
		return false
	}
	b.closed[name]++
	return true
}

// errNoCourier is a clear no to a parcel whose customer has paid.
var errNoCourier = errors.New("no courier goes there")

// interactCodes let a flow find errNoCourier in the error of its child.
var interactCodes = workflow.NewErrorCodes().MustRegister("interact/no-courier", errNoCourier)

// courier asks for a courier, and gets a no for good now and then. It only looks: a
// parcel that an earlier attempt had sent would be work of the child that stands, also
// when the charge was given back, and the parent could not tell the two apart.
func (b *bank) courier(ctx workflow.Ctx) error {
	_, err := workflow.Run(ctx, "courier", func(context.Context) (bool, error) {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.chaos && b.paying != nil && b.paying.IntN(2) == 0 {
			return false, workflow.Permanent(errNoCourier)
		}
		return true, nil
	}, workflow.ReadOnly())
	return err
}

// pay makes a charge in a Do.
func (b *bank) pay(ctx workflow.Ctx, id, item string) (string, error) {
	out, err := workflow.Do(ctx, id, b.charge(), item, b.policy())
	b.believe(err, item, false)
	return out, err
}

// believe holds an error that a flow reads as "nothing was done" to the bank: no
// charge for the item stands in this moment, nor with parts one for a part of it,
// unless an operator gave it a new key.
func (b *bank) believe(err error, item string, parts bool) {
	if !workflow.IsPermanent(err) {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.believed++
	if req := b.standingFor(item, parts); req != "" {
		b.broken = fmt.Sprintf("a flow was told that nothing of %q was done, and %q stands: %v", item, req, err)
	}
}

// isBack holds a refund that is done to the bank: no charge for the item stands.
func (b *bank) isBack(item string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if req := b.standingFor(item, true); req != "" {
		b.broken = fmt.Sprintf("the refund of %q is done, and %q stands", item, req)
	}
}

// standingFor is a charge for the item, or with parts for a part of it, that stands and that no
// operator gave a new key; "" for none (the bank is locked).
func (b *bank) standingFor(item string, parts bool) string {
	for id, req := range b.effects {
		if (req == "charge "+item || parts && strings.HasPrefix(req, "charge "+item+" ")) && b.stands(id) && b.extra[req] == 0 {
			return req
		}
	}
	return ""
}

const orderPrefix = "order "

// ordersAnd stands between the orders of a refund that names more than one.
const ordersAnd = " and "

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

// meant are the effects a refund's input stands for: of each of its orders those that
// stand now, or every one it had when none does (the bank is locked).
func (b *bank) meant(in string) string {
	named, ok := strings.CutPrefix(in, orderPrefix)
	if !ok {
		return in
	}
	var out []string
	for order := range strings.SplitSeq(named, ordersAnd) {
		var live, all []string
		for id, req := range b.effects {
			if req != order {
				continue
			}
			all = append(all, id)
			if b.stands(id) {
				live = append(live, id)
			}
		}
		if len(live) == 0 {
			live = all
		}
		out = append(out, live...)
	}
	slices.Sort(out)
	return strings.Join(out, "+")
}

// isUndone reports whether all that a refund's input stands for was given back before (the
// bank is locked).
func (b *bank) isUndone(in string) bool {
	return !slices.ContainsFunc(strings.Split(b.meant(in), "+"), func(e string) bool { return !b.undone[e] })
}

// ofOneOrder counts the effects that an order had (the bank is locked).
func (b *bank) ofOneOrder(effects []string, order string) (n int) {
	for _, e := range effects {
		if b.effects[e] == order {
			n++
		}
	}
	return n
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
	for key := range b.made {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		for _, id := range b.standing(key) {
			b.extra[b.effects[id]]++
			b.last[b.effects[id]] = "" // it is to be asked under a new key, and no request may ever come with that one
		}
	}
}

// renewAgain notes the renewals that an operator was told of and made a reset over: the
// order of each may be charged once more, by a generation with another input.
func (b *bank) renewAgain(ids []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, id := range ids {
		if !b.told[id] {
			b.told[id] = true
			b.extra[b.effects[id]]++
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
