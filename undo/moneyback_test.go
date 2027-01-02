package undo_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/internal/overtime"
	"github.com/ubgo/workflow/internal/shares"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// The table of who charged, what came after it and who gave it back: every combination
// is played on real runs against a till that counts, and then undone. A story is a list
// of picks. Playing one shows which picks there are, and the next story changes the last
// one that has an option left, so none is left out and none is played twice. That is half
// a million stories: WF_STORIES=all plays them (task test:money). Without it a big table
// plays some, picked at random and the same each time.

// story is one combination.
type story struct {
	want  []int      // the picks to make, by their order; past the end the first option
	any   *rand.Rand // picks in the place of want
	row   *row       // names each pick by its word, in the place of both
	made  []int
	sizes []int
	log   []string

	payer   string // who charges: "order", its child "parcel", "job" for a parcel that is a plain job, "card", a child of the parcel, or "item", the same as the only item of a Spawn of it
	how     string // "keyed", "unkeyed" or "run"
	by      string // who gives back in a flow: "itself", a "child" of it that looks first, or itself after a "look"
	codec   bool   // the codec may be down when a call is made again
	retry   bool   // a charge without an answer is tried once more in the same attempt
	late    bool   // the Call of the parcel times out, and the parcel stops after what the order did then
	moves   bool   // later attempts charge at another provider, by another action
	over    *overtime.Store
	resets  int
	base    testStore // the store without a codec
	small   bool      // without lost answers
	unclear bool      // something happened that a person may have to judge

	attempt  int      // of the order
	kids     []*child // of the order: NextKey makes another
	payments []*payment
	asked    []*payment // what the payer asked for in its last attempt, and stands or may
	told     []*payment // what it told its caller that it did, when it ended done
	refunds  map[string][]*payment
	failed   error           // what the last run of the order ended with
	open     map[string]bool // the keys whose last request got no answer, and no other one a yes
	yes      map[string]bool // the keys that got a yes
	lie      string          // the first untrue word that somebody was told
}

// child is one child of the order as it ran: a call that was never sent, since the codec was
// down, starts nothing below it.
type child struct {
	calledIn int               // the attempt of the order that started it last
	attempt  int               // its own, when it is a parcel
	cardIn   int               // the attempt of it that started the card last
	item     string            // the name that undo has for it, when it is an item
	tries    int               // the last attempt of the payer: itself, the card below it, or the order
	picked   map[string]string // what the payer picked in that attempt
	first    []*payment        // what it was told of the first card in that attempt; nil: no answer came yet
}

// payment is one charge as the till has it.
type payment struct {
	card     string
	key      string
	desk     string // the provider that has it: each knows its own keys alone
	kid      int    // the child of the order that made it
	tries    []int  // the attempts of the payer that asked for it
	answered bool   // the payer heard that it was made
	back     int    // how often it was given back
}

func (st *story) pick(what string, options ...string) string {
	i, n := len(st.made), 0
	if st.row != nil {
		n = st.row.next(what, options)
	} else if st.any != nil {
		n = st.any.Intn(len(options))
	} else if i < len(st.want) {
		n = st.want[i]
	}
	st.made, st.sizes = append(st.made, n), append(st.sizes, len(options))
	st.log = append(st.log, what+": "+options[n])
	return options[n]
}

// attemptOf is the attempt of the run whose body asks.
func (st *story) attemptOf(ctx workflow.Ctx) int {
	v, err := st.base.View(ctx, workflow.Info(ctx).Ref.ID)
	if err != nil {
		panic(err)
	}
	return v.Attempt
}

// starts begins a pass of the payer: a pass that goes on with an attempt finds what the ones
// before it picked and heard, since a body that a retry calls again takes the same way.
func (st *story) starts(attempt int) *child {
	kid := st.kids[st.kid()]
	if kid.tries != attempt {
		kid.tries, kid.picked, kid.first = attempt, map[string]string{}, nil
		if st.row == nil || st.row.from == "" { // else the charge is not asked for again
			st.asked = nil
		}
	}
	st.told = nil
	return kid
}

// pickOnce is what the payer picks in its attempt, whichever pass asks.
func (k *child) pickOnce(st *story, what string, options ...string) string {
	if k.picked[what] == "" {
		k.picked[what] = st.pick(what, options...)
	}
	return k.picked[what]
}

// next is the story after this one, nil after the last.
func (st *story) next() []int {
	for i, n := range slices.Backward(st.made) {
		if n+1 < st.sizes[i] {
			return append(slices.Clone(st.made[:i]), n+1)
		}
	}
	return nil
}

func (st *story) kid() int { return len(st.kids) - 1 }

var errLostAnswer = errors.New("no answer")

// charge is the till's side of a charge.
func (st *story) charge(ctx context.Context, card string) (string, error) {
	try := st.kids[st.kid()].tries
	who := fmt.Sprintf("charge %s, attempt %d", card, try)
	if card == "cardA" && try > 1 && st.how == "keyed" && st.pick(who, "asks", "a no before its key") != "asks" {
		return "", workflow.Permanent(errors.New("closed"))
	}
	key := ""
	if st.how == "keyed" {
		key, _ = workflow.CallKey(ctx)
	}
	desk := ""
	if st.moves && try > 1 {
		desk = newDesk
	}
	var known *payment
	for _, p := range st.payments {
		if key != "" && p.key == key && p.desk == desk {
			known = p
		}
	}
	options := []string{"made"}
	switch {
	case card == "cardB":
	case st.small:
		options = append(options, "no")
	case known != nil && (!known.answered || st.payer == "job"): // a no would be a lie: it was made, and nobody was told, or a job, of which nothing is saved
		options = append(options, "lost")
	default:
		options = append(options, "lost", "lost and not made", "no")
	}
	answer := st.pick(who, options...)
	st.hearsOf(key, answer)
	if answer == "no" {
		if known != nil {
			known.tries = append(known.tries, try)
			st.asked = append(st.asked, known)
		}
		return "", workflow.Permanent(errors.New("declined"))
	}
	if known == nil && answer != "lost and not made" {
		known = &payment{card: card, key: key, desk: desk, kid: st.kid()}
		st.payments = append(st.payments, known)
	}
	if known != nil {
		known.tries = append(known.tries, try)
		st.asked = append(st.asked, known)
	}
	if answer != "made" {
		st.unclear = true
		return "", errLostAnswer
	}
	known.answered = true
	return fmt.Sprint(slices.Index(st.payments, known)), nil
}

// hearsOf notes whether anybody knows now what became of the requests under the key.
func (st *story) hearsOf(key, answer string) {
	if st.open == nil {
		st.open, st.yes = map[string]bool{}, map[string]bool{}
	}
	st.yes[key] = st.yes[key] || answer == "made"
	st.open[key] = !st.yes[key] && answer != "no"
}

func (st *story) isOpen(key string) bool { return st.open[key] }

// giveBack is the till's side of a refund of what the list names when it is asked.
func (st *story) giveBack(who string, of func() []*payment) backAct {
	return backAct{func(ctx context.Context) error {
		key, _ := workflow.CallKey(ctx)
		_, again := st.refunds[key]
		options := []string{"made", "no"}
		if again && st.row == nil { // in a row the bank may say no to what it did
			options = []string{"made"}
		}
		if !st.small {
			options = append(options, "lost", "lost and not made")
		}
		answer := st.pick(who+" gives back", options...)
		if answer != "made" {
			st.unclear = true
		}
		if !again && (answer == "made" || answer == "lost") {
			given := st.standing(of())
			st.refunds[key] = given
			for _, p := range given {
				p.back++
			}
		}
		switch answer {
		case "made":
			return nil
		case "no":
			return workflow.Permanent(errors.New("no refund"))
		}
		return errLostAnswer
	}}
}

func (st *story) standing(of []*payment) (out []*payment) {
	for _, p := range of {
		if p.back == 0 && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out
}

// backAct is a refund; undo is never given it.
type backAct struct{ run func(context.Context) error }

func (backAct) Name() string { return "refund" }
func (backAct) Keyed() bool  { return true }
func (a backAct) Run(ctx context.Context, _ string) (string, error) {
	return "back", a.run(ctx)
}

// chargeAct is a charge that undo can give back.
type chargeAct struct {
	st   *story
	desk string
}

const newDesk = "-elsewhere"

func (a chargeAct) Name() string  { return "charge" + a.desk }
func (a chargeAct) Keyed() bool   { return a.st.how == "keyed" }
func (a chargeAct) CanUndo() bool { return true }
func (a chargeAct) Run(ctx context.Context, card string) (string, error) {
	return a.st.charge(ctx, card)
}
func (a chargeAct) Undo(_ context.Context, _, id string) error {
	var n int
	if _, err := fmt.Sscan(id, &n); err != nil {
		return err
	}
	a.st.payments[n].back++
	return nil
}

// storyCodec may be down for the input of the charge, or of the call that leads to it, once
// the order was reset: the call is then never sent.
type storyCodec struct {
	sealed
	st *story
}

func (c storyCodec) Marshal(ctx context.Context, info journal.CodecInfo, v any) ([]byte, error) {
	if c.st.codec && info.Payload == journal.PayloadInput && c.st.attempt > 1 && slices.Contains([]string{"cardA#0", "card#0", "cards#0", "parcel#0"}, info.Key) {
		switch c.st.pick("the codec at "+info.Key, "seals", "is down", "is down and says for good") {
		case "is down":
			return nil, errors.New("the codec is down")
		case "is down and says for good":
			return nil, workflow.Permanent(errors.New("the codec is down"))
		}
	}
	return c.sealed.Marshal(ctx, info, v)
}

// compensate gives back, for the call just made, what the list names.
func (st *story) compensate(ctx workflow.Ctx, who, id string, of func() []*payment) error {
	if call, _ := workflow.LastCall(ctx); st.row == nil || !slices.Contains(st.row.forgets, st.attempt) {
		ctx = workflow.Compensating(ctx, call)
	}
	switch st.by {
	case "child":
		_, err := workflow.Call(ctx, id, st.giveBackFlow(who, of), "")
		return err
	case "look": // which gives nothing back, whatever the refund after it says
		if _, err := workflow.Run(ctx, "look", func(context.Context) (string, error) { return "", nil }, workflow.ReadOnly()); err != nil {
			return err
		}
	}
	_, err := workflow.Do(ctx, id, st.giveBack(who, of), "")
	return err
}

// giveBackFlow is a flow that looks whether the money is back already, since a person may
// have seen to it, and else gives it back.
func (st *story) giveBackFlow(who string, of func() []*payment) workflow.Flow[string, string] {
	return workflow.Define("give-back", func(ctx workflow.Ctx, _ string) (string, error) {
		back, err := workflow.Run(ctx, "look", func(context.Context) (bool, error) {
			if st.pick(who+" looks", "the money is not back", "a person gave it back") == "the money is not back" {
				return false, nil
			}
			for _, p := range st.standing(of()) {
				p.back++
			}
			return true, nil
		}, workflow.ReadOnly())
		if err != nil || back {
			return "", err
		}
		return workflow.Do(ctx, "refund", st.giveBack(who, of), "")
	})
}

// pay is the body of whoever charges.
func (st *story) pay(ctx workflow.Ctx) error {
	k, kid := st.kid(), st.starts(st.attemptOf(ctx))
	who := fmt.Sprintf("payer, attempt %d", kid.tries)
	if kid.tries > 1 && kid.pickOnce(st, who, "in stock", "sold out") == "sold out" {
		return workflow.Permanent(errors.New("sold out"))
	}
	ask := func(card string) error {
		if st.how == "run" {
			_, err := workflow.Run(ctx, card, func(ctx context.Context) (string, error) { return st.charge(ctx, card) })
			return err
		}
		var opts []workflow.CallOption
		if st.retry {
			opts = append(opts, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Nanosecond}))
		}
		act := chargeAct{st: st}
		if st.moves && kid.tries > 1 {
			act.desk = newDesk
		}
		_, err := workflow.Do(ctx, card, act, card, opts...)
		return err
	}
	err := ask("cardA")
	first := kid.first
	switch {
	case first != nil: // a retry of the second card called the body again
	case err == nil:
		first = st.asked[len(st.asked)-1:] // it knows the payment that was answered, and none of a try before it
	default:
		first = append([]*payment{}, st.asked...)
	}
	if kid.first == nil && err != nil && strings.Contains(err.Error(), "but an earlier attempt") { // it is told of what stands from before
		for _, p := range st.payments {
			if p.kid == k && p.card == "cardA" && p.key == "" {
				first = append(first, p)
			} else if p.kid == k && p.card == "cardA" && len(st.asked) == 0 { // one under an older key is another request
				first = []*payment{p}
			}
		}
	}
	kid.first = first
	if err == nil {
		st.told = first
	}
	switch kid.pickOnce(st, who+" goes on", "ends", "gives back", "pays with cardB") {
	case "gives back":
		st.told = nil // its result says nothing of the first card any more
		if berr := st.compensate(ctx, who, "own-refund", func() []*payment { return first }); berr != nil {
			err = errors.Join(err, berr)
		}
		if kid.pickOnce(st, who+" ends", "failed", "done") == "done" {
			return nil
		}
		return errors.Join(err, workflow.Permanent(errors.New("given up")))
	case "pays with cardB":
		if err := ask("cardB"); err != nil {
			return err
		}
		st.told = append(slices.Clone(st.told), st.asked[len(st.asked)-1])
		if kid.pickOnce(st, who+" ends", "failed", "done") == "done" {
			return nil
		}
		return workflow.Permanent(errors.New("given up"))
	}
	return err
}

// job is the body of a plain job, which charges and then ships, both under its one key.
// When the shop does not ship, that no speaks for the parcel and not for the charge.
func (st *story) job(ctx workflow.Ctx) error {
	kid := st.starts(st.attemptOf(ctx))
	if _, err := st.charge(ctx, "cardA"); err != nil {
		return err
	}
	if _, ok := workflow.CallKey(ctx); !ok {
		return errors.New("the body has no key")
	}
	switch st.pick(fmt.Sprintf("the shop, attempt %d", kid.tries), "ships", "no", "lost") {
	case "no":
		return workflow.Permanent(errors.New("does not ship"))
	case "lost":
		st.unclear = true
		return errLostAnswer
	}
	st.told = st.asked
	return nil
}

// spawnCard is the body of a parcel that pays with an item of a Spawn. No refund can be linked to
// that, and the parcel may go on when the item failed: it then tells its caller of nothing.
func (st *story) spawnCard(ctx workflow.Ctx, card workflow.Flow[string, string]) error {
	group, err := workflow.Spawn(ctx, "cards", card, []string{"the card"})
	if err != nil {
		return err
	}
	all, err := workflow.Wait(ctx, "all", group.Done())
	if err != nil {
		return err
	}
	if all.Succeeded == group.Size() {
		return nil
	}
	st.unclear, st.told = true, nil
	if st.pick("parcel, over an item that failed", "goes on", "fails") == "goes on" {
		return nil
	}
	return errors.New("the card: " + all.Children[0].Err)
}

// after is what a caller does once the call below it ended: it may give back what it was
// told of, all that is left there or only what the last attempt did.
func (st *story) after(ctx workflow.Ctx, who string, err error) error {
	k := st.kid()
	last := func() []*payment { return st.asked }
	all := func() (out []*payment) {
		for _, p := range st.payments {
			if p.kid == k {
				out = append(out, p)
			}
		}
		return out
	}
	of := all
	switch {
	case err == nil:
		of = func() []*payment { return st.told }
		if st.pick(who, "leaves it", "gives it back") == "leaves it" {
			return nil
		}
	case workflow.IsPermanent(err): // nothing is left
		st.hears(who, all())
		return err
	default:
		how := st.pick(who, "leaves it", "gives all back", "gives back what the last attempt did")
		if how == "leaves it" {
			return err
		}
		if how != "gives all back" {
			of = last
		}
	}
	return errors.Join(err, st.compensate(ctx, who, "refund", of), workflow.Permanent(errors.New("given up")))
}

// hears notes that somebody was told that nothing of these payments is left.
func (st *story) hears(who string, of []*payment) {
	if left := st.standing(of); len(left) > 0 && st.lie == "" {
		st.lie = fmt.Sprintf("%s hears that nothing is left, and a payment by %s stands", who, left[0].card)
	}
}

// play runs the order, resets it as often as the story says, and undoes it. It returns
// what is wrong, "" for nothing.
func (st *story) play() string {
	st.base = newStore()
	defer closeStore(st.base)
	ctx, store := context.Background(), journal.InlineStore(st.base)
	if st.codec {
		store = journal.WithCodec(store, storyCodec{st: st})
	}
	runs := []workflow.InlineOption{workflow.RunIDOf("o")}
	var slow []workflow.ChildOption
	if st.late {
		st.over = overtime.New(store)
		store, slow, runs = st.over, []workflow.ChildOption{workflow.Timeout(time.Hour)}, append(runs, workflow.Clock(st.over))
	}
	card := workflow.Define("card", func(ctx workflow.Ctx, _ string) (string, error) {
		kid := st.kids[st.kid()]
		kid.cardIn = kid.attempt
		if st.payer == "item" {
			v, err := st.base.View(ctx, workflow.Info(ctx).Ref.ID)
			if err != nil {
				panic(err)
			}
			kid.item = journal.ItemName(v.Parent.Identity)
		}
		return "", st.pay(ctx)
	})
	parcel := workflow.Define("parcel", func(ctx workflow.Ctx, _ string) (string, error) {
		kid := st.kids[st.kid()]
		kid.attempt = st.attemptOf(ctx)
		kid.calledIn = st.attempt
		if st.late {
			st.over.KeepBack(ctx, time.Hour)
		}
		switch st.payer {
		case "parcel":
			return "", st.pay(ctx)
		case "job":
			return "", st.job(ctx)
		case "item":
			return "", st.spawnCard(ctx, card)
		}
		_, err := workflow.Call(ctx, "card", card, "")
		return "", st.after(ctx, "parcel", err)
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		st.attempt = st.attemptOf(ctx)
		if st.payer == "order" {
			if err := st.pay(ctx); err != nil {
				return "", err
			}
		} else {
			_, err := workflow.Call(ctx, "parcel", parcel, "", slow...)
			if err := st.after(ctx, fmt.Sprintf("order, attempt %d", st.attempt), err); err != nil {
				return "", err
			}
		}
		return "", workflow.Permanent(errors.New("no courier"))
	})
	run := func(more ...workflow.InlineOption) error {
		before := st.attempt
		_, err := workflow.RunInline(ctx, order, "", slices.Concat(more, runs, []workflow.InlineOption{workflow.Store(store)})...)
		if st.late {
			st.unclear = true
			if _, serr := st.over.Stop(ctx); serr != nil {
				panic(serr)
			}
		}
		if st.attempt > before {
			st.failed = err
			if workflow.IsPermanent(err) {
				st.hears("whoever ran the order", st.payments)
			}
		}
		return err
	}
	st.kids = []*child{{}}
	_ = run()
	first := map[string]string{"order": "cardA#0"}[st.payer]
	if first == "" {
		first = "parcel#0"
	}
	if st.row != nil && st.row.from != "" {
		first = st.row.from
	}
	for range st.resets {
		how, before := st.pick("operator", "leaves it", "resets", "resets with a new key"), st.attempt
		if how == "leaves it" {
			break
		}
		st.unclear = true
		if st.row != nil && st.row.undoes {
			if w := st.undoFirst(ctx, noMark{store}); w != "" {
				return w
			}
		}
		opts := []workflow.InlineOption{workflow.ResetFrom(first)}
		if how != "resets" {
			opts = append(opts, workflow.NextKey(first))
			if st.payer != "order" {
				st.kids = append(st.kids, &child{})
				st.asked, st.told = nil, nil // the new one did nothing yet
			}
		}
		err := run(opts...)
		if st.attempt == before { // refused, and nothing changed
			st.log = append(st.log, fmt.Sprintf("refused: %.200s", err))
			if how != "resets" && st.payer != "order" {
				st.kids = st.kids[:len(st.kids)-1]
			}
			break
		}
	}
	if st.row != nil {
		return st.holdRow(ctx, store)
	}
	return st.settle(ctx, store)
}

// settle undoes the order. A person gives back by hand what undo refuses or passes over,
// and undo goes on with the rest. In the end each payment was given back once.
func (st *story) settle(ctx context.Context, store journal.InlineStore) string {
	st.codec = false // it is up again
	if st.lie != "" {
		return st.lie
	}
	acts := st.acts()
	byHand := func(names []string) {
		for _, p := range st.payments {
			if p.back == 0 && slices.ContainsFunc(st.names(p), func(n string) bool { return slices.Contains(names, n) }) {
				p.back++
			}
		}
	}
	readers := agree.Readers{Store: store, Run: "o", Actions: acts, Open: st.isOpen}
	if w := st.contradicts(ctx, readers); w != "" {
		return w
	}
	if w := st.skipped(ctx, store, acts); w != "" {
		return w
	}
	plan, perr := undo.Plan(ctx, store, "o", acts)
	if w := st.sameWord(plan, perr); w != "" {
		return w
	}
	res, err := undo.Run(ctx, store, "o", acts)
	st.log = append(st.log, fmt.Sprintf("undone %v, passed %v, %v", res.Undone, res.Passed, err))
	if (perr == nil) != (err == nil) || err == nil && !slices.Equal(plan.Passed, res.Passed) {
		return fmt.Sprintf("the plan says %v, %v, and the undo does otherwise", plan, perr)
	}
	var left *undo.NotCoveredError
	if errors.As(err, &left) {
		if !st.unclear && st.how == "keyed" && st.payer != "job" { // what a body did undo cannot give back
			return "undo asks a person where all is clear"
		}
		byHand(left.Keys)
		res, err = undo.Run(ctx, store, "o", acts, undo.Skip(left.Keys...))
	}
	if err != nil {
		return "undo does not go through: " + err.Error()
	}
	byHand(res.Passed)
	for i, p := range st.payments {
		switch {
		case p.back == 0:
			return fmt.Sprintf("payment %d by %s stands, and nobody names it", i, p.card)
		case p.back > 1:
			return fmt.Sprintf("payment %d by %s was given back %d times", i, p.card, p.back)
		}
	}
	var skip []undo.Option
	if left != nil {
		skip = append(skip, undo.Skip(left.Keys...))
	}
	undone, err := readers.Tries(ctx, res.Undone)
	if err != nil {
		return "the history cannot be read: " + err.Error()
	}
	readers.Undone = map[agree.TryID]bool{}
	for _, id := range undone {
		readers.Undone[id] = true
	}
	if w := st.contradicts(ctx, readers); w != "" {
		return "after the undo, " + w
	}
	return st.afterPrune(ctx, store, acts, res.Undone, skip)
}

func (st *story) acts() (acts []undo.Action) {
	for _, desk := range []string{"", newDesk} {
		charges, ok := undo.Undoable[string, string](chargeAct{st, desk})
		if !ok {
			panic("the charge has no undo")
		}
		acts = append(acts, charges)
	}
	return acts
}

// contradicts asks all who read the history about each payment and each refund.
func (st *story) contradicts(ctx context.Context, readers agree.Readers) string {
	report, err := readers.Contradict(ctx)
	if err != nil {
		return "the history cannot be read: " + err.Error()
	}
	if len(report.Found) == 0 {
		return ""
	}
	for _, c := range report.Found {
		st.log = append(st.log, c.Kind+": "+c.How)
	}
	return report.Found[0].Kind
}

// sameWord holds what the order said when it failed to what the plan of its undo says: both
// know whether something is left.
func (st *story) sameWord(plan undo.Preview, err error) string {
	left := err != nil || len(plan.Effects) > 0 || len(plan.Passed) > 0
	said := st.failed.Error()
	own := said[strings.LastIndex(said, "\n")+1:] // the last line: above it may stand what a child had left, and the order gave back
	switch {
	case left && workflow.IsPermanent(st.failed):
		return "the order says that nothing is left, and the plan of its undo says otherwise"
	case !left && strings.LastIndex(own, "may still stand: ") > strings.LastIndex(own, "nothing of that is left"):
		return "the order says that something may still stand, and the plan of its undo has nothing left"
	}
	return ""
}

// afterPrune prunes the store and undoes the order once more. The failed order stays for
// ever, so what undid it must be known as long: else everything is given back again.
func (st *story) afterPrune(ctx context.Context, store journal.InlineStore, acts []undo.Action, undone []string, skip []undo.Option) string {
	if err := prune(st.base); err != nil {
		return "the prune: " + err.Error()
	}
	plan, err := undo.Plan(ctx, store, "o", acts, skip...)
	if err != nil {
		return "no plan after a prune: " + err.Error()
	}
	for _, e := range plan.Effects {
		if !e.Undone {
			return "the plan after a prune does not know that " + e.Key + " is undone"
		}
	}
	res, err := undo.Run(ctx, store, "o", acts, skip...)
	if err != nil || !slices.Equal(res.Undone, undone) {
		return fmt.Sprintf("the undo after a prune says %v, %v", res.Undone, err)
	}
	for i, p := range st.payments {
		if p.back != 1 {
			return fmt.Sprintf("payment %d by %s was given back %d times after a prune", i, p.card, p.back)
		}
	}
	return ""
}

// skipped plans the undo once for each payment and each name that the run page has for it:
// whoever gave it back by hand may use any of them, and undo then leaves that payment alone.
func (st *story) skipped(ctx context.Context, store journal.InlineStore, acts []undo.Action) string {
	for _, p := range st.payments {
		names := st.names(p)
		if st.payer == "job" { // an older attempt of a body may have done other work than the last: only its own name settles that
			names = names[len(names)-1:]
		}
		for _, name := range names {
			plan, err := undo.Plan(ctx, store, "o", acts, undo.Skip(name))
			speaks := plan.Passed
			for _, e := range plan.Effects {
				speaks = append(speaks, e.Key)
			}
			var left *undo.NotCoveredError
			if errors.As(err, &left) {
				speaks = left.Keys
			} else if err != nil {
				return "undo does not know a name of a payment: " + err.Error()
			}
			if slices.ContainsFunc(speaks, func(n string) bool { return slices.Contains(names, n) }) {
				st.log = append(st.log, fmt.Sprintf("Skip(%q) leaves %v", name, speaks))
				return "a payment that was settled by one of its names is not left alone"
			}
		}
	}
	return ""
}

// names are what undo may call a payment: a call of any attempt that asked for it.
func (st *story) names(p *payment) (out []string) {
	kid := st.kids[p.kid]
	older := func(attempt, last int) string {
		if attempt < last {
			return fmt.Sprintf("a%d/", attempt)
		}
		return ""
	}
	prefix := ""
	if st.payer != "order" {
		prefix = older(kid.calledIn, st.attempt) + "parcel#0/"
	}
	if st.payer == "card" {
		prefix += older(kid.cardIn, kid.attempt) + "card#0/"
	}
	if st.payer == "item" {
		prefix += older(kid.cardIn, kid.attempt) + "cards#0/" + kid.item + "/"
	}
	call := p.card + "#0"
	if st.payer == "job" {
		call = journal.FromBody
	}
	for _, try := range p.tries {
		out = append(out, prefix+older(try, kid.tries)+call)
	}
	return out
}

// someStories is how many stories of a big table are played without WF_STORIES=all.
const someStories = 2000

// storiesOnSQL is how many stories of every table `task test:onsql` plays. Each story
// opens a store of its own, a SQLite file or a set of tables on Postgres, which takes most
// of a second there. The rules are the same on every store, so the whole table is played in
// memory; the prune after each story is a real one on SQL alone.
const storiesOnSQL = 15

// Whoever charged, whatever came after it and whoever gave it back: undo never gives back
// what was given back, and names what it does not give back. A share (WF_PART) plays the
// tables, or the pieces of them, of its own.
func TestMoneyIsGivenBackOnce(t *testing.T) {
	share, err := shares.Env()
	if err != nil {
		t.Fatal(err)
	}
	tables, mine := 0, 0
	type way struct {
		how, by string
		codec   bool
		retry   bool
		late    bool
		moves   bool
	}
	var ways []way
	for _, by := range []string{"itself", "child", "look"} {
		for _, how := range []string{"keyed", "unkeyed", "run"} {
			ways = append(ways, way{how: how, by: by})
		}
	}
	ways = append(ways, way{how: "keyed", by: "itself", codec: true}, way{how: "unkeyed", by: "itself", codec: true}, // a Run has no input to seal
		way{how: "keyed", by: "itself", retry: true}, way{how: "unkeyed", by: "itself", retry: true},
		way{how: "keyed", by: "itself", late: true}, way{how: "unkeyed", by: "child", late: true}, way{how: "keyed", by: "itself", moves: true})
	for _, c := range []struct {
		payer  string
		resets int
		small  bool
		least  int // so many stories there are at least, or the table lost some
	}{
		{"order", 1, false, 1000},
		{"order", 2, true, 1800},
		{"parcel", 1, false, 25000},
		{"parcel", 2, true, 90000},
		{"card", 1, true, 18000},
		{"item", 1, false, 5000},
		{"job", 1, false, 1000},
	} {
		for _, w := range ways {
			if w.retry && c.small || c.payer == "job" && (w.how != "keyed" || w.by != "itself" || w.retry) { // no answer is lost there; a job has one key and no call
				continue
			}
			if w.late && (c.payer == "order" || c.payer == "job") || w.moves && c.payer == "job" { // it calls nobody, and has no action
				continue
			}
			if (w.by != "itself" || w.codec || w.late || w.moves) && c.least >= 90000 { // twice as many stories or more, and the smaller tables have every way
				continue
			}
			name := fmt.Sprintf("%s/%s/%d/%s", c.payer, w.how, c.resets, w.by)
			if w.codec {
				name += "/codec"
			}
			if w.retry {
				name += "/retry"
			}
			if w.late {
				name = "late/" + name // first, so that -run finds these rows
			}
			if w.moves {
				name = "moves/" + name
			}
			pieces := 1
			if os.Getenv("WF_STORIES") == "all" && os.Getenv("WFTEST_ONSQL_DIR") == "" && c.least > someStories {
				pieces = tablePieces
			}
			var has []int // the pieces of this share
			for i := range pieces {
				if share.Has(tables + i) {
					has = append(has, i)
				}
			}
			tables += pieces
			if mine += len(has); len(has) == 0 {
				continue
			}
			begin := func(want []int, some *rand.Rand) *story {
				return &story{want: want, any: some, payer: c.payer, how: w.how, by: w.by, codec: w.codec, retry: w.retry, late: w.late, moves: w.moves,
					resets: c.resets, small: c.small, refunds: map[string][]*payment{}}
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				if pieces == 1 {
					playTable(t, begin, c.least)
					return
				}
				var played atomic.Int64
				t.Cleanup(func() { // after the pieces
					if n := played.Load(); len(has) == pieces && !t.Failed() && n < int64(c.least) {
						t.Errorf("%d stories, want at least %d", n, c.least)
					}
				})
				for _, i := range has {
					t.Run(fmt.Sprintf("piece %d of %d", i+1, pieces), func(t *testing.T) {
						t.Parallel()
						n := playPiece(t, begin, i, pieces)
						played.Add(int64(n))
						t.Logf("%d stories of %s, which has %d or more", n, name, c.least)
					})
				}
			})
		}
	}
	t.Logf("share %d of %d plays %d of %d tables", share.First+1, share.Of, mine, tables)
}
