package lives

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

const stepMoved = "payments-in-another-order" // some payments under one id, one of which the second attempt never sends

// The items that the calls pay. Each item is an input of its own, so a request of its own. The
// first one is the one that the second attempt never sends.
const (
	unsentItem = "A"
	otherItem  = "B"
	newItem    = "C"
)

// How a payment is made, and why the second attempt does not send it.
const (
	lateChild    = "a child whose time is over"
	lateDo       = "a Do whose time is over"
	refusedChild = "a child whose input the codec refuses"
	refusedDo    = "a Do whose input the codec refuses"
)

// refundOfOther is why nobody knows of a payment whether it was given back: a call that was never
// sent was, and that one is at the place where this payment was.
const refundOfOther = "a refund for a call that was never sent, at the place of this one"

var unsentWays = []string{lateChild, lateDo, refusedChild, refusedDo}

var movedStories = append([]string{
	"a payment that was never sent stands at another place than before", "it is given back, for what an earlier attempt did", "it gets a new key",
}, unsentWays...)

// moved is a life whose second attempt comes to its payments in another order, and does not send
// one of them. The caller hears that an earlier attempt did it, and may give that back. What it
// gave back, and what a new key is for, is told by what the call asked for, and never by what was at its
// place before.
type moved struct {
	journal.Codec
	m        *wordLife
	id       string           // of the step
	of       map[int][]string // the items, by attempt; later ones have those of the second
	way      string
	says     int  // what the bank says to the first request for the item that is not sent later
	backs    bool // the call that was not sent is given back
	newKey   bool // the operator asks for a new key for it
	isAsked  bool // and did
	refuses  bool // the codec takes no input now
	unsentAt string
	unsure   map[*charge]bool // the payments of which a careful word is allowed
	beside   map[*charge]bool // those of them that were at the place of the call that was given back
}

var (
	itemsBefore = [][]string{{unsentItem}, {unsentItem, otherItem}, {otherItem, unsentItem}}
	itemsAfter  = [][]string{{unsentItem}, {newItem, unsentItem}, {otherItem, unsentItem}, {unsentItem, otherItem}}
)

// moveUnsent makes the order one step of several payments. The seed names their order in the first
// two attempts, how they are made, what the first one hears, and what the flow and the operator do
// about the one that is not sent. That makes 576 orders.
func (m *wordLife) moveUnsent(seed int64) {
	says := []int{answers, madeUnheard, declines}
	draw := seedDraw(spread(seed, int64(len(itemsBefore)*len(itemsAfter)*len(unsentWays)*len(says)*2*2)))
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	b.steps[0] = wordStep{id: b.steps[0].id, what: stepMoved, goesOn: true}
	m.moved = &moved{
		Codec: codec.JSON(), m: m, id: b.steps[0].id, unsure: map[*charge]bool{}, beside: map[*charge]bool{},
		of:  map[int][]string{1: itemsBefore[draw(len(itemsBefore))], 2: itemsAfter[draw(len(itemsAfter))]},
		way: unsentWays[draw(len(unsentWays))], says: says[draw(len(says))], backs: draw(2) == 1, newKey: draw(2) == 1,
	}
	m.isScripted, m.named, m.next = true, 3, map[int]int{}
	if m.r.Intn(8) > 0 { // in the others the resets come in the second generation
		b.failsUntil(3)
	}
	m.say("payments: %v, then %v, by %s, which is given back %v, or gets a new key %v", m.moved.of[1], m.moved.of[2], m.moved.way, m.moved.backs, m.moved.newKey)
}

// Name is that of a codec that is not the plain one.
func (*moved) Name() string { return "picky" }

// Marshal refuses one input for good.
func (v *moved) Marshal(ctx context.Context, info journal.CodecInfo, x any) ([]byte, error) {
	if v.refuses && info.Run == v.m.id && info.Payload == journal.PayloadInput {
		v.refuses = false
		return nil, workflow.Permanent(errRefused)
	}
	return v.Codec.Marshal(ctx, info, x)
}

// payItems makes the payments of the step one after the other, and goes on when one fails.
func (v *moved) payItems(ctx workflow.Ctx, at place, s wordStep) (string, error) {
	items := v.of[min(at.attempt, 2)]
	if at.gen > 1 {
		items = []string{otherItem}
	}
	var all []string
	for i, item := range items {
		one := s.id
		if i > 0 { // the first has the name of the step, as undo and Standings are read (pathOf)
			one = fmt.Sprintf("%s#%d", s.id, i)
		}
		isUnsent := at.gen == 1 && at.attempt == 2 && item == unsentItem
		id, err := v.pay(ctx, at, one, item, isUnsent)
		if err == nil {
			all = append(all, id)
		}
		if isUnsent {
			if err := v.hears(ctx, at, one, err); err != nil {
				return strings.Join(all, " "), err
			}
		}
	}
	return strings.Join(all, " "), nil
}

// pay makes one payment, at the place that is called one.
func (v *moved) pay(ctx workflow.Ctx, at place, one, item string, isUnsent bool) (string, error) {
	m := v.m
	c := charge{path: at.at(one), run: at.run, what: stepMoved, desk: v.deskOf(item), gen: at.gen, try: at.attempt}
	isChild := v.way == lateChild || v.way == refusedChild
	if isChild {
		c.path += "/pay"
	}
	for _, o := range m.charges {
		// The doubt is about the payment, wherever it is made.
		if !isUnsent && o.desk == c.desk && o.gen == at.gen && !o.replaced && v.beside[o] {
			m.doubt(c.path, refundOfOther)
		}
	}
	act := bankAct{name: stepMoved, provider: provider{true, func(ctx context.Context, _ string) (string, error) {
		c.key = callKey(ctx)
		m.next[c.try] = answers
		if at.gen == 1 && at.attempt == 1 && item == unsentItem {
			m.next[c.try] = v.says
		}
		id, err := m.ask(c)
		for _, c := range m.charges {
			v.unsure[c] = v.unsure[c] || !c.told
		}
		return id, err
	}}}
	isLate := isUnsent && (v.way == lateChild || v.way == lateDo)
	v.refuses = isUnsent && !isLate
	defer func() { v.refuses = false }()
	if !isChild {
		var opts []workflow.CallOption
		if isLate {
			opts = append(opts, workflow.Timeout(-1))
		}
		return workflow.Do(ctx, v.id, act, item, opts...)
	}
	var opts []workflow.ChildOption
	if isLate {
		opts = append(opts, workflow.Timeout(-1))
	}
	if !isUnsent { // a child that is done is not asked again, and is known by its newest call all the same
		for _, o := range m.charges {
			if o.desk == c.desk && o.gen == at.gen && !o.replaced {
				v.takeDoubt(o, c.path)
				o.path = c.path
			}
		}
	}
	return workflow.Call(ctx, v.id, workflow.Define("pay-item", func(ctx workflow.Ctx, item string) (string, error) {
		info := workflow.Info(ctx)
		c.run = info.Ref.ID
		view, err := m.st.View(ctx, c.run)
		if err != nil {
			return "", err
		}
		c.try, c.gen = view.Attempt, view.Generation
		return workflow.Do(ctx, "pay", act, item)
	}), item, opts...)
}

// takeDoubt takes what nobody knows of a payment by a child to its next place: the child has the
// attempt without an answer still, and is called by that place from now on.
func (v *moved) takeDoubt(c *charge, to string) {
	m := v.m
	if c.path == to {
		return
	}
	if why := m.ever[c.path]; why != "" {
		m.ever[to] = why
	}
	if d, ok := m.doubts[c.path]; ok && d.key != "" && d.key == c.key { // the answer to the same request settles it there
		if was, ok := m.doubts[to]; !ok || was.key != "" { // one that nothing settles outlasts it
			m.doubts[to] = d
		}
		delete(m.doubts, c.path)
	}
}

// hears holds what the caller hears of the call that was not sent, and gives back what an
// earlier attempt did when the caller is told of it.
func (v *moved) hears(ctx workflow.Ctx, at place, one string, err error) error {
	m := v.m
	v.unsentAt = one
	m.count[v.way]++
	if v.of[1][0] != unsentItem || v.of[2][0] != unsentItem {
		m.count["a payment that was never sent stands at another place than before"]++
	}
	of := v.standing()
	isTold := err != nil && strings.Contains(err.Error(), "an earlier attempt")
	if len(of) > 0 && !isTold {
		m.lie("a call that was never sent does not say that an earlier attempt did it", "%s: %v", one, err)
	}
	if !isTold || !v.backs {
		return nil
	}
	call, ok := workflow.LastCall(ctx)
	if !ok {
		return errors.New("setting: there is no last call")
	}
	for _, c := range m.charges {
		if c.desk == v.desk() {
			v.unsure[c] = true // nothing was sent, so nobody is sure that the refund is of it
			m.doubt(c.path, "a refund for a call that was never sent")
		}
	}
	// The flow heard of the payment that was at this place before too, unless this attempt had
	// come to it already, so the refund may be of that one.
	here := slices.Index(v.of[2], unsentItem)
	if was := v.of[1]; here < len(was) && !slices.Contains(v.of[2][:here], was[here]) {
		for _, c := range m.charges {
			if c.desk == v.deskOf(was[here]) {
				v.unsure[c], v.beside[c] = true, true
				m.doubt(c.path, refundOfOther)
			}
		}
	}
	m.doubt(at.at(one), "a refund for a call that was never sent")
	m.count["it is given back, for what an earlier attempt did"]++
	refund := provider{true, func(ctx context.Context, _ string) (string, error) {
		yes := answers
		m.refundSays = &yes
		return m.giveBack(v.desk()+" "+callKey(ctx), at.at(one), v.standing)
	}}
	if _, err := workflow.Do(workflow.Compensating(ctx, call), v.id+"-back", bankAct{name: "refund", provider: refund}, unsentItem); err != nil {
		return err
	}
	for _, c := range m.charges {
		if c.desk == v.desk() && c.back > 0 && !slices.Contains(m.linked, c) {
			m.linked = append(m.linked, c)
		}
	}
	return nil
}

// deskOf is where an item is paid, and desk is that of the one that was not sent.
func (v *moved) deskOf(item string) string { return fmt.Sprintf("%s, item %s", v.id, item) }
func (v *moved) desk() string              { return v.deskOf(unsentItem) }

// standing are the payments of the item that was not sent.
func (v *moved) standing() []*charge {
	return slices.DeleteFunc(v.m.current(""), func(c *charge) bool { return c.desk != v.desk() || c.gen > 1 })
}

// request is the reset that asks for a new key for the call that was not sent.
func (v *moved) request(view journal.View) (journal.ResetRequest, bool) {
	if !v.newKey || v.isAsked || v.unsentAt == "" || view.Generation > 1 || view.Attempt != 2 {
		return journal.ResetRequest{}, false
	}
	v.isAsked = true
	late := v.unsentAt
	if !strings.Contains(late, "#") {
		late += "#0"
	}
	return journal.ResetRequest{From: v.id + "#0", NextKey: []string{late}}, true
}

// hold holds the answer to that request: the new key is for what the call asked for, whatever
// was at its place before.
func (v *moved) hold(req journal.ResetRequest, err error) (after func()) {
	m := v.m
	m.count["it gets a new key"]++
	if errors.Is(err, workflow.ErrMisuse) && slices.ContainsFunc(m.charges, func(c *charge) bool { return c.desk == v.desk() }) {
		if _, plain := journal.PlanReset(m.view(), journal.ResetRequest{From: req.From}, m.read); plain == nil {
			m.lie("the plan refuses a new key for a call that an earlier attempt made", "%s: %v", req.NextKey, err)
		}
	}
	paid := func() (n int) {
		for _, c := range m.charges {
			if c.desk == v.desk() {
				n++
			}
		}
		return n
	}
	before, died := paid(), m.count["a process died"]
	return func() {
		if err == nil && before > 0 && died == m.count["a process died"] && paid() == before {
			m.lie("a payment was to have a new key, and was not made with it", "%s", req.NextKey)
		}
	}
}

// replaces marks what the new key replaces: the item, and nothing else that was at the place.
func (v *moved) replaces(req journal.ResetRequest) {
	if v == nil || !v.isAsked || len(req.NextKey) != 1 || v.m.view().Attempt != 2 {
		return
	}
	for _, c := range v.m.charges {
		c.replaced = c.desk == v.desk()
	}
}

// holdClear holds that nobody is careful about a payment that is clear. The name of its call may be
// that of another payment now, so each is told by its place in the history.
func (v *moved) holdClear(all []journal.Standing) {
	if v == nil || v.m.fault != "" || v.m.pruned || v.m.count["a process died"] > 0 || v.m.count["undone in between"] > 0 {
		return
	}
	m := v.m
	of := func(id agree.TryID) *charge {
		for _, c := range m.charges {
			if c.what == stepMoved && c.back == 0 && !c.replaced && !v.unsure[c] && c.run == id.Run && c.gen == id.Generation &&
				(strings.HasSuffix(c.path, "/pay") || slices.Contains(c.at, attemptPath(id.Attempt, pathOf(id.Key)))) {
				return c
			}
		}
		return nil
	}
	for _, s := range all {
		if c := of(agree.TryID{Run: s.Run, Generation: s.Generation, Attempt: s.Attempt, Key: s.Record.Key}); c != nil && (s.Word != "" || !s.Done) {
			m.lie("Standings is careful about a payment that is clear", "%s, at %s; it says %s", c.desk, c.path, wordsOn(all))
			return
		}
	}
	_, err := undo.Plan(bg, m.coded(m.st), m.id, m.actions())
	var left *undo.NotCoveredError
	if !errors.As(err, &left) {
		return
	}
	tries, err := m.readers().Tries(bg, left.Keys)
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, id := range tries {
		if c := of(id); c != nil {
			m.lie("undo asks a person about a payment that is clear", "%s, at %s; it says %v", c.desk, c.path, left)
			return
		}
	}
}
