package lives

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// What is done to one run of a chain while the chain stands as changed. Each comes to a run that
// stands so, and to one above or below it.
const (
	onUndo   = "undo"
	onCancel = "cancel"
	onResume = "resume"
	onReset  = "reset"
	onMove   = "move"
	onSignal = "signal"
	onPrune  = "prune" // of the whole store
	onRevert = "the old release comes back"
)

var allOnChanged = []string{onUndo, onCancel, onResume, onReset, onMove, onSignal, onPrune, onRevert}

// What a run does about the end of its child that is no result.
const (
	reactsNot      = "fails"
	reactsOther    = "goes another way"
	reactsOwnBack  = "gives its charge back"
	reactsKidsBack = "gives back what its child paid"
)

const (
	cancelFrees      = "a cancel of a changed child lets the run above go on"
	cancelBelow      = "a changed child of an undone run was cancelled"
	cancelBelowThree = "a changed child of an undone run was cancelled, two runs above it"
	cancelAlone      = "a changed child was undone alone, and then cancelled"
)

// ChangedStories are what some life of a thousand must have come to.
func ChangedStories() []string {
	out := []string{cancelFrees, cancelBelow, cancelBelowThree, cancelAlone}
	for _, deed := range allOnChanged {
		if deed != onPrune && deed != onRevert {
			out = append(out, "of a changed run: "+deed)
		}
	}
	return append(out, onPrune, onRevert)
}

// link is one run of the chain: it makes a label, may charge, and calls the next one, or waits for
// a signal when it is the last.
type link struct {
	pays    bool
	reacts  string
	label   string // the id of its first call: a release gives it another one
	version int
}

// chainPaid is one charge of the chain.
type chainPaid struct {
	key    string
	path   string // of the call that made it
	run    workflow.RunID
	byUndo bool
	back   int
	isGone bool // a prune deleted the run that made it and the first run of that chain: no history tells of it
}

// changedLife is one life of a chain of runs of which a release changes one. It holds the library
// to one rule: what undo gave back is built on by nobody, and given back by nobody again.
type changedLife struct {
	testing.TB
	st       WordStore
	r        *rand.Rand
	id       workflow.RunID
	chain    []*link
	paid     []*chainPaid
	refunds  map[string]bool // by key
	undone   map[agree.TryID]bool
	aloneOf  workflow.RunID // the run below the first that was undone by itself last
	isPruned bool
	log      []string
	fault    string
	how      string
	count    map[string]int
}

// Changed is the life that seed names of a chain of two or three runs, whose store must not know
// run yet.
func Changed(t testing.TB, st WordStore, run workflow.RunID, seed int64) Life {
	r := rand.New(rand.NewSource(seed))
	m := &changedLife{TB: t, st: st, r: r, id: run, refunds: map[string]bool{}, undone: map[agree.TryID]bool{}, count: map[string]int{}}
	for range 2 + r.Intn(2) {
		m.chain = append(m.chain, &link{
			pays: r.Intn(3) > 0, reacts: pick(r, reactsNot, reactsOther, reactsOwnBack, reactsKidsBack), label: "label", version: 1,
		})
	}
	if len(m.chain) == 3 && r.Intn(3) == 0 { // an undo of the first run then marks no other
		m.chain[0].pays, m.chain[1].pays, m.chain[2].pays = true, false, false
	}
	for i, l := range m.chain {
		m.say("seed %d: run %d pays %v, and %s", seed, i, l.pays, l.reacts)
	}
	m.play()
	changes := r.Intn(len(m.chain))
	if r.Intn(3) > 0 {
		changes = len(m.chain) - 1
	}
	m.chain[changes].label = "sticker"
	m.say("a release changes run %d", changes)
	m.play()
	if s := m.view(m.id).Status; s != journal.RunChanged {
		m.lie("a run does not stand as changed after a release that renamed a call", "the first one is %s", s)
	}
	for n := range 5 {
		if m.fault != "" || m.view(m.id).Run == "" { // pruned
			break
		}
		deed := pick(r, allOnChanged...)
		if n == 0 && r.Intn(2) == 0 {
			deed = onUndo
		}
		m.does(deed, r.Intn(len(m.chain)), changes)
		m.holdMarks()
		if s := m.view(m.id).Status; s == journal.RunQueued || r.Intn(3) == 0 { // a worker takes what is due, or a person resumes it
			m.play()
			m.holdMarks()
		}
	}
	m.settle()
	life := Life{Log: m.log, Count: m.count}
	if m.fault != "" {
		m.count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

func (m *changedLife) say(format string, a ...any) { m.log = append(m.log, fmt.Sprintf(format, a...)) }

func (m *changedLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

// view is the run, or an empty one when the store has none.
func (m *changedLife) view(id workflow.RunID) journal.View {
	v, err := m.st.View(bg, id)
	if err != nil && !errors.Is(err, journal.ErrNotFound) {
		m.Fatal(err, m.log)
	}
	return v
}

// runs are those of the chain as it is now, from the first on, until one is missing.
func (m *changedLife) runs() []journal.View {
	out := []journal.View{m.view(m.id)}
	for range m.chain[1:] {
		v := m.view(childOf(out[len(out)-1]))
		if v.Run == "" {
			break
		}
		out = append(out, v)
	}
	return out
}

// childOf is the child that the call of this attempt started, "" for none.
func childOf(v journal.View) (run workflow.RunID) {
	for _, l := range v.Children {
		if l.Record == "next#0" {
			run = l.Run
		}
	}
	return run
}

// play is a pass of the whole chain: a worker's when the first run is due, else a person's resume.
func (m *changedLife) play() {
	_, err := workflow.RunInline(bg, m.flow(0), "", workflow.Store(m.st), workflow.Clock(m.st.Clock), workflow.RunIDOf(m.id))
	m.say("the first run is played, and is %s: %v", m.view(m.id).Status, err)
}

// flow is the code of the run as it is released now.
func (m *changedLife) flow(i int) workflow.Flow[string, string] {
	l := *m.chain[i]
	opts := []workflow.DefineOption{workflow.Version(l.version)}
	var next workflow.Flow[string, string]
	if i+1 < len(m.chain) {
		next = m.flow(i + 1)
	} else {
		opts = append(opts, workflow.Accepts(isYes))
	}
	return workflow.Define("chain-"+strconv.Itoa(i), func(ctx workflow.Ctx, above string) (string, error) {
		if _, err := workflow.Run(ctx, l.label, func(context.Context) (string, error) { return "ok", nil }); err != nil {
			return "", err
		}
		var own workflow.CallRef
		paid := above // the charges that this run builds on
		if l.pays {
			id, err := workflow.Do(ctx, "card", m.act("charge", m.chargeOf(workflow.Info(ctx).Ref.ID, strings.Repeat("next/", i)+"card")), above)
			if err != nil {
				return "", err
			}
			own, _ = workflow.LastCall(ctx)
			paid += id + " "
		}
		if i+1 == len(m.chain) {
			return workflow.Wait(ctx, "sent", isYes)
		}
		out, err := workflow.Call(ctx, "next", next, paid)
		if err == nil {
			return out, nil
		}
		kid, _ := workflow.LastCall(ctx)
		var back error
		switch {
		case l.reacts == reactsOther:
			return workflow.Do(ctx, "pickup", m.act("pickup", m.pickup), paid)
		case l.reacts == reactsOwnBack && l.pays:
			_, back = workflow.Do(workflow.Compensating(ctx, own), "refund", m.act("refund", m.refund), strings.TrimPrefix(paid, above))
		case l.reacts == reactsKidsBack:
			run := childOf(m.view(workflow.Info(ctx).Ref.ID))
			_, back = workflow.Do(workflow.Compensating(ctx, kid), "refund-next", m.act("refund", func(ctx context.Context, of string) (string, error) {
				return m.refund(ctx, m.paidBelow(workflow.RunID(of)))
			}), string(run))
		}
		return "", errors.Join(err, back)
	}, opts...)
}

func (m *changedLife) act(name string, fn func(context.Context, string) (string, error)) bankAct {
	return bankAct{name: name, provider: provider{true, fn}}
}

// ids are the charges of a text that names them.
func (m *changedLife) ids(text string) (out []*chainPaid) {
	for _, id := range strings.Fields(text) {
		i, err := strconv.Atoi(id)
		if err != nil {
			m.Fatal(err, m.log)
		}
		out = append(out, m.paid[i])
	}
	return out
}

// holdPaid holds that nobody does more for charges that undo gave back.
func (m *changedLife) holdPaid(what, paid string) {
	if slices.ContainsFunc(m.ids(paid), func(c *chainPaid) bool { return c.byUndo }) {
		m.lie("a run goes on over a charge that undo gave back", "%s over %s", what, paid)
	}
}

// chargeOf is the charge that the call at the path makes.
func (m *changedLife) chargeOf(run workflow.RunID, path string) func(context.Context, string) (string, error) {
	return func(ctx context.Context, above string) (string, error) { return m.charge(ctx, run, path, above) }
}

func (m *changedLife) charge(ctx context.Context, run workflow.RunID, path, above string) (string, error) {
	m.holdPaid("a charge", above)
	key := callKey(ctx)
	i := slices.IndexFunc(m.paid, func(c *chainPaid) bool { return c.key == key })
	if i < 0 {
		i, m.paid = len(m.paid), append(m.paid, &chainPaid{key: key, path: path, run: run})
	}
	m.say("  charge %d", i)
	m.holdPaid("the same charge", strconv.Itoa(i))
	return strconv.Itoa(i), nil
}

func (m *changedLife) pickup(ctx context.Context, paid string) (string, error) {
	_ = callKey(ctx)
	m.say("  a pickup for the charges %s", paid)
	m.holdPaid("a pickup", paid)
	return "picked up", nil
}

func (m *changedLife) refund(ctx context.Context, paid string) (string, error) {
	key := callKey(ctx)
	if m.refunds[key] {
		return "back", nil
	}
	m.refunds[key] = true
	for _, c := range m.ids(paid) {
		m.giveBack(c, "a run")
	}
	return "back", nil
}

func (m *changedLife) giveBack(c *chainPaid, who string) {
	c.back++
	i := slices.Index(m.paid, c)
	m.say("  %s gives charge %d back", who, i)
	if c.back > 1 {
		m.lie("a charge was given back twice", "charge %d, the last time by %s", i, who)
	}
}

// paidBelow are the charges that the run and those below it made in their current attempts, but for
// those that a run gave back itself.
func (m *changedLife) paidBelow(run workflow.RunID) (out string) {
	v := m.view(run)
	for _, r := range v.Records {
		var id string
		if r.ID != "card" || r.Status != journal.StatusDone {
			continue
		}
		if err := json.Unmarshal(r.Output, &id); err != nil {
			m.Fatal(err, m.log)
		}
		if c := m.ids(id)[0]; c.back == 0 || c.byUndo {
			out += id + " "
		}
	}
	if kid := childOf(v); kid != "" {
		out += m.paidBelow(kid)
	}
	return out
}

// chainUndo gives back what an action of the chain did.
type chainUndo struct {
	name string
	m    *changedLife
}

func (u chainUndo) Name() string                              { return u.name }
func (chainUndo) CanUndo() bool                               { return true }
func (chainUndo) Run(context.Context, string) (string, error) { return "", errors.ErrUnsupported }
func (u chainUndo) Undo(ctx context.Context, _, id string) error {
	if key := callKey(ctx); u.name == "charge" && !u.m.refunds[key] {
		u.m.refunds[key] = true
		c := u.m.ids(id)[0]
		c.byUndo = true
		u.m.giveBack(c, "undo")
	}
	return nil
}

func (m *changedLife) actions() (actions []undo.Action) {
	for _, name := range []string{"charge", "pickup"} {
		a, ok := undo.Undoable[string, string](chainUndo{name, m})
		if !ok {
			m.Fatal("the action has no undo")
		}
		actions = append(actions, a)
	}
	return actions
}

func (m *changedLife) undoes(run workflow.RunID, opts ...undo.Option) (undo.Result, error) {
	res, err := undo.Run(bg, m.st, run, m.actions(), opts...)
	if len(res.Undone) > 0 {
		readers := m.readers()
		readers.Run = run
		tries, err := readers.Tries(bg, res.Undone)
		if err != nil {
			m.Fatal(err, m.log)
		}
		for _, id := range tries {
			m.undone[id] = true
		}
	}
	return res, err
}

func (m *changedLife) readers() agree.Readers {
	return agree.Readers{Store: m.st, Run: m.id, Actions: m.actions(), Undone: m.undone}
}

// holdReaders asks all who read the history of the chain: no two may contradict one another.
func (m *changedLife) holdReaders() {
	report, err := m.readers().Contradict(bg)
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, c := range report.Found {
		m.lie(c.Kind, "%s", c.How)
	}
	for _, who := range report.Asked {
		m.count[who]++
	}
}

// does is one deed, to run i of the chain. changed is the one that the release changed.
func (m *changedLife) does(deed string, i, changed int) {
	runs := m.runs()
	i = min(i, len(runs)-1)
	v, l := runs[i], m.chain[i]
	m.say("%s, run %d, which is %s", deed, i, v.Status)
	if v.Run == "" {
		return
	}
	var err error
	switch deed {
	case onUndo:
		var res undo.Result
		if res, err = m.undoes(v.Run); i > 0 && len(res.Undone) > 0 {
			m.aloneOf = v.Run
		}
	case onCancel:
		err = m.cancels(runs, i, i == changed)
	case onResume:
		err = m.goesOn(v, i)
	case onReset:
		err = m.goesOn(v, i, m.resetOf(v)...)
	case onMove:
		if err = m.st.Move(v.Run, 2); err == nil {
			l.version, l.label = 2, "label" // the body of version 2 fits what is saved
		}
	case onSignal:
		_, err = m.st.Deliver(bg, v.Run, journal.Record{ID: isYes.Name(), Output: []byte(`"go"`), DeliveryID: "word", At: m.st.Clock.Now()})
	case onPrune:
		m.isPruned = true
		if err := m.st.Prune(m.st.Clock.Now().Add(time.Hour), allRuns); err != nil {
			m.Fatal(err, m.log)
		}
		m.noteGone()
	case onRevert:
		m.chain[changed].label = "label"
	}
	m.say("  answer: %v", err)
	m.count[deed]++
	if v.Status == journal.RunChanged {
		m.count["of a changed run: "+deed]++
	}
}

// noteGone marks the charges of a chain that a prune just deleted whole. The same start then makes a new run
// with the id of the first, and an undo of that one cannot know of them. While the first run is there, undo
// has to name what each run below it did, also when that run is gone.
func (m *changedLife) noteGone() {
	if m.view(m.id).Run != "" {
		return
	}
	maps.DeleteFunc(m.undone, func(id agree.TryID, _ bool) bool { return id.Run == m.id }) // the calls of the new run have the same names
	for i, c := range m.paid {
		if !c.isGone && m.view(c.run).Run == "" {
			c.isGone = true
			m.say("  charge %d is of a chain that is deleted whole", i)
		}
	}
}

// goesOn plays one run of the chain by itself.
func (m *changedLife) goesOn(v journal.View, i int, more ...workflow.InlineOption) error {
	var in string
	if err := json.Unmarshal(v.Input, &in); err != nil {
		m.Fatal(err, m.log)
	}
	opts := append(more, workflow.Store(m.st), workflow.Clock(m.st.Clock), workflow.RunIDOf(v.Run))
	_, err := workflow.RunInline(bg, m.flow(i), in, opts...)
	return err
}

// resetOf is a reset from any call, half of the time with a new key for each call that it makes again.
func (m *changedLife) resetOf(v journal.View) []workflow.InlineOption {
	from := pick(m.r, namesOfCalls(v)...)
	opts := []workflow.InlineOption{workflow.ResetFrom(from)}
	if m.r.Intn(2) == 0 {
		return opts
	}
	var keys []string
	for _, r := range v.Records {
		isLater := len(keys) > 0 || r.Key == from
		if isLater && r.Compensates == "" && (r.Kind == journal.KindDo || r.Kind == journal.KindCall) || r.Key == from {
			keys = append(keys, r.Key)
		}
	}
	m.say("  from %s, with new keys for %v", from, keys)
	return append(opts, workflow.NextKey(keys...))
}

// cancels asks run i to stop. One that stands as changed ends at once, and holds the runs above no
// longer: they go on when nothing was undone, and else stay as they are. isCause says that it is
// the run with the change.
func (m *changedLife) cancels(runs []journal.View, i int, isCause bool) error {
	v := runs[i]
	if err := m.st.Cancel(v.Run); err != nil {
		if !v.Status.Ended() {
			m.lie("a run that has not ended cannot be cancelled", "run %d was %s: %v", i, v.Status, err)
		}
		return err
	}
	if i == 0 || v.Status != journal.RunChanged || runs[i-1].Status != journal.RunChanged {
		return nil
	}
	isUndone := slices.ContainsFunc(runs[:i+1], func(v journal.View) bool { return holds(v) })
	isFirst := !slices.ContainsFunc(runs, func(v journal.View) bool { return v.Attempt > 1 }) // a later one may have stopped for more
	above := m.view(runs[i-1].Run)
	if !isUndone {
		if isCause && isFirst && above.Status.Stopped() {
			m.lie("the run above a changed child that was cancelled does not go on, and nothing was undone", "it is %s", above.Status)
		}
		m.count[cancelFrees]++
		return nil
	}
	form := cancelBelow
	switch {
	case m.aloneOf == v.Run:
		form = cancelAlone
	case i > 1 && !holds(runs[i-1]):
		form = cancelBelowThree
	}
	m.count[form]++
	if !above.Status.Stopped() {
		m.lie(form+", and the run above goes on", "run %d is %s", i-1, above.Status)
	}
	return nil
}

// holds reports whether an undo holds the run.
func holds(v journal.View) bool {
	_, is := v.UndoHolds()
	return is
}

// holdMarks holds that no run goes on that an undo marked.
func (m *changedLife) holdMarks() {
	for i, v := range m.runs() {
		if holds(v) && !v.Status.Stopped() {
			m.lie("a run that undo gave back from goes on", "run %d is %s", i, v.Status)
		}
	}
}

// isUnder reports whether undo names the charge: its call, or a run above it that is gone.
func (c *chainPaid) isUnder(name string) bool {
	at := pathOf(name)
	return c.path == at || agree.IsBelow(c.path, at)
}

// settle undoes the whole chain in the end, when it stopped. A person gives back what undo names.
func (m *changedLife) settle() {
	if m.fault != "" || m.view(m.id).Run == "" { // pruned, with all below it
		return
	}
	if m.isPruned {
		m.count["a chain of which a prune left something was undone in the end"]++
	}
	if !m.view(m.id).Status.Stopped() {
		m.say("the first run is cancelled: %v", m.st.Cancel(m.id))
		m.play()
	}
	if m.holdReaders(); m.fault != "" {
		return
	}
	res, err := m.undoes(m.id)
	var left *undo.NotCoveredError
	var names []string
	if errors.As(err, &left) {
		names = left.Keys
		res, err = m.undoes(m.id, undo.Skip(names...))
	}
	m.say("undo at the end: %v, by hand %v: %v", res.Undone, names, err)
	if errors.Is(err, undo.ErrNotStopped) {
		m.count["a run of the chain is at work in the end"]++
		return
	}
	if err != nil {
		m.lie("undo of a chain does not go through", "%v", err)
		return
	}
	m.count["a chain was undone in the end"]++
	for i, c := range m.paid {
		if c.back > 0 || slices.ContainsFunc(names, func(name string) bool { return c.isUnder(name) }) {
			continue
		}
		if c.isGone {
			m.count["a charge stands of a chain that a prune deleted whole, and a new chain was undone"]++
		} else {
			m.lie("undo is through, and a charge of the chain stands that it does not name",
				"charge %d of %s; by hand %v, given back before %v", i, c.path, names, res.GivenBack)
		}
	}
}
