package lives

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// What a run of the tree is to the order, when something is done to it alone.
const (
	isOrder    = "the order"
	isBuiltOn  = "a run that the order builds on"
	isReplaced = "a run that another one replaced"
)

const (
	replacedByKey    = "a call is made by a new child, and the old one stays"
	goesOnOverOther  = "the order goes on after an undo of a replaced child alone"
	heldOverRefunded = "the order is held after an undo of the child that it builds on"
	shipsInTheEnd    = "the goods go out"
	againAfterUndo   = "a replaced child starts again after an undo of the one in its place"
)

// ReplacedStories are what some life of a thousand must have come to.
func ReplacedStories() []string {
	out := []string{replacedByKey, goesOnOverOther, heldOverRefunded, shipsInTheEnd, againAfterUndo}
	for _, deed := range []string{onUndo, onReset, onResume} {
		for _, of := range []string{isOrder, isBuiltOn, isReplaced} {
			if deed != onResume || of == isOrder { // a child that is done goes on no more
				out = append(out, deed+" of "+of)
			}
		}
	}
	return out
}

// treePaid is one charge. by is the run that made it.
type treePaid struct {
	key    string
	by     workflow.RunID
	byUndo bool
	back   int
}

// replacedLife is one life of an order whose payment is made by the order itself, by a child or by
// a child of that one, and whose goods cannot go out yet. Calls are made again under new keys, so
// that several runs share the place of one. What an undo did to one of them is said of no other.
type replacedLife struct {
	testing.TB
	st      WordStore
	r       *rand.Rand
	id      workflow.RunID
	depth   int  // how many runs are between the order and the charge
	stops   bool // the body itself stops before the van, else the van refuses
	isReady bool // the goods may go out
	shipped int
	paid    []*treePaid
	refunds map[string]bool
	above   map[workflow.RunID]workflow.RunID // the parent of each run
	all     []workflow.RunID                  // every run, as they came
	undone  map[agree.TryID]bool
	log     []string
	fault   string
	how     string
	count   map[string]int
}

// Replaced is the life that seed names of an order whose payment is replaced and undone in parts.
// The store must not know run yet.
func Replaced(t testing.TB, st WordStore, run workflow.RunID, seed int64) Life {
	r := rand.New(rand.NewSource(seed))
	m := &replacedLife{
		TB: t, st: st, r: r, id: run, depth: r.Intn(3), stops: r.Intn(2) == 0,
		refunds: map[string]bool{}, above: map[workflow.RunID]workflow.RunID{}, undone: map[agree.TryID]bool{}, count: map[string]int{},
	}
	m.say("seed %d: %d runs between the order and the charge, the body stops by itself %v", seed, m.depth, m.stops)
	m.does(onResume, run)
	m.reset(run, "pay#0", true)
	for range 6 {
		if m.fault != "" || m.shipped > 0 {
			break
		}
		m.isReady = m.isReady || r.Intn(4) == 0
		of := run
		if r.Intn(2) == 0 {
			of = pick(r, m.all...)
		}
		m.does(pick(r, onUndo, onReset, onResume), of)
		m.agrees()
	}
	m.settle()
	life := Life{Log: m.log, Count: m.count}
	if m.fault != "" {
		m.count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

func (m *replacedLife) say(format string, a ...any) { m.log = append(m.log, fmt.Sprintf(format, a...)) }

func (m *replacedLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

// view is the run, or an empty one when the store has none.
func (m *replacedLife) view(id workflow.RunID) journal.View {
	v, err := m.st.View(bg, id)
	if err != nil && !errors.Is(err, journal.ErrNotFound) {
		m.Fatal(err, m.log)
	}
	return v
}

// flow is a run with n runs between it and the charge. The input is the id of the run above.
func (m *replacedLife) flow(n int) workflow.Flow[string, string] {
	return workflow.Define(fmt.Sprintf("tree-%d-%d", m.depth, n), func(ctx workflow.Ctx, above string) (string, error) {
		own := workflow.Info(ctx).Ref.ID
		if !slices.Contains(m.all, own) {
			m.all, m.above[own] = append(m.all, own), workflow.RunID(above)
		}
		var err error
		if n == 0 {
			_, err = workflow.Do(ctx, "pay", m.act("charge", func(ctx context.Context, _ string) (string, error) { return m.charge(ctx, own) }), "10")
		} else {
			_, err = workflow.Call(ctx, "pay", m.flow(n-1), string(own))
		}
		if err != nil || above != "" {
			return "paid", err
		}
		if m.stops && !m.isReady {
			return "", workflow.Permanent(errors.New("no driver yet"))
		}
		return workflow.Do(ctx, "van", m.act("van", m.van), "box")
	})
}

func (m *replacedLife) act(name string, fn func(context.Context, string) (string, error)) bankAct {
	return bankAct{name: name, provider: provider{true, fn}}
}

func (m *replacedLife) charge(ctx context.Context, by workflow.RunID) (string, error) {
	key := callKey(ctx)
	i := slices.IndexFunc(m.paid, func(c *treePaid) bool { return c.key == key })
	if i < 0 {
		i, m.paid = len(m.paid), append(m.paid, &treePaid{key: key, by: by})
	}
	m.say("  charge %d, by run %d", i, m.number(by))
	if m.paid[i].byUndo {
		m.lie("a charge goes out again under a key that undo gave back", "charge %d", i)
	}
	return strconv.Itoa(i), nil
}

func (m *replacedLife) van(ctx context.Context, _ string) (string, error) {
	_ = callKey(ctx)
	if !m.isReady {
		return "", errNo
	}
	i := m.buildsOn(m.id)
	m.say("  the goods go out over charge %d", i)
	m.shipped++
	m.count[shipsInTheEnd]++
	if i < 0 || m.paid[i].byUndo {
		m.lie("the goods go out, and undo gave back the charge that the order builds on", "charge %d", i)
	}
	return "sent", nil
}

func (m *replacedLife) number(run workflow.RunID) int { return slices.Index(m.all, run) }

// kidOf is the child that the payment of this attempt started, "" for none.
func kidOf(v journal.View) (run workflow.RunID) {
	for _, l := range v.Children {
		if l.Record == "pay#0" {
			run = l.Run
		}
	}
	return run
}

// buildsOn is the charge that the current attempt of the run builds on, -1 for none.
func (m *replacedLife) buildsOn(run workflow.RunID) int {
	v := m.view(run)
	if kid := kidOf(v); kid != "" {
		return m.buildsOn(kid)
	}
	for _, r := range v.Records {
		var id string
		if r.Key == "pay#0" && r.Kind == journal.KindDo && r.Status == journal.StatusDone {
			if err := json.Unmarshal(r.Output, &id); err != nil {
				m.Fatal(err, m.log)
			}
			i, _ := strconv.Atoi(id)
			return i
		}
	}
	return -1
}

// isTouched reports whether an undo gave back anything that the payment of the run made, in the
// child of now or below it, or under the key of now.
func (m *replacedLife) isTouched(run workflow.RunID) bool {
	kid := kidOf(m.view(run))
	if kid == "" {
		i := m.buildsOn(run)
		return i < 0 || m.paid[i].byUndo
	}
	return slices.ContainsFunc(m.paid, func(c *treePaid) bool {
		for at := c.by; c.byUndo && at != ""; at = m.above[at] {
			if at == kid {
				return true
			}
		}
		return false
	})
}

// role is what the run is to the order now.
func (m *replacedLife) role(run workflow.RunID) string {
	if run == m.id {
		return isOrder
	}
	for at := kidOf(m.view(m.id)); at != ""; at = kidOf(m.view(at)) {
		if at == run {
			return isBuiltOn
		}
	}
	return isReplaced
}

// does is one deed, to one run of the tree.
func (m *replacedLife) does(deed string, run workflow.RunID) {
	role := m.role(run)
	switch deed {
	case onUndo:
		m.count[deed+" of "+role]++
		res, err := undo.Run(bg, m.st, run, m.actions())
		m.say("undo of run %d, %s: %v, %v", m.number(run), role, res.Undone, err)
		if err != nil {
			m.lie("undo of a run that stopped does not go through", "%v", err)
		}
		m.note(run, res.Undone)
		if role == isReplaced && len(res.Undone) > 0 && !m.isTouched(m.id) {
			m.count["undo of a replaced child alone"]++
		}
	case onResume:
		if len(m.all) > 0 && run != m.id {
			return // it is done
		}
		m.goesOn(deed, run)
	case onReset:
		from := "pay#0"
		if run == m.id && m.r.Intn(2) == 0 && !m.stops {
			from = "van#0"
		}
		m.reset(run, from, from == "pay#0" && m.r.Intn(2) == 0)
	}
}

func (m *replacedLife) reset(run workflow.RunID, from string, isNew bool) {
	opts := []workflow.InlineOption{workflow.ResetFrom(from)}
	deed := "a reset from " + from
	if isNew {
		opts, deed = append(opts, workflow.NextKey(from)), deed+" with a new key"
	}
	m.count[onReset+" of "+m.role(run)]++
	if i := m.buildsOn(m.id); m.role(run) == isReplaced && i >= 0 && m.paid[i].byUndo {
		m.count[againAfterUndo]++
	}
	runs := len(m.all)
	m.goesOn(deed, run, opts...)
	if len(m.all) > runs {
		m.count[replacedByKey]++
	}
}

// goesOn plays the run alone, from where it stands or by a reset, and holds the answer to the bank.
func (m *replacedLife) goesOn(deed string, run workflow.RunID, opts ...workflow.InlineOption) {
	v, role := m.view(run), m.role(run)
	isFirst := v.Run == ""
	var in string
	if !isFirst {
		if err := json.Unmarshal(v.Input, &in); err != nil {
			m.Fatal(err, m.log)
		}
	}
	n := m.depth
	for at := m.above[run]; at != ""; at = m.above[at] {
		n--
	}
	builds, isTouched := -1, false
	if !isFirst {
		builds, isTouched = m.buildsOn(run), m.isTouched(run)
	}
	isNew := len(opts) > 1
	wasUndone := slices.ContainsFunc(m.paid, func(c *treePaid) bool { return c.byUndo })
	m.say("%s of run %d, %s", deed, m.number(run), role)
	opts = append(opts, workflow.Store(m.st), workflow.Clock(m.st.Clock), workflow.RunIDOf(run))
	_, err := workflow.RunInline(bg, m.flow(n), in, opts...)
	m.say("  answer: %v", err)
	var no *journal.ForwardError
	isHeld := errors.As(err, &no) && no.Run == run && strings.Contains(err.Error(), "undo")
	if isFirst {
		return
	}
	if deed == onResume {
		m.count[onResume+" of "+role]++
	}
	isBack := builds >= 0 && m.paid[builds].byUndo
	switch {
	case isHeld && role == isOrder && !isTouched:
		m.lie("the order is held for an undo of a run that it does not build on", "it builds on charge %d", builds)
	case isHeld && isBack:
		m.count[heldOverRefunded]++
	case !isHeld && isBack && !isNew && m.fault == "" && role == isOrder:
		m.lie("the order goes on over a charge that undo gave back", "charge %d", builds)
	case !isHeld && !isTouched && wasUndone && role == isOrder:
		m.count[goesOnOverOther]++
	}
}

// treeUndo gives back what an action of the tree did.
type treeUndo struct {
	name string
	m    *replacedLife
}

func (u treeUndo) Name() string                              { return u.name }
func (treeUndo) CanUndo() bool                               { return true }
func (treeUndo) Run(context.Context, string) (string, error) { return "", errors.ErrUnsupported }
func (u treeUndo) Undo(ctx context.Context, _, id string) error {
	key := callKey(ctx)
	if u.name != "charge" || u.m.refunds[key] {
		return nil
	}
	i, err := strconv.Atoi(id)
	if err != nil {
		return err
	}
	u.m.refunds[key] = true
	c := u.m.paid[i]
	c.byUndo, c.back = true, c.back+1
	u.m.say("  undo gives charge %d back", i)
	if c.back > 1 {
		u.m.lie("undo gives a charge back twice", "charge %d", i)
	}
	return nil
}

func (m *replacedLife) actions() []undo.Action {
	var actions []undo.Action
	for _, name := range []string{"charge", "van"} {
		a, ok := undo.Undoable[string, string](treeUndo{name, m})
		if !ok {
			m.Fatal("the action has no undo")
		}
		actions = append(actions, a)
	}
	return actions
}

func (m *replacedLife) readers(run workflow.RunID) agree.Readers {
	return agree.Readers{Store: m.st, Run: run, Actions: m.actions(), Undone: m.undone}
}

// note keeps which calls an undo gave back.
func (m *replacedLife) note(run workflow.RunID, names []string) {
	if len(names) == 0 {
		return
	}
	tries, err := m.readers(run).Tries(bg, names)
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, id := range tries {
		m.undone[id] = true
	}
}

// agrees asks all who read the history of the order, and of each run below it.
func (m *replacedLife) agrees() {
	for _, run := range m.all {
		if m.fault != "" {
			return
		}
		rep, err := m.readers(run).Contradict(bg)
		if err != nil {
			m.Fatal(err, m.log)
		}
		for _, c := range rep.Found {
			m.lie(c.Kind, "of run %d: %s", m.number(run), c.How)
		}
	}
}

// settle undoes the whole order in the end: each charge is back then, once.
func (m *replacedLife) settle() {
	if m.fault != "" {
		return
	}
	res, err := undo.Run(bg, m.st, m.id, m.actions())
	m.say("undo at the end: %v, %v", res.Undone, err)
	if err != nil {
		m.lie("undo of the whole order does not go through", "%v", err)
	}
	for i, c := range m.paid {
		if c.back == 0 {
			m.lie("undo of the whole order leaves a charge", "charge %d", i)
		}
	}
}
