package lives

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// pruneKeep is how long ended runs are kept in these lives.
const pruneKeep = 24 * time.Hour

const (
	pruneInside   = "a prune came while an undo was at work"
	pruneOldOpen  = "a prune came upon an order that ended long ago, and its undo was open"
	pruneDeleted  = "a prune deleted an old order that nobody was undoing"
	pruneFresh    = "a prune came upon an order that ended long ago, and was undone a short time ago"
	pruneFinished = "an undo was finished after a prune"
	pruneBankDown = "the bank was down for a refund"
	pruneNoReply  = "a refund was made, and its reply was lost"
	pruneLeft     = "an undo was left open for longer than runs are kept, and the order was deleted"
	pruneOwed     = "a failed undo stays when its order was deleted"
	pruneCancel   = "a failed order was cancelled while its undo was open"
)

// PrunedUndoStories are what some life of a thousand must have come to.
func PrunedUndoStories() []string {
	return []string{pruneInside, pruneOldOpen, pruneDeleted, pruneFresh, pruneFinished, pruneBankDown, pruneNoReply, pruneLeft, pruneOwed, pruneCancel}
}

// prunedPart is one thing that the order pays for.
type prunedPart struct {
	byChild bool // a child pays, and not the order itself
	next    bool // the order goes on as a new generation after it
	back    int  // how often the charge was given back
}

// prunedUndoLife is one life of an order that is given back in several goes, over days on which the
// bank is down, while old runs are pruned.
type prunedUndoLife struct {
	testing.TB
	st       WordStore
	begun    *begunRuns
	r        *rand.Rand
	id       workflow.RunID
	parts    []*prunedPart
	fails    bool            // the order fails after it paid
	refunds  map[string]bool // by key: those that the bank made
	bankDown int             // it is down for one refund in so many; 0: it is up
	over     bool            // the order ended
	ended    time.Time       // not before this
	began    bool            // an undo of it began
	isDone   bool            // and went through
	undone   time.Time       // the last undo that had something to do began then
	pruned   bool            // since the last undo
	log      []string
	fault    string
	how      string
	count    map[string]int
}

// PrunedUndo is the life that seed names of an order whose undo takes days. The store must not know
// run yet. An undo that began can be finished for as long after the last try as ended runs are kept: no prune deletes
// the order before, nor one that is undone. Each charge comes back once, and when all that is over the order is
// deleted in the end.
func PrunedUndo(t testing.TB, st WordStore, run workflow.RunID, seed int64) Life {
	r := rand.New(rand.NewSource(seed))
	begun := &begunRuns{InlineStore: st.InlineStore, all: map[workflow.RunID]bool{}}
	st.InlineStore = begun
	m := &prunedUndoLife{TB: t, st: st, begun: begun, r: r, id: run, fails: r.Intn(3) == 0, refunds: map[string]bool{}, count: map[string]int{}}
	for range 1 + r.Intn(3) {
		m.parts = append(m.parts, &prunedPart{byChild: r.Intn(2) == 0, next: r.Intn(4) == 0})
	}
	m.say("seed %d: the order fails: %v", seed, m.fails)
	for i, p := range m.parts {
		m.say("  part %d: by a child %v, a new generation after it %v", i, p.byChild, p.next)
	}
	m.play()
	for range 12 {
		if m.fault != "" || !m.isThere() {
			break
		}
		switch r.Intn(7) {
		case 0, 1:
			m.bankDown = 2
			m.undo()
		case 2, 3:
			m.passTime(time.Duration(1+r.Intn(40)) * time.Hour)
		case 4, 5:
			m.prune(1 + r.Intn(4))
		case 6:
			m.cancel()
		}
	}
	m.finish()
	life := Life{Log: m.log, Count: m.count}
	if m.fault != "" {
		m.count[m.fault]++
		life.Faults = map[string]string{m.fault: m.how + "\n" + strings.Join(m.log, "\n")}
	}
	return life
}

func (m *prunedUndoLife) say(format string, a ...any) {
	m.log = append(m.log, fmt.Sprintf(format, a...))
}

func (m *prunedUndoLife) lie(kind, format string, a ...any) {
	if m.fault == "" {
		m.fault, m.how = kind, fmt.Sprintf(format, a...)
		m.say("UNTRUE: %s: %s", m.fault, m.how)
	}
}

func (m *prunedUndoLife) now() time.Time { return m.st.Clock.Now() }

func (m *prunedUndoLife) passTime(d time.Duration) {
	m.say("%v go by", d)
	m.st.Clock.Pass(d)
}

func (m *prunedUndoLife) isThere() bool {
	_, err := m.st.View(bg, m.id)
	if err != nil && !errors.Is(err, journal.ErrNotFound) {
		m.Fatal(err, m.log)
	}
	return err == nil
}

// play runs the order to its end.
func (m *prunedUndoLife) play() {
	m.ended = m.now()
	_, err := workflow.RunInline(bg, m.flow(), 0, workflow.Store(m.st), workflow.Clock(m.st.Clock), workflow.RunIDOf(m.id))
	if (err != nil) != m.fails {
		m.Fatal(err, m.log)
	}
	m.over = !m.fails
}

// flow pays for the parts from the one that the input names.
func (m *prunedUndoLife) flow() workflow.Flow[int, string] {
	kid := workflow.Define("pruned-kid", m.pay)
	return workflow.Define("pruned-order", func(ctx workflow.Ctx, from int) (string, error) {
		for i := from; i < len(m.parts); i++ {
			id, err := "part"+strconv.Itoa(i), error(nil)
			if m.parts[i].byChild {
				_, err = workflow.Call(ctx, id, kid, i)
			} else {
				_, err = workflow.Do(ctx, id, prunedCharge{m}, i)
			}
			if err != nil {
				return "", err
			}
			if m.parts[i].next && i+1 < len(m.parts) {
				return "", workflow.Ref[int, string]("pruned-order").ContinueAsNew(ctx, i+1)
			}
		}
		if m.fails {
			return "", errors.New("no courier")
		}
		return "sent", nil
	})
}

func (m *prunedUndoLife) pay(ctx workflow.Ctx, part int) (string, error) {
	return workflow.Do(ctx, "charge", prunedCharge{m}, part)
}

// prunedCharge charges for a part, and gives that back.
type prunedCharge struct{ m *prunedUndoLife }

func (prunedCharge) Name() string  { return "charge" }
func (prunedCharge) CanUndo() bool { return true }

func (prunedCharge) Run(ctx context.Context, part int) (string, error) {
	_ = callKey(ctx)
	return strconv.Itoa(part), nil
}

func (c prunedCharge) Undo(ctx context.Context, part int, _ string) error {
	m, key := c.m, callKey(ctx)
	if m.r.Intn(4) == 0 { // the worker of the app prunes whenever it likes
		m.count[pruneInside]++
		m.prune(1 + m.r.Intn(4))
	}
	if m.refunds[key] {
		return nil
	}
	isDown := m.bankDown > 0 && m.r.Intn(m.bankDown) == 0
	if isDown && m.r.Intn(3) > 0 {
		m.say("  the bank is down for the refund of part %d", part)
		m.count[pruneBankDown]++
		return errors.New("the bank is down")
	}
	m.refunds[key] = true
	p := m.parts[part]
	p.back++
	m.say("  the charge of part %d is given back, reply lost: %v", part, isDown)
	if p.back > 1 {
		m.lie("a charge was given back twice", "part %d", part)
	}
	if isDown {
		m.count[pruneNoReply]++
		return errors.New("the reply was lost")
	}
	return nil
}

// undo gives back what it can, as a person does who tries again until all is back.
func (m *prunedUndoLife) undo() {
	action, ok := undo.Undoable[int, string](prunedCharge{m})
	if !ok {
		m.Fatal("the action has no undo")
	}
	wasOpen, wasPruned := m.isOpen(), m.pruned
	if !m.began || wasOpen {
		m.began, m.undone = true, m.now()
	}
	res, err := undo.Run(bg, m.st, m.id, []undo.Action{action})
	m.say("undo: %v, %v", res.Undone, err)
	m.pruned = false
	switch {
	case errors.Is(err, journal.ErrNotFound) && !wasOpen:
	case errors.Is(err, journal.ErrNotFound):
		m.lie("an undo that began finds no order any more", "%v", err)
	case err == nil && m.back() < len(m.parts):
		m.lie("undo is through, and a charge was not given back", "%d of %d are back", m.back(), len(m.parts))
	case err != nil && m.bankDown == 0:
		m.lie("undo does not go through, and the bank is up", "%v", err)
	case err == nil && wasOpen && wasPruned:
		m.count[pruneFinished]++
	}
	m.isDone = m.isDone || err == nil
}

func (m *prunedUndoLife) back() (n int) {
	for _, p := range m.parts {
		n += min(p.back, 1)
	}
	return n
}

// isOpen reports whether an undo began that did not go through yet.
func (m *prunedUndoLife) isOpen() bool { return m.began && !m.isDone }

// prune deletes up to n of the runs that ended longer ago than runs are kept.
func (m *prunedUndoLife) prune(n int) {
	before, was := m.now().Add(-pruneKeep), m.isThere()
	if err := m.st.Prune(before, n); err != nil {
		m.Fatal(err, m.log)
	}
	is, isOld := m.isThere(), m.over && m.ended.Before(before)
	m.pruned = true
	m.say("  prune of %d runs: the order was there %v, and is %v", n, was, is)
	if !was {
		return
	}
	switch {
	case is:
		if isOld && m.isOpen() {
			m.count[pruneOldOpen]++
		}
		if isOld && !m.undone.Before(before) {
			m.count[pruneFresh]++
		}
	case !isOld:
		m.lie("a prune deleted an order before its time", "it is over: %v, since %v", m.over, m.ended)
	case m.isOpen() && !m.undone.Before(before):
		m.lie("a prune deleted an order whose undo is open", "%d of %d charges are back, last tried at %v", m.back(), len(m.parts), m.undone)
	case m.isOpen():
		m.count[pruneLeft]++
	case m.began && !m.undone.Before(before):
		m.lie("a prune deleted an order soon after its undo", "undone at %v", m.undone)
	default:
		m.count[pruneDeleted]++
	}
}

// cancel closes a failed order for good.
func (m *prunedUndoLife) cancel() {
	if m.over {
		return
	}
	now := m.now()
	err := m.st.Cancel(m.id)
	m.say("the order is cancelled: %v", err)
	if err != nil {
		m.lie("a failed order cannot be cancelled", "%v", err)
		return
	}
	if m.over, m.ended = true, now; m.isOpen() {
		m.count[pruneCancel]++
	}
}

// finish lets the undo that began go through, and then the prune has to take all of it.
func (m *prunedUndoLife) finish() {
	if m.bankDown = 0; m.fault == "" && m.isOpen() && m.isThere() {
		m.undo()
	}
	m.cancel()
	m.passTime(3 * pruneKeep)
	for range 3 { // a run goes after those that hang on it
		if err := m.st.Prune(m.now().Add(-pruneKeep), allRuns); err != nil {
			m.Fatal(err, m.log)
		}
	}
	if m.isThere() {
		m.lie("an order is never deleted", "it ended at %v, and its undo began: %v", m.ended, m.began)
	}
	for id := range m.begun.all {
		switch v, err := m.st.View(bg, id); {
		case errors.Is(err, journal.ErrNotFound):
		case err != nil:
			m.Fatal(err, m.log)
		case v.Status == journal.RunFailed && v.UndoOf != "" && m.isOpen(): // failed runs stay, and it says what is still owed
			m.count[pruneOwed]++
		default:
			m.lie("an order is deleted, and a child or an undo of it is left", "%s is %s", id, v.Status)
		}
	}
}

// begunRuns notes each run that is begun: the order, its children, and the undos of both.
type begunRuns struct {
	journal.InlineStore
	all map[workflow.RunID]bool
}

func (s *begunRuns) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	b, err := s.InlineStore.Begin(ctx, req)
	if err == nil {
		s.all[req.Run] = true
	}
	return b, err
}
