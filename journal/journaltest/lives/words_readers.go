package lives

import (
	"cmp"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

const (
	undoCancelled = "an undo run was cancelled after its work"
	startedBelow  = "a child whose refund was refused was started again, and then the order gave it back"
	undoneFirst   = "a charge that undo gave back was sent again by another action"
)

func (m *wordLife) readers() agree.Readers {
	isOpen := func(key string) bool { return m.open[key] }
	return agree.Readers{Store: m.coded(m.st), Run: m.id, Actions: m.actions(), Undone: m.undone, Ended: m.ends, Open: isOpen}
}

// holdReaders asks all who read the history about each charge and each refund: no two may
// contradict one another. It keeps one life of each kind, and the life goes on.
func (m *wordLife) holdReaders() {
	report, err := m.readers().Contradict(bg)
	if err != nil {
		m.Fatal(err, m.log)
	}
	page, err := m.st.page(m.id)
	if err != nil {
		m.Fatal(err, m.log)
	}
	report.Found, report.Asked = append(report.Found, page.Found...), append(report.Asked, page.Asked...)
	m.keepContradictions(report.Found, "")
	m.holdOneChild()
	for _, who := range report.Asked {
		m.count[who]++
	}
}

// keepContradictions keeps one life of each kind. of says which run was asked, "" for the order.
func (m *wordLife) keepContradictions(found []agree.Contradiction, of string) {
	for _, c := range found {
		kind := c.Kind + of
		if m.changed != "" {
			kind += ", after " + m.changed
		}
		if _, ok := m.contradicts[kind]; !ok {
			m.contradicts[kind] = c.How + "\n" + m.top.String() + "\n" + strings.Join(m.log, "\n")
		}
	}
}

const childAlone = "a run below the order was asked about by itself"

// holdOneChild asks the same of one run below the order, now and then: whoever opens the page of a child, or
// undoes it alone, reads the same words of it.
func (m *wordLife) holdOneChild() {
	if m.askChild.Intn(3) > 0 {
		return
	}
	paths, err := m.readers().Runs(bg)
	if err != nil {
		m.Fatal(err, m.log)
	}
	delete(paths, m.id)
	if len(paths) == 0 {
		return
	}
	// By path: the ids are random, and a seed has to ask about the same run again.
	kids := slices.SortedFunc(maps.Keys(paths), func(a, b workflow.RunID) int {
		return cmp.Or(strings.Compare(paths[a], paths[b]), strings.Compare(string(a), string(b)))
	})
	readers := m.readers()
	readers.Run = kids[m.askChild.Intn(len(kids))]
	report, err := readers.Contradict(bg)
	if err != nil {
		m.Fatal(err, m.log)
	}
	m.count[childAlone]++
	m.keepContradictions(report.Found, ", of a child asked about alone")
}

// holdEach holds Standings and undo to each charge that stands by its place in the history: another request
// at the same place, of another attempt, does not speak for it.
func (m *wordLife) holdEach(stand []*charge, all []journal.Standing, names []string) {
	if len(stand) == 0 || m.fault != "" {
		return
	}
	effects, err := m.readers().Effects(bg)
	if err != nil {
		m.Fatal(err, m.log)
	}
	named, isSaid := map[int]bool{}, map[int]bool{}
	for _, name := range names {
		named[effects.ByName[name]] = true
	}
	for _, s := range all {
		if s.Word != journal.UndoneDone && !s.Pruned && !s.Live && !s.Gone {
			isSaid[effects.ByTry[agree.TryID{Run: s.Run, Generation: s.Generation, Attempt: s.Attempt, Key: s.Record.Key}]] = true
		}
	}
	for _, c := range stand {
		of := m.effectsOf(c, effects)
		if len(of) == 0 { // the body of a job, or what was deleted
			continue
		}
		m.count[heldByPlace]++
		if !slices.ContainsFunc(of, func(n int) bool { return isSaid[n] }) {
			m.lie("Standings says of another attempt alone that a "+c.what+" stands", "charge %d of %s; it says %s", slices.Index(m.charges, c), c.path, wordsOn(all))
		}
		if !slices.ContainsFunc(of, func(n int) bool { return named[n] }) {
			m.lie("undo names another attempt alone for a "+c.what+" that stands", "charge %d of %s; it names %v", slices.Index(m.charges, c), c.path, names)
		}
	}
}

const heldByPlace = "a charge was held by its place in the history"

// effectsOf are the numbers of what the history has of the charge: more than one when two actions asked
// for it under one key.
func (m *wordLife) effectsOf(c *charge, effects agree.Effects) (out []int) {
	for _, at := range c.at {
		attempt, path, _ := strings.Cut(strings.TrimPrefix(at, "a"), "/")
		id := agree.TryID{Run: c.run, Generation: c.gen, Key: path[strings.LastIndex(path, "/")+1:]}
		id.Attempt, _ = strconv.Atoi(attempt)
		if !strings.Contains(id.Key, "#") {
			id.Key += "#0"
		}
		if n := effects.ByTry[id]; n > 0 && !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	return out
}

// noteUndone keeps which calls an undo gave back, by their place in the history: their names
// change with the next attempt.
func (m *wordLife) noteUndone(res undo.Result) {
	if len(res.Undone) == 0 {
		return
	}
	tries, err := m.readers().Tries(bg, res.Undone)
	if err != nil {
		m.Fatal(err, m.log)
	}
	for _, id := range tries {
		m.undone[id] = true
	}
}

// cancelUndone is an operator who tidies up: an undo run that gave its charge back and then
// failed, or was cut off, is cancelled.
func (m *wordLife) cancelUndone() {
	plan, err := undo.Plan(bg, m.coded(m.st), m.id, m.actions())
	var left *undo.NotCoveredError
	if errors.As(err, &left) {
		plan, err = undo.Plan(bg, m.coded(m.st), m.id, m.actions(), undo.Skip(left.Keys...))
	}
	if err != nil {
		return
	}
	for _, e := range plan.Effects {
		v, err := m.read(e.Undo.ID)
		isBack := slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Kind == journal.KindDo && r.Status == journal.StatusDone })
		if err != nil || v.Status.Ended() || !isBack {
			continue
		}
		if m.st.Cancel == nil || m.isAsked[v.Run] {
			continue
		}
		if err := m.st.Cancel(v.Run); err != nil {
			m.Fatal(err, m.log)
		}
		m.isAsked[v.Run] = true
		m.say("an operator cancels the undo run of %s, which was %s and had given the charge back", e.Key, v.Status)
	}
	m.endCancelled()
}

// endCancelled counts the undo runs that were cancelled after their work and ended so. One whose
// process died ends when the next undo takes it up.
func (m *wordLife) endCancelled() {
	for _, id := range slices.Sorted(maps.Keys(m.isAsked)) {
		v, err := m.read(id)
		if err != nil {
			m.Fatal(err, m.log)
		}
		if v.Status.Ended() {
			delete(m.isAsked, id)
		}
		if v.Status == journal.RunCancelled {
			m.count[undoCancelled]++
			m.say("the undo run %s is cancelled", id)
		}
	}
}

// undoAndAsk makes the order one charge that undo gives back. Then an operator starts the order
// again, and its next attempt has another action behind the call, which gets the same key.
func (m *wordLife) undoAndAsk(seed int64) {
	draw := seedDraw(spread(seed, 12))
	second := []drawn{{name: newAction, keyed: true}, {name: movedAction, keyed: true}, {keyed: false}}[draw(3)]
	m.behind = map[int]drawn{1: {keyed: true}, 2: second}
	m.next = map[int]int{1: answers, 2: []int{answers, madeUnheard, neverMade, declines}[draw(4)]}
	b := m.top
	b.steps, b.job, b.end = b.steps[:1], false, "no"
	if (seed+seed/12)%2 == 0 {
		b.next = nil
	}
	b.steps[0].goesOn, b.steps[0].retry, b.steps[0].back = false, false, false
	m.isScripted = true
	m.operated = &operated{ops: []string{opUndo, opReset}}
	m.count[undoneFirst]++
}

func (m *wordLife) faults() map[string]string {
	out := maps.Clone(m.contradicts)
	for kind := range out {
		m.count[kind]++
	}
	if m.fault != "" {
		m.count[m.fault]++
		out[m.fault] = m.how + "\n" + strings.Join(m.log, "\n")
	}
	return out
}

// backAbove is what the seed names of a child whose own refund is refused, and that the order
// gives back once the child ran again.
type backAbove struct{ child string }

// giveBackAbove makes the order a child that pays and gives its charge back, or tries to. An
// operator starts the child again, the bank says something else to the same charge, and now
// the order gives the child back: that speaks for all that the child did, and may come too late or
// be for another try. That makes 64 orders.
func (m *wordLife) giveBackAbove(seed int64) {
	draw := seedDraw(spread(seed, 64))
	s := &m.top.steps[0]
	m.next = map[int]int{1: answers, 2: []int{madeUnheard, neverMade, answers, declines}[draw(4)]}
	m.refundsSay = []int{[]int{refundRefused, refundUnheard}[draw(2)], allRefundAnswers[draw(4)]}
	above := draw(2) == 1
	m.isScripted, m.named, m.above = true, 2, &backAbove{s.id}
	m.top.steps, m.top.job, m.top.end = m.top.steps[:1], false, "no"
	if (seed+seed/64)%2 == 0 {
		m.top.next = nil
	}
	pays := wordStep{id: "pay", what: stepKeyed, back: true, backDone: true, goesOn: true}
	kid := &wordBody{name: "flow-pays", steps: []wordStep{pays}, end: "no"}
	*s = wordStep{id: s.id, what: stepChild, kid: kid, back: true, goesOn: above}
}

func (b *backAbove) waits(at place) bool { return b != nil && at.path == "" && at.attempt == 1 }

// request is the reset that begins at the child, after the first attempt.
func (b *backAbove) request(m *wordLife, v journal.View) (journal.ResetRequest, bool) {
	if v.Generation > 1 || v.Attempt > 1 {
		return journal.ResetRequest{}, false
	}
	m.count[startedBelow]++
	return journal.ResetRequest{From: b.child + "#0"}, true
}
