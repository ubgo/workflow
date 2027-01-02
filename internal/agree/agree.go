// Package agree asks all who read the history of a run what became of each charge and each
// refund in it, and says where two of them contradict one another. Only tests use it: the
// random orders (journal/journaltest/lives) and the money table of undo.
package agree

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// Readers are the six who tell a person what became of a charge or a refund: Standings, undo.Plan, undo.Run,
// the list of a refused reset, the notes of a reset's plan and the error of the run. Contradict asks
// each of them about each thing that a run and the runs below it did, or may have done, and says
// where two of them contradict one another, or the saved calls.
//
// What a thing is, which tries are one, what a no settles and which call is a refund are worked
// out here from the saved calls, and with no function of the library: two readers that share a
// wrong one agree.
type Readers struct {
	Store   journal.InlineStore
	Run     journal.RunID
	Actions []undo.Action
	// Open are the keys of charges whose last request got no answer, as the bank knows: whoever
	// speaks of such a charge has to say that nobody knows. It is not asked about refunds. nil:
	// nobody says.
	Open func(key string) bool
	// Undone are the tries that an undo gave back before, by TryOf.
	Undone map[TryID]bool
	// Ended is what somebody saw of the ends of the runs: what a run saved later came after its error.
	// Without it the check takes for later only what the error itself says.
	Ended Ends
}

// TryID is one call in the history of a run.
type TryID struct {
	Run                 journal.RunID
	Generation, Attempt int
	Key                 string
}

// Contradiction is what two readers say that cannot both be true.
type Contradiction struct{ Kind, How string }

// Report is what Contradict found, and who was asked beside Standings: not everybody speaks of
// every run.
type Report struct {
	Found []Contradiction
	Asked []string // AskedUndo, AskedReset, AskedError, AskedPruned, AskedBeside, AskedOpen
}

// Who a Report says was asked.
const (
	AskedUndo  = "undo was asked about the history"
	AskedReset = "a reset was asked about the history"
	AskedError = "the error of the run was held to the history"
	// The next two are no faults: a name too many costs a look, and nobody knows what comes later.
	ErrorSpare  = "the error of the run names something of which nothing is left"
	ErrorLater  = "a run was started again alone after the error of the run above it was written"
	AskedPruned = "undo was asked about a history of which a part was deleted"
	// A careful answer that is no fault (mayBeTheRefund).
	AskedBeside = "undo asks a person, after a refund that stands beside the charge in doubt that it may be for"
	AskedOpen   = "the error of the run was held to the history while a run below works, or is gone"
)

// thing is one effect outside: a charge or a refund, with all its tries.
type thing struct {
	path     string // the calls that lead to it, without attempts and generations
	key      string // the key it was sent under, "" for none
	request  string // the same as the history keeps it: a no to it is counted apart
	action   string
	tries    []try // the newest first
	isRefund bool  // it gave something back
	isMixed  bool  // its request was sent by several actions, or with a key and without
	isHalf   bool  // its request went out with a key and without: undo asks about each try of it by itself
	deleted  int   // it is no call: all that this generation did, whose history was deleted
}

type try struct {
	id     TryID
	name   string // what undo calls it
	record journal.Record
	inPast bool // it is of an earlier attempt
}

// What is known of a thing.
const (
	nothing    = "nothing"
	stands     = "it stands"
	mayStand   = "it may stand"
	givenBack  = "it was given back"
	mayBeBack  = "it may have been given back"
	isPlanned  = "undo gives it back"
	wasUndone  = "undo gave it back already"
	undoBegan  = "an undo of it began"
	asksPerson = "undo asks a person"
	passesOver = "undo passes over it"
)

// history is what a run and the runs below it did, as their saved calls say it.
type history struct {
	things []*thing
	views  map[journal.RunID]journal.View
	gone   bool                            // a run of it is not there any more
	pruned []prunedLine                    // the stretches whose history was deleted
	bodies []try                           // the body of each attempt that is kept
	live   bool                            // some run may still act
	paths  map[journal.RunID]string        // the calls that lead to each run
	told   map[journal.RunID]toldEnd       // the last end of each run that the run above it heard
	isBack map[journal.RunID]bool          // the runs that give something back
	up     map[journal.RunID]journal.RunID // the run that called each run first, also one that is gone
	ended  Ends                            // Readers.Ended
	sent   map[string][]*thing             // the things whose calls carry the request, as the history keeps it
}

// generation is one of the run that the calls lead to.
type generation struct {
	path string
	n    int
}

// prunedLine is what is kept of a stretch whose history was deleted.
type prunedLine struct {
	generation
	run      journal.RunID
	attempt  int
	name     string // what undo calls it
	isRefund bool   // the run gives something back
	left     bool   // something of it stood when it was deleted, or may have
	children int    // how many children it had started
}

// did is what the saved calls alone say of a thing.
func (t *thing) did() string {
	for _, x := range t.tries {
		if x.record.Status == journal.StatusDone {
			return stands
		}
	}
	for _, x := range t.tries { // the newest answer to the key speaks for the tries before it
		if isUnknown(x.record) {
			return mayStand
		}
		if x.record.KeyUse != journal.KeyUnread {
			return nothing
		}
	}
	return nothing
}

func isUnknown(r journal.Record) bool {
	if r.Kind == journal.KindDo && r.Request == "" { // it ended before it could ask
		return false
	}
	return r.Status != journal.StatusDone && (!r.Definite || r.Unsure || r.KeyUse == journal.KeyOpen)
}

// acted reports whether a call did something or may have.
func acted(r journal.Record) bool {
	return !r.ReadOnly && !r.NoEffect && (r.Status == journal.StatusDone || isUnknown(r))
}

// caller is a call that started a child.
type caller struct {
	record journal.Record
	asked  string // what it asked of the child
	name   string
	told   toldEnd
}

// read walks the run and those below it.
func (q Readers) read(ctx context.Context) (*history, error) {
	h := &history{views: map[journal.RunID]journal.View{}, paths: map[journal.RunID]string{}, told: map[journal.RunID]toldEnd{},
		isBack: map[journal.RunID]bool{}, up: map[journal.RunID]journal.RunID{}, sent: map[string][]*thing{}, ended: q.Ended}
	return h, h.walk(ctx, q.Store, q.Run, "", false)
}

func (h *history) walk(ctx context.Context, st journal.InlineStore, run journal.RunID, prefix string, isRefund bool) error {
	if _, ok := h.views[run]; ok {
		return nil
	}
	v, err := st.View(ctx, run)
	if errors.Is(err, journal.ErrNotFound) {
		h.gone = true
		return nil
	}
	if err != nil {
		return err
	}
	h.views[run], h.paths[run], h.isBack[run] = v, PathOf(prefix), isRefund
	h.live = h.live || !v.Status.Stopped()
	parts := []journal.Stretch{{Generation: v.Generation, Attempt: v.Attempt, Records: v.Records, Children: v.Children, Declines: v.Declines}}
	for _, s := range slices.Backward(v.Past) {
		parts = append(parts, s)
	}
	generations, last := 0, map[int]int{}
	for _, s := range parts {
		generations, last[s.Generation] = max(generations, s.Generation), max(last[s.Generation], s.Attempt)
	}
	name := func(s journal.Stretch, key string) string {
		if s.Attempt < last[s.Generation] {
			key = fmt.Sprintf("a%d/%s", s.Attempt, key)
		}
		if generations > 1 {
			key = fmt.Sprintf("g%d/%s", s.Generation, key)
		}
		return prefix + key
	}
	h.notePruned(v, prefix, last, isRefund)
	h.noteBodies(run, parts, name)
	byID := map[string]*thing{}
	callers, order, heardTo := map[journal.RunID][]caller{}, []journal.RunID{}, h.heardTo(v)
	for i, s := range parts {
		for _, r := range s.Records {
			if r.Kind == journal.KindDo || r.Kind == journal.KindRun {
				h.add(byID, isRefund, r, i > 0, name(s, r.Key), TryID{run, s.Generation, s.Attempt, r.Key}, s.Declines[r.Request])
			}
		}
		for _, l := range s.Children {
			at := slices.IndexFunc(s.Records, func(r journal.Record) bool { return r.Key == l.Record })
			if at < 0 {
				continue
			}
			who := name(s, l.Record)
			if s.Records[at].Kind == journal.KindSpawn {
				who += "/" + l.Identity[strings.LastIndex(l.Identity, "/")+1:]
			}
			if callers[l.Run] == nil {
				order = append(order, l.Run)
			}
			callers[l.Run] = append(callers[l.Run], caller{s.Records[at], l.Identity, who, toldBy(v, s, s.Records[at], heardTo)})
		}
	}
	h.markMixed(byID)
	for _, child := range order {
		by := callers[child]
		slices.SortStableFunc(by, func(a, b caller) int { return cmp.Compare(b.record.Seq, a.record.Seq) })
		if _, isCalled := h.up[child]; !isCalled {
			h.up[child] = run
		}
		gives := isRefund || givesBack(by)
		if err := h.walk(ctx, st, child, by[0].name+"/", gives); err != nil {
			return err
		}
		h.told[child] = by[0].told // the last end of a child speaks for the older calls of it too
	}
	return nil
}

// noteBodies keeps the name of the body of each attempt.
func (h *history) noteBodies(run journal.RunID, parts []journal.Stretch, name func(journal.Stretch, string) string) {
	for i, s := range parts {
		if s.Pruned == nil {
			h.bodies = append(h.bodies, try{id: TryID{run, s.Generation, s.Attempt, journal.FromBody}, name: name(s, journal.FromBody), inPast: i > 0})
		}
	}
}

// notePruned keeps the line of each stretch of the run whose history was deleted. last is the newest
// attempt of each generation.
func (h *history) notePruned(v journal.View, prefix string, last map[int]int, isRefund bool) {
	for _, s := range v.Past {
		if s.Pruned == nil {
			continue
		}
		at := fmt.Sprintf("%sg%d", prefix, s.Generation)
		if s.Attempt < last[s.Generation] {
			at += fmt.Sprintf("/a%d", s.Attempt)
		}
		left := s.Pruned.Stood && !s.Pruned.NothingLeft
		h.pruned = append(h.pruned, prunedLine{generation{PathOf(prefix), s.Generation}, v.Run, s.Attempt, at, isRefund, left, s.Pruned.Children})
	}
}

// toldEnd is what a call heard of the end of its child: the zero value when it heard nothing.
type toldEnd struct {
	seq     int64 // the number that the run gave to what it heard
	nothing bool  // it said that nothing of the child is left
}

// toldBy reads what the call heard. A Spawn is done once its children are started, and hears in a signal
// that all ended. One with a number above heardTo came after the last pass of its run, and is heard by nobody.
func toldBy(v journal.View, s journal.Stretch, r journal.Record, heardTo int64) toldEnd {
	isSpawn := r.Kind == journal.KindSpawn
	if !isSpawn && r.Status != journal.StatusDone && (r.Err == nil || r.Err.End == nil) {
		return toldEnd{}
	}
	name := journal.Address{Instance: cmp.Or(s.Instance, v.Instance), Attempt: r.Attempt, Key: r.Key}.GroupSignal()
	for _, part := range stretchesOf(v) {
		for _, x := range part.Records {
			var g journal.GroupEnd
			switch {
			case x.Kind != journal.KindSignal:
			case !isSpawn && x.Key == r.Took:
				return toldEnd{x.Seq, r.NothingLeft || r.NoEffect || r.Status != journal.StatusDone && r.Definite}
			case isSpawn && x.ID == name && x.Seq <= heardTo && json.Unmarshal(x.Output, &g) == nil:
				return toldEnd{x.Seq, g.NothingLeft}
			}
		}
	}
	return toldEnd{}
}

// givesBack reports whether a child gives something back, by the calls that started it, the newest
// first. The newest one says what the child is. An older one that asked for the same does when it
// gave something back, or may have: a no that came after it settles that it did not.
func givesBack(by []caller) bool {
	isSettled := false
	for i, c := range by {
		switch {
		case i == 0 && c.record.Compensates != "":
			return true
		case c.asked != by[0].asked:
		case c.record.Compensates != "" && (c.record.Status == journal.StatusDone || !isSettled && acted(c.record)):
			return true
		}
		isSettled = isSettled || c.asked == by[0].asked && c.record.Status != journal.StatusDone && !isUnknown(c.record)
	}
	return false
}

// add puts a call to the thing that it is a try of.
func (h *history) add(byID map[string]*thing, below bool, r journal.Record, inPast bool, name string, id TryID, declines int) {
	key := ""
	if r.Kind == journal.KindDo && r.Keyed && r.Request != "" {
		if key = r.Request; declines > 0 {
			// a request of a Call's child has the count before the name of the call
			head, call, isCall := strings.Cut(key, "~call/")
			key = head + "~d" + strconv.Itoa(declines)
			if isCall {
				key += "~call/" + call
			}
		}
	}
	as := cmp.Or(key, name) + "\x00" + r.Action
	t := byID[as]
	if t == nil {
		t = &thing{path: PathOf(name), key: key, request: r.Request, action: r.Action, isRefund: below}
		byID[as] = t
		h.things = append(h.things, t)
	}
	if r.Request != "" && !slices.Contains(h.sent[r.Request], t) {
		h.sent[r.Request] = append(h.sent[r.Request], t)
	}
	if r.ReadOnly || r.NoEffect { // it only looked
		return
	}
	// A no after it, under the same key, settles a try that nobody heard of: its link says nothing then.
	isSettled := t.has(func(x try) bool {
		return x.record.Status != journal.StatusDone && !isUnknown(x.record) && x.record.KeyUse != journal.KeyUnread
	})
	t.tries = append(t.tries, try{id, name, r, inPast})
	t.isRefund = t.isRefund || r.Compensates != "" && (r.Status == journal.StatusDone || !isSettled && acted(r))
}

// markMixed finds the requests that several actions sent, or that went out with a key and without.
func (h *history) markMixed(byID map[string]*thing) {
	of := map[string][]*thing{}
	for _, t := range byID {
		for _, x := range t.tries {
			if r := x.record; r.Request != "" && acted(r) && !slices.Contains(of[r.Request], t) {
				of[r.Request] = append(of[r.Request], t)
			}
		}
	}
	for _, same := range of {
		for _, t := range same {
			t.isHalf = t.isHalf || slices.ContainsFunc(same, func(o *thing) bool { return (o.key == "") != (t.key == "") })
			t.isMixed = t.isMixed || t.isHalf || slices.ContainsFunc(same, func(o *thing) bool { return o.action != t.action })
		}
	}
}

// has reports whether one of the tries is there.
func (t *thing) has(is func(try) bool) bool { return slices.ContainsFunc(t.tries, is) }

// said is what the readers say of the things, each by itself.
type said struct {
	standings map[*thing]string
	began     map[*thing]bool // Standings says that an undo of it began
	all       []journal.Standing
	undo      map[*thing]string
	plans     map[string]bool   // the names of the tries that undo would give back now
	asks      []string          // the names of all that undo would give back or asks a person about
	store     *remembering      // the history as undo read it for that
	reasons   map[string]string // why undo asks a person, by the name of the try
	reset     map[*thing]string // nil: no reset lists what was done
	plan      *journal.ResetPlan
	isPlanned bool // a reset was planned, or refused because something was given back
	isUndone  bool // it was refused because an undo began
	isBeside  bool // undo asks about a refund that stands, beside the charge in doubt that it may be of
}

// Contradict asks all of them. Where a run may still act, or one is gone, the readers may each be as
// careful as they like, and only the error of the run is held, to the calls that are over. Of a generation whose history was deleted
// they know one line, and of the others as much as before.
func (q Readers) Contradict(ctx context.Context) (Report, error) {
	var found []Contradiction
	h, err := q.read(ctx)
	if err != nil {
		return Report{}, err
	}
	if h.gone || h.live {
		return q.contradictOpen(ctx, h)
	}
	s := said{standings: map[*thing]string{}, began: map[*thing]bool{}, undo: map[*thing]string{}, plans: map[string]bool{}, reasons: map[string]string{}}
	read := func(id journal.RunID) (journal.View, error) { return q.Store.View(ctx, id) }
	if err := q.askStandings(h, &s, read); err != nil {
		return Report{}, err
	}
	sayBy := func(s *said) func(t *thing, kind, how string) {
		return func(t *thing, kind, how string) {
			found = append(found, Contradiction{kind, fmt.Sprintf("%s (%s, key %q): %s; the saved calls: %s; Standings: %s; undo: %s; the list of a reset: %s",
				t.path, t.action, t.key, how, t.did(), s.standings[t], s.undo[t], s.reset[t])})
		}
	}
	say := sayBy(&s)
	isAsked, err := q.askUndo(ctx, h, &s, func(kind, how string) { found = append(found, Contradiction{kind, how}) })
	if err != nil {
		return Report{}, err
	}
	listed, above, err := q.askList(h, &s, read)
	if err != nil {
		return Report{}, err
	}
	sayListed, sayAbove := sayBy(listed), sayBy(above)
	if calls, _ := h.views[q.Run].UndoHolds(); len(calls) > 0 && !s.isUndone && s.isPlanned {
		found = append(found, Contradiction{"a reset would build on what an undo gave back", fmt.Sprint(calls)})
	}
	for _, t := range h.things {
		q.holdStandings(h, t, &s, say)
		if isAsked {
			q.holdUndo(h, t, &s, say)
		}
		if listed.reset == nil && listed.isPlanned && listed.standings[t] == givenBack && h.isCurrent(q.Run, t) {
			sayListed(t, "the run gave something back, and the plan of a reset has no list", "")
		}
		if state, ok := above.reset[t]; above.reset != nil && (ok || above.standings[t] != nothing) && cmp.Or(state, nothing) != above.listWord(t) {
			sayAbove(t, "the list of a reset and Standings contradict one another", "")
		}
	}
	h.holdPruned(&s, isAsked, say)
	if isAsked {
		found = append(found, h.holdOutsideCalls(&s)...)
	}
	h.holdNotes(listed, sayListed)
	found = append(found, q.holdUndoWords(h, &s, read)...)
	knew, err := knewAtEnd(h.views[q.Run], read)
	if err != nil {
		return Report{}, err
	}
	sayOfError := func(kind, name string) {
		found = append(found, Contradiction{kind, fmt.Sprintf("%s: %s; all that Standings says: %q", name, h.views[q.Run].Err.Msg, knew.words())})
	}
	held := h.holdError(h.views[q.Run], knew, sayOfError)
	if isAsked {
		q.holdSkips(ctx, h, &s, held.leads, sayOfError)
	}
	var asked []string
	for who, is := range map[string]bool{AskedUndo: isAsked, AskedReset: listed.isPlanned, AskedError: held.isHeld, AskedPruned: isAsked && len(h.pruned) > 0,
		AskedBeside: s.isBeside, ErrorSpare: held.spare, ErrorLater: held.later} {
		if is {
			asked = append(asked, who)
		}
	}
	return Report{found, asked}, nil
}

// contradictOpen holds the error of a failed run of which another run may still act, or is gone, and what undo
// says of one that is gone.
func (q Readers) contradictOpen(ctx context.Context, h *history) (Report, error) {
	v, isThere := h.views[q.Run]
	read := func(id journal.RunID) (journal.View, error) { return q.Store.View(ctx, id) }
	var found []Contradiction
	if h.gone && !h.live && isThere {
		var all []journal.Standing
		if err := journal.Standings(read, q.Run, func(x journal.Standing) error { all = append(all, x); return nil }); err != nil {
			return Report{}, err
		}
		var left *undo.NotCoveredError
		if _, err := undo.Plan(ctx, q.Store, q.Run, q.Actions); errors.As(err, &left) {
			found = holdGone(all, Reasons(left))
		}
	}
	if !isThere || v.Status != journal.RunFailed || v.Err == nil {
		return Report{Found: found}, nil
	}
	knew, err := knewAtEnd(v, read)
	if err != nil {
		return Report{}, err
	}
	out := Report{Found: found, Asked: []string{AskedOpen}}
	held := h.holdError(v, knew, func(kind, name string) {
		out.Found = append(out.Found, Contradiction{kind, name + ": " + v.Err.Msg})
	})
	if held.spare {
		out.Asked = append(out.Asked, ErrorSpare)
	}
	if held.later {
		out.Asked = append(out.Asked, ErrorLater)
	}
	return out, nil
}

// listWord is what the list of a reset has to say of a thing, by Standings.
func (s *said) listWord(t *thing) string {
	if word := s.standings[t]; !s.began[t] || word != stands && word != mayStand {
		return word
	}
	return undoBegan
}

// askStandings asks for all that stands, and folds it for each thing.
func (q Readers) askStandings(h *history, s *said, read journal.ReadRun) error {
	return h.askStandings(q.Run, s, read)
}

// askStandings is Readers.askStandings by what is asked of run, which is the one that h is of, or is above it.
func (h *history) askStandings(run journal.RunID, s *said, read journal.ReadRun) error {
	err := journal.Standings(read, run, func(x journal.Standing) error { s.all = append(s.all, x); return nil })
	for _, t := range h.things {
		s.standings[t] = foldStandings(t, s.all)
		s.began[t] = slices.ContainsFunc(s.all, func(x journal.Standing) bool {
			return x.UndoBegan && t.has(func(y try) bool { return y.id == TryID{x.Run, x.Generation, x.Attempt, x.Record.Key} })
		})
	}
	return err
}

// unmarked reads the runs without the marks of their undos.
func unmarked(read journal.ReadRun) journal.ReadRun {
	return func(id journal.RunID) (journal.View, error) {
		v, err := read(id)
		v.Undone, v.Attempts = nil, slices.Clone(v.Attempts)
		for i := range v.Attempts {
			v.Attempts[i].Undone = nil
		}
		return v, err
	}
}

// foldStandings is what Standings says of a thing over all its tries: a doubt wins. That an
// undo of it began is beside this (said.began): the run does not know what came of it.
func foldStandings(t *thing, all []journal.Standing) string {
	var words []journal.Undone
	done := false
	for _, x := range all {
		if !x.Live && !x.Gone && t.has(func(y try) bool { return y.id == TryID{x.Run, x.Generation, x.Attempt, x.Record.Key} }) {
			words, done = append(words, x.Word), done || x.Done
		}
	}
	switch {
	case len(words) == 0:
		return nothing
	case slices.Contains(words, journal.UndoneUnknown):
		return mayBeBack
	case slices.Contains(words, journal.UndoneDone):
		return givenBack
	case done:
		return stands
	}
	return mayStand
}

// askUndo asks for the plan of an undo, and for the undo itself where the plan says that all of
// it is done already. It reports whether undo speaks of the run at all.
func (q Readers) askUndo(ctx context.Context, h *history, s *said, say func(kind, how string)) (bool, error) {
	st := &remembering{InlineStore: q.Store, seen: map[journal.RunID]seenView{}}
	s.store = st
	plan, err := undo.Plan(ctx, st, q.Run, q.Actions)
	var left *undo.NotCoveredError
	var opts []undo.Option
	states := map[string]string{}
	if errors.As(err, &left) {
		s.reasons = Reasons(left)
		for name := range s.reasons {
			states[name] = asksPerson
		}
		s.asks = slices.Clone(left.Keys)
		opts = append(opts, undo.Skip(left.Keys...))
		plan, err = undo.Plan(ctx, st, q.Run, q.Actions, opts...)
	}
	if err != nil {
		if h.views[q.Run].Parent == nil || !errors.Is(err, workflow.ErrMisuse) { // a run below another one may be undone with that one only
			say("undo has no plan, though a person named all that it asked about", err.Error())
		}
		return false, nil
	}
	open := 0
	var done []string
	for _, e := range plan.Effects {
		states[e.Key] = isPlanned
		if e.Undone {
			states[e.Key], done = wasUndone, append(done, e.Key)
		} else {
			open++
			s.plans[e.Key] = true
			s.asks = append(s.asks, e.Key)
		}
	}
	for _, name := range plan.Passed {
		states[name] = passesOver
	}
	for _, b := range plan.GivenBack {
		states[b.Key] = givenBack
	}
	for _, t := range h.things {
		s.undo[t] = nothing
		for _, x := range t.tries {
			if state := states[x.name]; state != "" && (s.undo[t] == nothing || state == asksPerson) {
				s.undo[t] = state
			}
		}
	}
	if len(done) == 0 || open > 0 {
		return true, nil
	}
	res, err := undo.Run(ctx, unmarking{q.Store}, q.Run, q.Actions, opts...) // it has nothing to do
	if err != nil || !slices.Equal(slices.Sorted(slices.Values(res.Undone)), slices.Sorted(slices.Values(done))) {
		say("the plan of an undo and the undo contradict one another", fmt.Sprintf("the plan says that %q are undone, and Run says %q, %v", done, res.Undone, err))
	}
	return true, nil
}

// remembering is a store that reads each run once: while the check asks undo about one history again and
// again, nobody writes to it.
type remembering struct {
	journal.InlineStore
	seen map[journal.RunID]seenView
}

type seenView struct {
	view journal.View
	err  error
}

func (s *remembering) Codec() journal.Codec { return journal.CodecOf(s.InlineStore) }

func (s *remembering) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	x, isSeen := s.seen[run]
	if !isSeen {
		x.view, x.err = s.InlineStore.View(ctx, run)
		s.seen[run] = x
	}
	return x.view, x.err
}

// unmarking is a store that keeps no mark of an undo: who only asks leaves the history as it is. An
// undo that has nothing to do writes its marks again, and so mends one that was lost.
type unmarking struct{ journal.InlineStore }

func (s unmarking) Codec() journal.Codec { return journal.CodecOf(s.InlineStore) }

func (s unmarking) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Undone != nil {
		return journal.Begun{}, nil
	}
	return s.InlineStore.Begin(ctx, req)
}

// Reasons are what undo says to a person who reads its refusal, by the name of what it asks about.
func Reasons(left *undo.NotCoveredError) map[string]string {
	return reasonsIn(strings.TrimPrefix(left.Error(), undo.ErrNotCovered.Error()+": "), left.Keys)
}

// reasonsIn reads "name (reason); name (reason)". The names stand there in their order, and each
// is looked for behind the one before it: the end of one name can be another one.
func reasonsIn(text string, names []string) map[string]string {
	out := map[string]string{}
	for i, name := range names {
		why := strings.TrimPrefix(text, name+" (")
		if i+1 == len(names) {
			out[name] = strings.TrimSuffix(why, ")")
			break
		}
		out[name], text, _ = strings.Cut(why, "); "+names[i+1]+" (")
		text = names[i+1] + " (" + text
	}
	return out
}

// SaysByHand reports whether the reason tells a person to give back by hand what still stands.
func SaysByHand(why string) bool { return strings.Contains(why, "back by hand") }

// KnownByName are the calls that the reason of a deleted history says may have paid the same: undo
// knows them by these names, and the person is to leave them alone, or to name them too.
func KnownByName(why string) []string {
	_, rest, isSaid := strings.Cut(why, "may be ")
	names, _, isWhole := strings.Cut(rest, ", or of a run below it")
	if !isSaid || !isWhole {
		return nil
	}
	return strings.Split(names, ", ")
}

// resetStates are the words of the list of a reset.
var resetStates = map[journal.EffectState]string{
	journal.EffectStands: stands, journal.EffectMayStand: mayStand, journal.EffectGivenBack: givenBack, journal.EffectMayBeGivenBack: mayBeBack,
	journal.EffectUndoBegan: undoBegan,
}

// askList asks a reset for its list. listed is what it says, beside what Standings says of the run alone. above is
// the same beside what Standings says of the run at the top: that is what the list is of, so for a child it knows
// what the runs above gave back, which Standings of the child alone does not promise to know.
func (q Readers) askList(h *history, s *said, read journal.ReadRun) (listed, above *said, err error) {
	q.askReset(h, s, read)
	if listed = s; s.isUndone { // the refusal for an undo has no list: hold the one that it came before
		read = unmarked(read)
		listed = &said{standings: map[*thing]string{}, began: map[*thing]bool{}, undo: s.undo}
		if err := q.askStandings(h, listed, read); err != nil {
			return nil, nil, err
		}
		if q.askReset(h, listed, read); listed.isUndone {
			return nil, nil, errors.New("the history without its marks is refused for an undo")
		}
	}
	top, _ := topOf(h.views[q.Run], read)
	if top == q.Run {
		return listed, listed, nil
	}
	above = &said{standings: map[*thing]string{}, began: map[*thing]bool{}, undo: s.undo, reset: listed.reset}
	return listed, above, h.askStandings(top, above, read)
}

// topOf is the highest run above v that can still be read, or v itself, and whether an undo marked one of them.
func topOf(v journal.View, read journal.ReadRun) (top journal.RunID, isUndone bool) {
	for {
		isUndone = isUndone || v.Undone != nil
		if v.Parent == nil {
			return v.Run, isUndone
		}
		up, err := v.Above(read)
		if err != nil { // it is gone: the list begins below it
			return v.Run, isUndone
		}
		v = up
	}
}

func isUndoneHereOrAbove(v journal.View, read journal.ReadRun) bool {
	_, is := topOf(v, read)
	return is
}

// askReset asks for the plan of a reset from the start. It may be refused with a list.
func (q Readers) askReset(h *history, s *said, read journal.ReadRun) {
	view, err := read(q.Run)
	if err != nil {
		return
	}
	plan, err := journal.PlanReset(view, journal.ResetRequest{From: journal.FromStart}, read)
	effects := plan.Effects
	var refused *journal.ForwardError
	switch {
	case errors.As(err, &refused):
		if effects = refused.Effects; len(effects) == 0 && isUndoneHereOrAbove(view, read) {
			s.isUndone = true // refused for the undo alone, which comes before any list
			return
		}
	case err != nil:
		return
	default:
		s.plan = &plan
	}
	s.isPlanned = true
	if len(effects) == 0 {
		return
	}
	s.reset = map[*thing]string{}
	for _, t := range h.things {
		for _, e := range effects {
			if state := resetStates[e.State]; state != "" && t.has(func(x try) bool {
				key := x.id.Key
				if strings.HasPrefix(e.Key, "g") && strings.Contains(e.Key, "/") {
					key = fmt.Sprintf("g%d/%s", x.id.Generation, key)
				}
				return x.id.Run == e.Run && x.id.Attempt == e.Attempt && key == e.Key
			}) {
				s.reset[t] = state
			}
		}
	}
}

// holdStandings holds Standings to the saved calls and to the bank.
func (q Readers) holdStandings(h *history, t *thing, s *said, say func(t *thing, kind, how string)) {
	word, did := s.standings[t], t.did()
	switch {
	case word == nothing && did != nothing && !t.isRefund:
		say(t, "Standings hides what a call did", "it is no refund, by any call that did something")
	case word != nothing && t.isRefund:
		say(t, "Standings takes a refund for work", "")
	case word != nothing && did == nothing:
		say(t, "Standings speaks of a call that did nothing", "")
	case word == stands && did == mayStand, word == mayStand && did == stands:
		say(t, "Standings and the saved calls contradict one another", "")
	}
	if q.isHidden(h, t, s.standings, stands, nothing) && !slices.ContainsFunc(h.sent[t.request], s.isMarkedUnsure) {
		say(t, "the bank gave no answer, and Standings says it is clear", "")
	}
}

// holdPruned holds Standings and undo to the line that is kept of a deleted history: when it says
// that something was left, neither may say that all is clear, but for a compensation above it.
func (h *history) holdPruned(s *said, isAsked bool, say func(t *thing, kind, how string)) {
	for _, l := range h.pruned {
		if !l.left || l.isRefund {
			continue
		}
		t := deletedAt(l.path, l.n)
		at := slices.IndexFunc(s.all, func(x journal.Standing) bool {
			return x.Pruned && x.Run == l.run && x.Generation == l.n && x.Attempt == l.attempt
		})
		if at < 0 || s.all[at].Word == journal.UndoneDone && s.all[at].By == "" {
			say(t, "Standings hides what a deleted history left", l.name)
			continue
		}
		isNamed := func(name string) bool { return name == l.name || strings.HasPrefix(l.name, name+"/") }
		if isAsked && s.all[at].Word != journal.UndoneDone && !slices.ContainsFunc(slices.Collect(maps.Keys(s.reasons)), isNamed) {
			say(t, "undo hides what a deleted history left", l.name)
		}
	}
}

// isMarkedUnsure reports whether Standings hands out a try of the thing with the mark that a try
// before its answer may have acted too: that is how it says of a call that is done that somebody
// has to look. undo has to ask about such a call.
func (s *said) isMarkedUnsure(t *thing) bool {
	return slices.ContainsFunc(s.all, func(x journal.Standing) bool {
		return x.Record.Unsure && t.has(func(y try) bool { return y.id == TryID{x.Run, x.Generation, x.Attempt, x.Record.Key} })
	})
}

// isHidden reports whether the bank left the last request of a charge without an answer, and
// every reader that says anything of the request says that it is clear. A request may have gone
// out by several actions, or by one that became a look or lost its key: each is a thing of its
// own then, and it is enough that one of them is unclear.
func (q Readers) isHidden(h *history, t *thing, says map[*thing]string, clear ...string) bool {
	if q.Open == nil || t.key == "" || t.isRefund || !q.Open(t.key) {
		return false
	}
	return !slices.ContainsFunc(h.sent[t.request], func(o *thing) bool { return !slices.Contains(clear, says[o]) })
}

// holdUndo holds what undo says to Standings, the saved calls and the bank.
func (q Readers) holdUndo(h *history, t *thing, s *said, say func(t *thing, kind, how string)) {
	word, does := s.standings[t], s.undo[t]
	for _, x := range t.tries {
		if why, asks := s.reasons[x.name]; asks && q.Undone[x.id] && !strings.Contains(why, "gave this one back already") {
			say(t, "undo asks about what it gave back, and does not say so", x.name+": "+why)
		}
	}
	for _, x := range t.tries {
		if q.Undone[x.id] && s.plans[x.name] {
			say(t, "undo would give back once more what it gave back", x.name)
		}
	}
	if t.isRefund && does != nothing {
		say(t, "undo takes a refund for work", "")
		return
	}
	if q.isHidden(h, t, s.undo, isPlanned, nothing) {
		say(t, "the bank gave no answer, and undo says it is clear", "")
	}
	switch does {
	case nothing:
		if !t.isRefund && t.did() != nothing {
			say(t, "undo hides what a call did", "it is no refund, by any call that did something")
		}
	case isPlanned:
		if word != stands {
			say(t, "undo gives back what Standings does not say that it stands", "")
		}
		if h.isBesideDoubt(t, s, "") {
			say(t, "undo would take back a refund, and the charge that it may be for may be back", "")
		}
	case givenBack:
		if word != givenBack {
			say(t, "undo says given back, and Standings does not", "")
		}
	case asksPerson:
		beside := word == stands && !q.mayAsk(t) && h.mayBeTheRefund(t, s)
		s.isBeside = s.isBeside || beside
		if word == givenBack || word == nothing || word == stands && !q.mayAsk(t) && !beside {
			say(t, "undo asks a person, and Standings says it is clear", s.reasonFor(t))
		}
		if word == mayBeBack && !t.has(func(x try) bool { return q.Undone[x.id] }) && !refundInDoubt.MatchString(s.reasonFor(t)) {
			say(t, "undo asks a person about it, and hides that it may have been given back", s.reasonFor(t))
		}
	}
}

// refundInDoubt is how undo says that a refund of what it asks about may have worked.
var refundInDoubt = regexp.MustCompile(`may have given it back|gave back one of the two, or nobody knows`)

// mayAsk is the list of what undo asks a person about though nobody doubts that it stands:
// it has no action to undo it, one try without a key may have done it twice, or its request went
// out by two actions, or with a key and without.
func (q Readers) mayAsk(t *thing) bool {
	isKnown := slices.ContainsFunc(q.Actions, func(a undo.Action) bool { return a.Name() == t.action })
	return !isKnown || t.isMixed || t.has(func(x try) bool { return x.record.Unsure && !x.record.Keyed })
}

// sameRefund is how undo says of a call that another try of it had a link and was refused: to give back what it names.
var sameRefund = regexp.MustCompile(` asked for the same to give back (\S+), and gave nothing back`)

// mayBeTheRefund reports whether undo asks about t since it may be the refund of a charge. It did work, so it stands, and
// to undo it takes the money again if the charge is back. That is a reason only as long as Standings has a doubt of the very
// charge that undo names.
func (h *history) mayBeTheRefund(t *thing, s *said) bool {
	m := sameRefund.FindStringSubmatch(s.reasonFor(t))
	return m != nil && h.isBesideDoubt(t, s, m[1])
}

// isBesideDoubt reports whether the saved calls say that t was done without a link, and that another try of the same
// request had one and was refused, and Standings has a doubt of the charge of that link. name is how undo calls the charge,
// "" for whichever.
func (h *history) isBesideDoubt(t *thing, s *said, name string) bool {
	if !t.has(func(x try) bool { return x.record.Compensates == "" && x.record.Status == journal.StatusDone }) {
		return false
	}
	return slices.ContainsFunc(h.things, func(o *thing) bool {
		return s.standings[o] == mayBeBack && o.has(func(x try) bool {
			return (name == "" || x.name == name) && t.has(func(y try) bool {
				r := y.record
				return r.Compensates == x.id.Key && y.id.Run == x.id.Run && r.Status == journal.StatusFailed && !isUnknown(r)
			})
		})
	})
}

func (s *said) reasonFor(t *thing) string {
	for _, x := range t.tries {
		if why := s.reasons[x.name]; why != "" {
			return x.name + ": " + why
		}
	}
	return ""
}

// noteOf is what a note of a reset's plan says of a call.
var noteOf = regexp.MustCompile(`([\w./#-]+#\d+)(?: in attempt \d+)? (stands|may stand|may have been given back)\b`)

// holdNotes holds the notes of the plan, and what it says nobody knows, to Standings.
func (h *history) holdNotes(s *said, say func(t *thing, kind, how string)) {
	if s.plan == nil {
		return
	}
	for _, note := range s.plan.Notes {
		for _, m := range noteOf.FindAllStringSubmatch(note, -1) {
			at := PathOf(m[1])
			var of []*thing
			for _, t := range h.things {
				if t.path == at || strings.HasSuffix(t.path, "/"+at) {
					of = append(of, t)
				}
			}
			isWrong := func(t *thing) bool {
				word := s.standings[t]
				return word == givenBack || word == nothing || m[2] == "stands" && (word != stands || s.began[t]) ||
					m[2] == "may stand" && (word == mayBeBack || s.began[t])
			}
			if len(of) > 0 && !slices.ContainsFunc(of, func(t *thing) bool { return !isWrong(t) }) {
				say(of[0], "a note of a reset and Standings contradict one another", note)
			}
		}
	}
	for _, t := range h.things {
		x := t.newest()
		if x == nil || strings.Contains(x.name, "/") && !x.inPast {
			continue
		}
		name := fmt.Sprintf("%s of attempt %d", x.id.Key, x.id.Attempt)
		isNamed := slices.Contains(s.plan.Unknown, name)
		if isNamed && t.did() == nothing {
			say(t, "a reset says that nobody knows, and a no settled it", name)
		}
	}
}

func (t *thing) newest() *try {
	if len(t.tries) == 0 {
		return nil
	}
	return &t.tries[0]
}

// isCurrent reports whether the thing was done in the current generation of the run, or below it: a
// reset makes nothing of an older generation again, and its plan owes no list for that.
func (h *history) isCurrent(run journal.RunID, t *thing) bool {
	v := h.views[run]
	isFirst := !slices.ContainsFunc(v.Past, func(s journal.Stretch) bool { return s.Generation != v.Generation })
	return isFirst || t.has(func(x try) bool { return strings.HasPrefix(x.name, fmt.Sprintf("g%d/", v.Generation)) })
}

// words are all that Standings says, for a report.
func (s *said) words() (out []string) {
	for _, x := range s.all {
		out = append(out, fmt.Sprintf("%s g%d a%d %s %s %q by %q, done %v", x.Path, x.Generation, x.Attempt, x.Record.Key, x.Record.Status, x.Word, x.By, x.Done))
	}
	return out
}

// deletedAt is all that a generation did whose history was deleted, for a report.
func deletedAt(path string, n int) *thing {
	return &thing{path: path, action: fmt.Sprintf("what generation %d did, whose history was deleted", n), deleted: n}
}

// isOpen reports whether Standings says that it stands, or may.
func isOpen(x journal.Standing) bool { return x.Word != journal.UndoneDone && !x.Live && !x.Gone }

// Tries are the calls that undo gave the names, as the history has them now.
func (q Readers) Tries(ctx context.Context, names []string) ([]TryID, error) {
	h, err := q.read(ctx)
	var out []TryID
	for _, t := range h.things {
		for _, x := range t.tries {
			if slices.Contains(names, x.name) {
				out = append(out, x.id)
			}
		}
	}
	return out, err
}

// TriesFrom are the calls that have the name or a name below it, and the bodies of the plain jobs
// there, each with the key journal.FromBody.
func (q Readers) TriesFrom(ctx context.Context, name string) ([]TryID, error) {
	h, err := q.read(ctx)
	if err != nil {
		return nil, err
	}
	isOf := func(x string) bool { return x == name || strings.HasPrefix(x, name+"/") }
	var out []TryID
	for _, t := range h.things {
		for _, x := range t.tries {
			if isOf(x.name) {
				out = append(out, x.id)
			}
		}
	}
	for _, b := range h.bodies {
		if isOf(b.name) {
			out = append(out, b.id)
		}
	}
	return out, nil
}

// Effects are the numbers, from 1 on, of all that the history of a run and of the runs below it did: the tries
// of one effect have one number, each by its place and by the name that undo has for it.
type Effects struct {
	ByTry  map[TryID]int
	ByName map[string]int
}

// Effects reads them.
func (q Readers) Effects(ctx context.Context) (Effects, error) {
	h, err := q.read(ctx)
	out := Effects{map[TryID]int{}, map[string]int{}}
	for i, t := range h.things {
		for _, x := range t.tries {
			out.ByTry[x.id], out.ByName[x.name] = i+1, i+1
		}
	}
	return out, err
}

// Runs are the run and those below it, each with the path that leads to it.
func (q Readers) Runs(ctx context.Context) (map[journal.RunID]string, error) {
	h, err := q.read(ctx)
	return h.paths, err
}

// IsBelow reports whether the path leads through at. "" is the run itself.
func IsBelow(path, at string) bool { return at == "" || strings.HasPrefix(path, at+"/") }

// IsAttempt reports whether a part of a name says which attempt or generation did it.
func IsAttempt(part string) bool { return attemptOrGeneration.MatchString(part) }

// attemptOrGeneration is the part of a name that says which attempt or generation did it.
var attemptOrGeneration = regexp.MustCompile(`^[ag][0-9]+$`)

// itemHash is the part of a name that says which item of a Spawn did it.
var itemHash = regexp.MustCompile(`^[0-9a-f]{5,}$`)

// PathOf is the path that a name of undo or of Standings speaks of.
func PathOf(name string) string {
	var path []string
	for p := range strings.SplitSeq(name, "/") {
		if !IsAttempt(p) && p != journal.FromBody && p != "" {
			p = strings.TrimSuffix(p, "#0")
			if itemHash.MatchString(p) { // Standings cuts it, and undo does not
				p = p[:4]
			}
			path = append(path, p)
		}
	}
	return strings.Join(path, "/")
}
