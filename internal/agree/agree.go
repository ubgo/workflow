// Package agree asks all who read the history of a run what became of each charge and each
// refund in it, and says where two of them contradict one another. Only tests use it: the
// random orders (journal/journaltest/lives) and the money table of undo.
package agree

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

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
	Asked []string // AskedUndo, AskedReset, AskedError, AskedPruned
}

// Who a Report says was asked.
const (
	AskedUndo   = "undo was asked about the history"
	AskedReset  = "a reset was asked about the history"
	AskedError  = "the error of the run was held to the history"
	AskedPruned = "undo was asked about a history of which a part was deleted"
)

// thing is one effect outside: a charge or a refund, with all its tries.
type thing struct {
	path     string // the calls that lead to it, without attempts and generations
	key      string // the key it was sent under, "" for none
	request  string // the same as the history keeps it: a no to it is counted apart
	action   string
	tries    []try // the newest first
	isRefund bool  // it gave something back
	isBody   bool  // it is no call: the body of a plain job did it
	isMixed  bool  // its request was sent by several actions, or with a key and without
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
	gone   bool                     // a run of it is not there any more
	pruned []prunedLine             // the stretches whose history was deleted
	bodies []try                    // the body of each attempt that is kept
	live   bool                     // some run may still act
	late   []string                 // the paths of the runs that went on after the call that started them
	gaveUp []string                 // the paths of the runs whose newest call was over before they told how they ended
	paths  map[journal.RunID]string // the calls that lead to each run
	sent   map[string][]*thing      // the things whose calls carry the request, as the history keeps it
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

// isPruned reports whether the name leads through a generation whose history was deleted. A run
// that started again may have two generations of one number: a name of the one that is still there
// is then taken for one of the other, and is not held to anything.
func (h *history) isPruned(name string) bool {
	parts := strings.Split(name, "/")
	return slices.ContainsFunc(h.pruned, func(l prunedLine) bool {
		for i, p := range parts {
			if p == fmt.Sprintf("g%d", l.n) && PathOf(strings.Join(parts[:i], "/")) == l.path {
				return true
			}
		}
		return false
	})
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
	over   time.Time // when it heard the end of its child, or gave up
	gaveUp bool      // it never heard the end, as when its time was up
}

// read walks the run and those below it.
func (q Readers) read(ctx context.Context) (*history, error) {
	h := &history{views: map[journal.RunID]journal.View{}, paths: map[journal.RunID]string{}, sent: map[string][]*thing{}}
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
	h.views[run], h.paths[run] = v, PathOf(prefix)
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
	callers, order := map[journal.RunID][]caller{}, []journal.RunID{}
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
			over, heard := heardEnd(v, s, s.Records[at])
			callers[l.Run] = append(callers[l.Run], caller{s.Records[at], l.Identity, who, over, !heard})
		}
	}
	h.markMixed(byID)
	for _, child := range order {
		by := callers[child]
		slices.SortStableFunc(by, func(a, b caller) int { return cmp.Compare(b.record.Seq, a.record.Seq) })
		gives := isRefund || givesBack(by)
		if err := h.walk(ctx, st, child, by[0].name+"/", gives); err != nil {
			return err
		}
		// The last end of a child speaks for its older calls too, so the newest call alone counts.
		switch below := h.views[child]; {
		case by[0].gaveUp:
			h.gaveUp = append(h.gaveUp, h.paths[child])
		case below.LastPass.After(by[0].over) || below.Ended.After(by[0].over):
			h.late = append(h.late, h.paths[child])
		}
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

// heardEnd reports whether the call heard the end of its child, and when. A Spawn is done once its
// children are started, and hears in a signal that all ended. One that comes after the last pass of
// its run is heard by nobody.
func heardEnd(v journal.View, s journal.Stretch, r journal.Record) (at time.Time, heard bool) {
	if r.Kind != journal.KindSpawn {
		return r.Ended, r.Status == journal.StatusDone || r.Err != nil && r.Err.End != nil
	}
	instance := cmp.Or(s.Instance, v.Instance)
	name := journal.Address{Instance: instance, Attempt: r.Attempt, Key: r.Key}.GroupSignal()
	for _, part := range append([]journal.Stretch{{Records: v.Records}}, v.Past...) {
		for _, x := range part.Records {
			if x.Kind == journal.KindSignal && x.ID == name {
				return x.At, !x.At.After(v.LastPass)
			}
		}
	}
	return time.Time{}, false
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
			t.isMixed = t.isMixed || slices.ContainsFunc(same, func(o *thing) bool { return o.action != t.action || (o.key == "") != (t.key == "") })
		}
	}
}

// isAt reports whether one of the tries was made at the path, and isIn there or below it: an older
// attempt may have made the call at another place than the newest one.
func (t *thing) isAt(path string) bool {
	return t.path == path || t.has(func(x try) bool { return PathOf(x.name) == path })
}

func (t *thing) isIn(path string) bool {
	return t.isAt(path) || IsBelow(t.path, path) || t.has(func(x try) bool { return IsBelow(PathOf(x.name), path) })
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
	reasons   map[string]string // why undo asks a person, by the name of the try
	reset     map[*thing]string // nil: no reset lists what was done
	plan      *journal.ResetPlan
	isPlanned bool // a reset was planned, or refused because something was given back
	isUndone  bool // it was refused because an undo began
}

// Contradict asks all of them. A run that may still act, or one that is gone, is not asked about:
// there the readers may each be as careful as they like. Of a generation whose history was deleted
// they know one line, and of the others as much as before.
func (q Readers) Contradict(ctx context.Context) (Report, error) {
	var found []Contradiction
	h, err := q.read(ctx)
	if err != nil || h.gone || h.live {
		return Report{}, err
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
	q.askReset(h, &s, read)
	listed := &s
	if s.isUndone { // the refusal for an undo has no list: hold the one that it came before
		listed = &said{standings: map[*thing]string{}, began: map[*thing]bool{}, undo: s.undo}
		if err := q.askStandings(h, listed, unmarked(read)); err != nil {
			return Report{}, err
		}
		if q.askReset(h, listed, unmarked(read)); listed.isUndone {
			return Report{}, errors.New("the history without its marks is refused for an undo")
		}
	}
	sayListed := sayBy(listed)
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
		if state, ok := listed.reset[t]; listed.reset != nil && (ok || listed.standings[t] != nothing) && cmp.Or(state, nothing) != listed.listWord(t) {
			sayListed(t, "the list of a reset and Standings contradict one another", "")
		}
	}
	h.holdPruned(&s, isAsked, say)
	h.holdNotes(listed, sayListed)
	found = append(found, q.holdUndoWords(h, &s, read)...)
	isHeld := h.holdError(h.views[q.Run], &s, say)
	var asked []string
	for who, is := range map[string]bool{AskedUndo: isAsked, AskedReset: listed.isPlanned, AskedError: isHeld, AskedPruned: isAsked && len(h.pruned) > 0} {
		if is {
			asked = append(asked, who)
		}
	}
	return Report{found, asked}, nil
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
	err := journal.Standings(read, q.Run, func(x journal.Standing) error { s.all = append(s.all, x); return nil })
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
	plan, err := undo.Plan(ctx, q.Store, q.Run, q.Actions)
	var left *undo.NotCoveredError
	var opts []undo.Option
	states := map[string]string{}
	if errors.As(err, &left) {
		s.reasons = Reasons(left)
		for name := range s.reasons {
			states[name] = asksPerson
		}
		opts = append(opts, undo.Skip(left.Keys...))
		plan, err = undo.Plan(ctx, q.Store, q.Run, q.Actions, opts...)
	}
	if err != nil {
		return false, nil // another check holds that undo can plan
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
		if effects = refused.Effects; len(effects) == 0 && view.Undone != nil {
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
	case givenBack:
		if word != givenBack {
			say(t, "undo says given back, and Standings does not", "")
		}
	case asksPerson:
		if word == givenBack || word == nothing || word == stands && !q.mayAsk(t) {
			say(t, "undo asks a person, and Standings says it is clear", s.reasonFor(t))
		}
	}
}

// mayAsk is the list of what undo asks a person about though nobody doubts that it stands:
// it has no action to undo it, one try without a key may have done it twice, or its request went
// out by two actions, or with a key and without.
func (q Readers) mayAsk(t *thing) bool {
	isKnown := slices.ContainsFunc(q.Actions, func(a undo.Action) bool { return a.Name() == t.action })
	return !isKnown || t.isMixed || t.has(func(x try) bool { return x.record.Unsure && !x.record.Keyed })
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

// hasBody reports whether Standings speaks of the body of a plain job at the path or below it.
func (s *said) hasBody(path string) bool {
	return slices.ContainsFunc(s.all, func(x journal.Standing) bool {
		at := PathOf(x.Path)
		return x.Record.Key == "" && x.Word != journal.UndoneDone && (at == path || IsBelow(at, path))
	})
}

// isCurrent reports whether the thing was done in the current generation of the run, or below it: a
// reset makes nothing of an older generation again, and its plan owes no list for that.
func (h *history) isCurrent(run journal.RunID, t *thing) bool {
	v := h.views[run]
	isFirst := !slices.ContainsFunc(v.Past, func(s journal.Stretch) bool { return s.Generation != v.Generation })
	return isFirst || t.has(func(x try) bool { return strings.HasPrefix(x.name, fmt.Sprintf("g%d/", v.Generation)) })
}

// bodyAt is what Standings says of the body of a plain job at the path.
func (s *said) bodyAt(path string) (words []journal.Standing) {
	for _, x := range s.all {
		if x.Body() && PathOf(x.Path) == path {
			words = append(words, x)
		}
	}
	return words
}

// isAround reports whether one of the runs is at the path, below it or above it.
func isAround(path string, runs ...string) bool {
	return slices.ContainsFunc(runs, func(at string) bool { return at == path || IsBelow(at, path) || IsBelow(path, at) })
}

// isFrom reports whether one of the runs is at the path or above it. A deleted history is excused
// by those alone: what went on below it belongs to a generation that is still there.
func isFrom(path string, runs ...string) bool {
	return slices.ContainsFunc(runs, func(at string) bool { return at == path || IsBelow(path, at) })
}

// words are all that Standings says, for a report.
func (s *said) words() (out []string) {
	for _, x := range s.all {
		out = append(out, fmt.Sprintf("%s g%d a%d %s %s %q by %q, done %v", x.Path, x.Generation, x.Attempt, x.Record.Key, x.Record.Status, x.Word, x.By, x.Done))
	}
	return out
}

// moreLeft ends the list of the error when there are too many to name.
var moreLeft = regexp.MustCompile(` and \d+ more\b`)

// deletedWords are what the error says of a generation whose history was deleted.
var deletedWords = regexp.MustCompile(`what generation (\d+) did, whose history was deleted`)

// deletedMark stands for those words while the list is cut at its commas.
const deletedMark = "deleted:"

// ofAttempt is behind the name of what an older attempt left, in the error of a run.
var ofAttempt = regexp.MustCompile(` of attempt (\d+)`)

const nobodyKnows = " (nobody knows whether it was done)"

// holdError holds what the error of the failed run says of what is left: a permanent one says that
// nothing is, and another may end with a list. It reports whether the error says anything.
//
// The error is made of the saved calls of the run and asks no other run. So two differences are
// meant. A call that gave up before its child ended is never given back for sure, since the child
// may have acted after the refund: the error may name it, whatever became of the child. And of a
// child that went on after its call was over, as when an operator started it again, the error
// knows nothing.
//
// A third one is of a deleted history that had started children: its line does not keep what they
// told, so the error may name it though the call above it was given back.
func (h *history) holdError(v journal.View, s *said, say func(t *thing, kind, how string)) bool {
	if v.Status != journal.RunFailed || v.Err == nil {
		return false
	}
	left := h.allLeft(s)
	if slices.Contains(strings.Split(v.Err.Code, "+"), "permanent") { // a list in it is that of a run below, which it quotes
		for _, t := range left {
			say(t, "the error of the run is permanent, and Standings says that something is left", v.Err.Msg)
		}
		return true
	}
	at := strings.LastIndex(v.Err.Msg, listMark)
	if at < 0 || h.isQuoted(v) {
		return false
	}
	list := undoWords.ReplaceAllString(v.Err.Msg[at+len(listMark):], "") // holdUndoWords asks for these words, and for the next
	list = mayBeBackWords.ReplaceAllString(list, "")
	more := moreLeft.FindStringIndex(list)
	if more != nil {
		list = list[:more[0]]
	}
	isWhole := more == nil          // the list names all that is left
	listed := map[string][]string{} // by path, what it says there: the name alone, or that nobody knows. Two calls may have one name
	bodies := map[string]bool{}     // the paths of the jobs whose body it names
	deleted := map[generation]bool{}
	for name := range strings.SplitSeq(deletedWords.ReplaceAllString(list, deletedMark+"$1"), ", ") {
		bare := strings.TrimSuffix(name, nobodyKnows)
		if !s.hasLeft(v, bare) {
			say(&thing{path: PathOf(bare), action: bare}, "the error of the run names an attempt of a call of which Standings says that nothing is left", v.Err.Msg[at:])
		}
		name, bare = ofAttempt.ReplaceAllString(name, ""), ofAttempt.ReplaceAllString(bare, "")
		if of, n, isDeleted := strings.Cut(bare, deletedMark); isDeleted {
			number, _ := strconv.Atoi(n)
			g := generation{PathOf(of), number}
			words := s.deletedAt(g)
			deleted[g], isWhole = true, isWhole && len(words) > 0 // else the words of a run below, of its own
			if len(words) > 0 && !slices.ContainsFunc(words, isOpen) && !h.isCareful(g, words) && !isFrom(g.path, slices.Concat(h.late, h.gaveUp)...) {
				say(deletedAt(g.path, g.n), "the error of the run names a deleted history that Standings says is given back", v.Err.Msg[at:])
			}
			continue
		}
		if of, isBody := strings.CutSuffix(bare, "the work of the body"); isBody {
			if words := s.bodyAt(PathOf(of)); len(words) > 0 {
				bodies[PathOf(of)] = true
				if !slices.ContainsFunc(words, isOpen) && !isAround(PathOf(of), slices.Concat(h.late, h.gaveUp)...) {
					say(bodyOf(PathOf(of)), "the error of the run names a body that Standings says is given back", v.Err.Msg[at:])
				}
				continue
			}
		}
		path := PathOf(bare)
		if strings.Contains(bare, " ") || !h.isPlace(path, s) || h.isPruned(bare) {
			isWhole = false // of a generation that is gone, or the words of a run below, of its own calls
			continue
		}
		listed[path] = append(listed[path], strings.TrimPrefix(name, bare))
	}
	for _, path := range slices.Sorted(maps.Keys(listed)) {
		h.holdNamed(path, listed[path], s, func(t *thing, kind string) {
			say(t, kind, fmt.Sprintf("%s; all that Standings says: %q", v.Err.Msg[at:], s.words()))
		})
	}
	for _, t := range left {
		isNamed := slices.ContainsFunc(slices.Collect(maps.Keys(listed)), t.isIn)
		if isWhole && !isNamed && !(t.isBody && bodies[t.path]) && !deleted[generation{t.path, t.deleted}] {
			say(t, "the error of the run leaves out what Standings says is left", v.Err.Msg[at:])
		}
	}
	return true
}

// hasLeft reports whether Standings says that something is left of what the name speaks of, or may
// be, when that is a call or the body of the run v itself in an attempt that the name tells. Of any
// other name it is true: holdNamed asks that, and what a child left is said of the child's calls.
func (s *said) hasLeft(v journal.View, name string) bool {
	name = strings.TrimPrefix(name, fmt.Sprintf("g%d/", v.Generation))
	at := ofAttempt.FindStringSubmatchIndex(name)
	if at == nil || at[1] != len(name) || strings.Contains(name, "/") {
		return true
	}
	key, number := name[:at[0]], name[at[2]:at[3]]
	isBody := key == "the work of the body"
	isOwn := func(r journal.Record) bool {
		return r.Key == key && (r.Kind == journal.KindDo || r.Kind == journal.KindRun)
	}
	isThere := slices.ContainsFunc(v.Past, func(x journal.Stretch) bool { // else the words of a run below
		return x.Generation == v.Generation && strconv.Itoa(x.Attempt) == number &&
			(isBody && x.Trace() != "" || slices.ContainsFunc(x.Records, isOwn))
	})
	return !isThere || slices.ContainsFunc(s.all, func(x journal.Standing) bool {
		return x.Path == "" && x.Generation == v.Generation && strconv.Itoa(x.Attempt) == number && isOpen(x) &&
			(isBody && x.Body() || x.Record.Key == key)
	})
}

// listMark begins the list of what is left, at the end of an error.
const listMark = "; not given back: "

// isQuoted reports whether the list in the error is that of a run below, which the error only
// quotes: it ends with the whole error of that run, behind the name of a call. The names in it are
// those of the run below, and it was true when that one ended.
func (h *history) isQuoted(v journal.View) bool {
	ends := func(msg string) bool {
		before, is := strings.CutSuffix(v.Err.Msg, msg)
		return is && strings.Contains(msg, listMark) && strings.HasSuffix(before, ": ")
	}
	for _, r := range v.Records {
		if r.Err != nil && ends(r.Err.Msg) {
			return true
		}
	}
	for run, below := range h.views {
		if run != v.Run && below.Err != nil && ends(below.Err.Msg) {
			return true
		}
	}
	return false
}

// isCareful reports whether a compensation of a call above gave the deleted generation back, and its
// line does not say what the children that it had started told.
func (h *history) isCareful(g generation, words []journal.Standing) bool {
	hadChildren := slices.ContainsFunc(h.pruned, func(l prunedLine) bool { return l.generation == g && l.children > 0 })
	return hadChildren && slices.ContainsFunc(words, func(x journal.Standing) bool { return x.By != "" })
}

// allLeft are the things, the bodies of plain jobs and the deleted generations of which Standings
// says that they stand, or may, where the run can know it.
func (h *history) allLeft(s *said) (left []*thing) {
	for _, t := range h.things {
		if word := s.standings[t]; word != nothing && word != givenBack && !isAround(t.path, h.late...) {
			left = append(left, t)
		}
	}
	for _, x := range s.all {
		switch at := PathOf(x.Path); {
		case x.Record.Key != "" || !isOpen(x):
		case x.Pruned:
			if !isFrom(at, h.late...) {
				left = append(left, deletedAt(at, x.Generation))
			}
		case !isAround(at, h.late...):
			left = append(left, bodyOf(at))
		}
	}
	return left
}

// deletedAt is what Standings says of the generation whose history was deleted.
func (s *said) deletedAt(g generation) (words []journal.Standing) {
	for _, x := range s.all {
		if x.Pruned && x.Generation == g.n && PathOf(x.Path) == g.path {
			words = append(words, x)
		}
	}
	return words
}

// deletedAt is all that a generation did whose history was deleted, for a report.
func deletedAt(path string, n int) *thing {
	return &thing{path: path, action: fmt.Sprintf("what generation %d did, whose history was deleted", n), deleted: n}
}

// bodyOf is the body of the plain job at the path, for a report.
func bodyOf(path string) *thing {
	return &thing{path: path, action: "the body of a plain job", isBody: true}
}

// isOpen reports whether Standings says that it stands, or may.
func isOpen(x journal.Standing) bool { return x.Word != journal.UndoneDone && !x.Live && !x.Gone }

// isPlace reports whether anything is known at the path or below it: a call, or the body of a job.
func (h *history) isPlace(path string, s *said) bool {
	isIn := func(at string) bool { return at == path || IsBelow(at, path) }
	return slices.ContainsFunc(h.things, func(t *thing) bool { return t.isIn(path) }) ||
		slices.ContainsFunc(s.all, func(x journal.Standing) bool { return x.Record.Key == "" && isIn(PathOf(x.Path)) })
}

// holdNamed holds one name of the list in the error to what Standings says of all at the path.
// words are what stands behind the name, each time that the list has it.
func (h *history) holdNamed(path string, words []string, s *said, say func(t *thing, kind string)) {
	var of []*thing
	for _, t := range h.things {
		if t.isIn(path) {
			of = append(of, t)
		}
	}
	unsure, sure := slices.Contains(words, nobodyKnows), slices.Contains(words, "")
	is := func(states ...string) bool {
		return !slices.ContainsFunc(of, func(t *thing) bool { return !slices.Contains(states, s.standings[t]) })
	}
	switch {
	case isAround(path, h.late...) || isAround(path, h.gaveUp...):
	case len(of) == 0 && !s.hasBody(path):
		say(bodyOf(path), "the error of the run names a body that Standings says is given back")
	case s.hasBody(path): // the body of a plain job below it did something by itself
	case is(nothing, givenBack):
		say(of[0], "the error of the run names what Standings says is given back or did nothing")
	case of[0].isAt(path) && unsure && is(stands), of[0].isAt(path) && sure && is(mayStand):
		say(of[0], "the error of the run and Standings contradict one another")
	}
}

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
