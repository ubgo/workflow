package agree

import (
	"cmp"
	"context"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// The list at the end of the error of a run: "; may still stand: NAME, NAME and 2 more (undo.Plan says what does)".
const (
	listMark    = "; may still stand: "
	listEnd     = " (undo.Plan says what does)"
	nothingLeft = "; nothing of that is left" // behind such a list of a run below, by any run above it
	wentOnSince = "; a run below it was started again alone since: ask undo.Plan what stands before you pay or give back by hand"
	bodyName    = "the work of the body"
	deletedMark = "deleted:" // stands for the words of a deleted history while the list is cut at its commas
)

// The kinds of an error that hides something, or sends a person to the wrong thing.
const (
	errorMisses     = "the error of the run leaves out what stands or may"
	errorForGood    = "the error of the run is permanent, and something stands or may"
	errorListsGood  = "the error of the run is permanent, and lists what may still stand"
	errorQuotes     = "the error of the run quotes the list of a run below, and says nothing of its own"
	errorNamesBack  = "the error of the run names a call of its own of which nothing is left"
	errorNamesNone  = "the error of the run names what no history has"
	skipTakesOther  = "undo.Skip of a name in the error of the run settles something else too"
	skipLeavesThing = "undo.Skip takes a name in the error of the run, and leaves something of it"
	skipHidesName   = "undo.Skip refuses a name in the error of the run, and does not offer the one that settles it"
)

var (
	moreLeft     = regexp.MustCompile(` and (\d+) more$`)
	deletedWords = regexp.MustCompile(`what generation (\d+) did, whose history was deleted`)
	ofAttempt    = regexp.MustCompile(` of attempt (\d+)$`)
	inGeneration = regexp.MustCompile(`^g(\d+)$`)
	itemPart     = regexp.MustCompile(`^[0-9a-f]{5,}#\d+$`)
)

// ownWord is what the error of a run says itself of what may still stand.
type ownWord struct {
	names []string
	more  int // how many it only counts
	said  bool
}

// ownWordOf reads the end of the error. One that ends with the list of a run below only quotes that. That
// nothing is left may be the word of the run below, with more text behind it: when that is the last word of
// the error, it is true of this one too, or it says more.
func (h *history) ownWordOf(v journal.View) (w ownWord, quotes bool) {
	msg := strings.TrimSuffix(v.Err.Msg, wentOnSince)
	if last := strings.LastIndex(msg, nothingLeft); last > strings.LastIndex(msg, listMark) {
		return ownWord{said: true}, false
	}
	for run, below := range h.views {
		if run != v.Run && below.Err != nil && strings.Contains(below.Err.Msg, listMark) &&
			strings.HasSuffix(msg, strings.TrimSuffix(below.Err.Msg, wentOnSince)) {
			return w, true
		}
	}
	at := strings.LastIndex(msg, listMark)
	switch {
	case at < 0:
		return w, false
	case !strings.HasSuffix(msg, listEnd):
		return w, true
	}
	list := strings.TrimSuffix(msg[at+len(listMark):], listEnd)
	if m := moreLeft.FindStringSubmatch(list); m != nil {
		w.more, _ = strconv.Atoi(m[1])
		list = strings.TrimSuffix(list, m[0])
	}
	w.said, w.names = true, strings.Split(deletedWords.ReplaceAllString(list, deletedMark+"$1"), ", ")
	return w, false
}

// at is where a run did something: a call, the body with the key "", or a whole deleted generation.
type at struct {
	run                 journal.RunID
	generation, attempt int
	key                 string
	isDeleted           bool
}

func atOf(x journal.Standing) at {
	if x.Pruned {
		return at{run: x.Run, generation: x.Generation, isDeleted: true}
	}
	return at{x.Run, x.Generation, x.Attempt, x.Record.Key, false}
}

// led is what a name of the list leads to: things that runs did, and runs with all below them.
type led struct {
	things  map[at]bool
	runs    map[journal.RunID]bool
	isThere bool // the history has what it names, or had it until that was deleted
}

// stretchesOf are the parts of the history of the run, the newest last.
func stretchesOf(v journal.View) []journal.Stretch {
	return append(slices.Clone(v.Past), journal.Stretch{Generation: v.Generation, Attempt: v.Attempt, Records: v.Records, Children: v.Children})
}

// lead follows the name from the run, as a person who reads it does: a generation or the newest one, an
// attempt or the newest one of that, a call, and from there the runs that it started.
func (h *history) lead(run journal.RunID, name string, to *led) {
	v, isThere := h.views[run]
	if !isThere { // it was deleted since
		to.isThere, to.runs[run] = true, true
		return
	}
	first, rest, _ := strings.Cut(name, "/")
	generation, attempt := v.Generation, 0
	if m := inGeneration.FindStringSubmatch(first); m != nil {
		generation, _ = strconv.Atoi(m[1])
		first, rest, _ = strings.Cut(rest, "/")
	}
	if m := ofAttempt.FindStringSubmatch(first); m != nil {
		attempt, _ = strconv.Atoi(m[1])
		first = strings.TrimSuffix(first, m[0])
	}
	if number, isDeleted := strings.CutPrefix(first, deletedMark); isDeleted {
		generation, _ = strconv.Atoi(number)
	}
	parts := slices.DeleteFunc(stretchesOf(v), func(s journal.Stretch) bool { return s.Generation != generation })
	newest := 0
	for _, s := range parts {
		newest = max(newest, s.Attempt)
	}
	for _, s := range parts {
		switch {
		case s.Pruned != nil:
			to.isThere, to.things[at{run: run, generation: generation, isDeleted: true}] = true, true
		case s.Attempt != cmp.Or(attempt, newest):
		case first == bodyName:
			to.isThere, to.things[at{run, generation, s.Attempt, "", false}] = true, true
		default:
			h.leadOn(run, s, first, rest, to)
		}
	}
}

// leadOn follows the name through the call with the key.
func (h *history) leadOn(run journal.RunID, s journal.Stretch, key, rest string, to *led) {
	if !slices.ContainsFunc(s.Records, func(r journal.Record) bool { return r.Key == key }) {
		return
	}
	if rest == "" {
		to.isThere, to.things[at{run, s.Generation, s.Attempt, key, false}] = true, true
	}
	item, below, _ := strings.Cut(rest, "/")
	isItem := itemPart.MatchString(item)
	if isItem {
		rest = below
	}
	for _, l := range s.Children {
		switch {
		case l.Record != key, isItem && !strings.HasPrefix(l.Identity[strings.LastIndex(l.Identity, "/")+1:], strings.TrimSuffix(item, "#0")):
		case rest == "":
			to.isThere, to.runs[l.Run] = true, true
		default:
			h.lead(l.Run, rest, to)
		}
	}
}

// covers reports whether what Standings speaks of is something that the name leads to, or below it.
func (h *history) covers(to *led, x journal.Standing) bool {
	if to.things[atOf(x)] {
		return true
	}
	for run, isCalled := x.Run, true; isCalled; run, isCalled = h.up[run] {
		if to.runs[run] {
			return true
		}
	}
	return false
}

// standingOf is the line that Standings would have for the call.
func standingOf(x TryID) journal.Standing {
	return journal.Standing{Run: x.Run, Stand: journal.Stand{Generation: x.Generation, Attempt: x.Attempt, Record: journal.Record{Key: x.Key}}}
}

// isOwnCall reports whether the name leads to a call of the run itself that is no child: what became of it
// the run reads in its own history.
func (h *history) isOwnCall(run journal.RunID, to *led) bool {
	for _, t := range h.things {
		if t.has(func(x try) bool { return x.id.Run == run && to.things[atOf(standingOf(x.id))] }) {
			return true
		}
	}
	return false
}

// Ends is the last end of each run that somebody saw, made with Ends{}.
type Ends map[journal.RunID]seenEnd

// seenEnd is an error of a run, and the number of the last thing that the run had saved when it was seen.
type seenEnd struct {
	generation, attempt int
	pass                time.Time
	words               string // of the error, without those of a restart
	last                int64
}

// See keeps what v had saved, when v failed and nobody saw that error yet. A run that is resumed fails
// again in the same attempt, with a new error; the old one stays as it was seen first.
func (e Ends) See(v journal.View) {
	if v.Status != journal.RunFailed || v.Err == nil {
		return
	}
	if seen, isSeen := e[v.Run]; isSeen && seen.isOf(v) {
		return
	}
	now := seenEnd{generation: v.Generation, attempt: v.Attempt, pass: v.LastPass, words: withoutRestart(v.Err.Msg)}
	all := slices.Concat(v.Records, v.Page)
	for _, s := range v.Past { // a generation may fail before it saved anything
		all = append(all, s.Records...)
	}
	for _, r := range all {
		now.last = max(now.last, r.Seq)
	}
	e[v.Run] = now
}

// isOf reports whether the error of v is the one that was seen.
func (s seenEnd) isOf(v journal.View) bool {
	return v.Err != nil && s.generation == v.Generation && s.attempt == v.Attempt && s.pass.Equal(v.LastPass) && s.words == withoutRestart(v.Err.Msg)
}

// withoutRestart is the error without the words that a restart adds to it.
func withoutRestart(msg string) string { return strings.Replace(msg, wentOnSince, "", 1) }

// isLater reports whether no error could know of it: the run had heard of its child that nothing of it is
// left, and the FIRST restart of the child alone, or of a run below it, that came after that is one from
// after the error was written. What the run had not heard, what it heard to be left, and a restart before
// the error are no excuse. The numbers that the run gives to all it saves say what came first, since the
// clocks of a host and of the store may be apart.
func (h *history) isLater(v journal.View, x journal.Standing) bool {
	child := h.childAbove(v.Run, x.Run)
	told := h.told[child]
	if !told.nothing {
		return false
	}
	first, last := int64(0), int64(0)
	for _, line := range v.Page {
		if !strings.Contains(string(line.Output), startedAlone) {
			continue
		}
		last = max(last, line.Seq)
		if line.Seq > told.seq && (first == 0 || line.Seq < first) && strings.Contains(string(line.Output), "run "+string(child)+startedAlone) {
			first = line.Seq
		}
	}
	if seen, isSeen := h.ended[v.Run]; isSeen && seen.isOf(v) {
		return first > seen.last
	}
	// The error takes no number, and a run that sleeps saves nothing until it wakes: a restart after the
	// last call may still be one from before the error. The words that are added to an error that is there
	// already prove that the last restart came after it, and no other.
	return first > h.lastSeq(v) && first == last && saysItWentOn(v)
}

// saysItWentOn reports whether the words of a restart were added to the error of the run itself. Those that
// it quotes from a run below do not count.
func saysItWentOn(v journal.View) bool {
	has := func(err *journal.SavedError) bool { return err != nil && strings.Contains(err.Msg, wentOnSince) }
	return has(v.Err) && !slices.ContainsFunc(v.Records, func(r journal.Record) bool { return has(r.Err) || strings.Contains(string(r.Output), wentOnSince) })
}

// childAbove is the run that the run itself called and that the other one is, or is below: "" for the run
// itself.
func (h *history) childAbove(run, below journal.RunID) journal.RunID {
	for below != run {
		up, isCalled := h.up[below]
		if !isCalled {
			return ""
		}
		if up == run {
			return below
		}
		below = up
	}
	return ""
}

// heardTo is the highest number of what the run may have heard before it ended: of what it had when somebody
// saw its error, else of what is surely older than the last thing that it did. The times do not say it, since
// a signal has that of the store and a pass that of its host.
func (h *history) heardTo(v journal.View) int64 {
	if seen, isSeen := h.ended[v.Run]; isSeen && seen.isOf(v) {
		return seen.last
	}
	return h.lastSeq(v) - 1
}

// lastSeq is the number of the last thing that the current attempt did before it ended.
func (h *history) lastSeq(v journal.View) (last int64) {
	took := map[string]bool{}
	for _, r := range v.Records {
		took[r.Took] = true
	}
	for _, r := range v.Records {
		if r.Kind != journal.KindSignal || took[r.Key] {
			last = max(last, r.Seq)
		}
	}
	return last
}

// startedAlone is what the page of a run says behind the name of a child that is started again alone, or
// that has such a run below it.
const startedAlone = ", below this one, was started again alone"

// thingsAt are the things whose tries Standings speaks of one by one: several tries under one key are one.
func (h *history) thingsAt() map[at]*thing {
	out := map[at]*thing{}
	for _, t := range h.things {
		for _, x := range t.tries {
			out[at{x.id.Run, x.id.Generation, x.id.Attempt, x.id.Key, false}] = t
		}
	}
	return out
}

// mayStand are the lines of Standings that the error of the run must not hide: what stands or may, and a
// run that still works, for it may pay in a minute. A run that gives something back is not one: what it
// gives back is in doubt itself.
func (h *history) mayStand(s *said) (out []journal.Standing) {
	for _, x := range s.all {
		if isOpen(x) || x.Live && !h.isBack[x.Run] {
			out = append(out, x)
		}
	}
	return out
}

// knewAtEnd is what Standings says to the failed run as it knew itself when it failed: an undo of its last
// attempt began later.
func knewAtEnd(v journal.View, read journal.ReadRun) (*said, error) {
	before, knew := v, &said{}
	before.Undone = nil
	return knew, journal.Standings(func(id journal.RunID) (journal.View, error) {
		if id == v.Run {
			return before, nil
		}
		return read(id)
	}, v.Run, func(x journal.Standing) error {
		knew.all = append(knew.all, x)
		return nil
	})
}

// heldError is what the check of an error came to.
type heldError struct {
	isHeld bool
	spare  bool // it names something of which nothing is left: too much, which costs a look
	later  bool // it cannot know of something that came after it
	leads  map[string]*led
}

// holdError holds the error of the failed run to Standings:
//   - what stands or may, and a run that still works, is below a name of its list, or is one of those that
//     it only counts;
//   - a permanent one has no list, and then nothing of that is there;
//   - one that quotes the list of a run below ends with a word of its own;
//   - each name leads to something, and not to a call of the run itself that left nothing.
//
// An error that is not permanent and has no list says nothing of what is left.
func (h *history) holdError(v journal.View, s *said, say func(kind, name string)) (out heldError) {
	if v.Status != journal.RunFailed || v.Err == nil {
		return out
	}
	word, quotes := h.ownWordOf(v)
	isForGood := slices.Contains(strings.Split(v.Err.Code, "+"), "permanent")
	if quotes {
		say(errorQuotes, "the run")
	}
	if isForGood && len(word.names) > 0 {
		say(errorListsGood, strings.Join(word.names, ", "))
	}
	if quotes || !word.said && !isForGood {
		return out
	}
	out.isHeld, out.leads = true, map[string]*led{}
	open, thingAt := h.mayStand(s), h.thingsAt()
	isCovered := map[*thing]bool{}
	hidden := slices.Clone(open)
	for _, name := range word.names {
		to := &led{things: map[at]bool{}, runs: map[journal.RunID]bool{}}
		h.lead(v.Run, name, to)
		out.leads[name] = to
		isOf, leaves := func(x journal.Standing) bool { return h.covers(to, x) }, false
		for _, x := range open {
			if t := thingAt[atOf(x)]; t != nil && t.has(func(y try) bool { return h.covers(to, standingOf(y.id)) }) {
				isCovered[t], leaves = true, true
			}
			leaves = leaves || isOf(x)
		}
		switch {
		case !to.isThere:
			say(errorNamesNone, name)
		case !leaves && h.isOwnCall(v.Run, to):
			say(errorNamesBack, name)
		case !leaves:
			out.spare = true
		}
		hidden = slices.DeleteFunc(hidden, isOf)
	}
	missing, calls := map[string]bool{}, map[any]bool{}
	for _, x := range hidden {
		switch t := thingAt[atOf(x)]; {
		case t != nil && isCovered[t]:
		case h.isLater(v, x):
			out.later = true
		default:
			missing[cmp.Or(PathOf(x.Path+"/"+x.Record.Key), "the run itself")] = true
			calls[h.ownCall(v, x, t)] = true
		}
	}
	if len(calls) > word.more {
		kind := errorMisses
		if isForGood {
			kind = errorForGood
		}
		say(kind, strings.Join(sortedKeys(missing), ", "))
	}
	return out
}

// ownCall is the call of the run itself that the thing t, of which x speaks, belongs to. The list counts
// these: a name on it is that of a call, with all that the runs below it did. Two attempts that asked one
// child are one, and two that each had a child of their own are two.
func (h *history) ownCall(v journal.View, x journal.Standing, t *thing) any {
	child := h.childAbove(v.Run, x.Run)
	for _, s := range slices.Backward(stretchesOf(v)) {
		for _, l := range s.Children {
			if l.Run == child {
				return at{v.Run, s.Generation, s.Attempt, l.Record, false}
			}
		}
	}
	if t != nil {
		return t
	}
	return atOf(x)
}

func sortedKeys(of map[string]bool) (out []string) {
	for k := range of {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// holdSkips gives each name of the list to undo.Skip, as a person does who gave that back by hand. Undo takes
// it for just what the name leads to, or refuses it and offers the names that settle that.
func (q Readers) holdSkips(ctx context.Context, h *history, s *said, leads map[string]*led, say func(kind, name string)) {
	thingOf := map[string]*thing{}
	for _, t := range h.things {
		for _, x := range t.tries {
			thingOf[x.name] = t
		}
	}
	for name, to := range leads {
		if strings.Contains(name, deletedMark) {
			continue // undo has a name of its own for a deleted history
		}
		of := map[string]bool{}    // what undo asks about or would give back, of what the name leads to
		for _, x := range s.asks { // undo settles a thing by the name of any of its tries
			if t := thingOf[x]; t != nil && t.has(func(x try) bool { return h.covers(to, standingOf(x.id)) }) {
				of[x] = true
			}
		}
		if len(of) == 0 {
			continue
		}
		left, isBack, err := q.asksFor(ctx, s.store, name)
		if err != nil {
			if offers, isSaid := offeredBy(err); isSaid && slices.ContainsFunc(sortedKeys(of), func(x string) bool { return !slices.Contains(offers, x) }) {
				say(skipHidesName, name)
			}
			continue
		}
		leaves, takes := skipped(of, s.asks, left, isBack, thingOf)
		for _, x := range leaves {
			say(skipLeavesThing, name+" leaves "+x)
		}
		for _, x := range takes {
			say(skipTakesOther, name+" takes "+x)
		}
	}
}

// skipped compares what undo asks about before and after a Skip whose name leads to the things of: it
// leaves some of these, or takes others. What undo shows as given back, now that it has no question
// about it, is not taken, nor is a thing that has the name of another try now. Of a request that went
// out with a key and without, undo asks about each try by itself, so that a Skip of one passes over no
// other: such a thing may be left.
func skipped(of map[string]bool, before, after, isBack []string, thingOf map[string]*thing) (leaves, takes []string) {
	isIn := func(names []string, x string) bool {
		return slices.ContainsFunc(names, func(n string) bool { return n == x || thingOf[n] != nil && thingOf[n] == thingOf[x] })
	}
	for _, x := range before {
		switch {
		case of[x] && isIn(after, x) && !thingOf[x].isHalf:
			leaves = append(leaves, x)
		case !of[x] && !isIn(after, x) && !isIn(isBack, x):
			takes = append(takes, x)
		}
	}
	return leaves, takes
}

// offeredBy are the names that the refusal of undo.Skip offers, when it names them all.
func offeredBy(err error) ([]string, bool) {
	_, list, isSaid := strings.Cut(err.Error(), "The names that settle something: ")
	return strings.Split(list, ", "), isSaid && !moreLeft.MatchString(" "+list) && !strings.Contains(list, ", and ")
}

// asksFor are the names of all that undo would give back or asks a person about, when that person skips these,
// and of what it shows as given back already.
func (q Readers) asksFor(ctx context.Context, st journal.InlineStore, skip ...string) (out, isBack []string, err error) {
	plan, err := undo.Plan(ctx, st, q.Run, q.Actions, undo.Skip(skip...))
	var left *undo.NotCoveredError
	switch {
	case errors.As(err, &left):
		out = slices.Clone(left.Keys)
		plan, err = undo.Plan(ctx, st, q.Run, q.Actions, undo.Skip(append(slices.Clone(left.Keys), skip...)...))
		if err != nil {
			return nil, nil, err
		}
	case err != nil:
		return nil, nil, err
	}
	for _, e := range plan.Effects {
		if e.Undone {
			isBack = append(isBack, e.Key)
		} else {
			out = append(out, e.Key)
		}
	}
	return out, isBack, nil
}
