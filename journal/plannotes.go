package journal

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Who says what of a thing that stands, or may, and that a reset may do a second time.
// A new case goes to the builder whose line it fits, so that nothing is told twice.
//
// Of the run itself:
//
//	a call of the current attempt that runs again    plannedCalls (ResetPlan.Again)
//	one that stays and is not over                   notesOnKept
//	the newest body of a plain job                   noteOnBody
//	older attempts of this generation: it is done    notesOnDone
//	the same, and nobody knows whether it is done    unknownBefore (ResetPlan.Unknown)
//	a Do that NextKey names, and that stands or may  notesOnCharged
//	the same, when only an older attempt made it     notesOnEarlier
//	later generations, when the parent began again   notesOnOlder
//	what the body did after a call that failed       notesOnBeside (plan_beside.go)
//	a key that got a no after it may have worked     heldKey.says, which planner.run calls
//
// Of its children, and of theirs (childWalk in questions.go):
//
//	one that starts again: its calls and bodies      notesOnNoKey, for the newest attempt of each generation
//	the same: what only its older attempts did       notesOnOlder, which notesOnNoKey calls
//	one that gets a new run in its place             askAbout: a question, and no note (madeAgain has the words)
//	one that was replaced before this reset          notesOnReplaced
//	one left behind if its call gets another input   notesOnLeft
//	one that may still act                           visit (questions.live)
//
// Two rules keep them apart. What is known to be given back gets no note. And told, where a
// builder has it, holds what is said already: a line that says "is done" stands for one that
// says nobody knows, never the other way (isTold).

// PlannedCall is one call a reset runs again.
type PlannedCall struct {
	Key    string // the call's key in the history, "charge#0"
	Kind   Kind   // which call it is
	Action string // what it calls or waits for (Record.Action)
	// NewKey is the key the call has if its input is unchanged: what workflow.CallKey returns in
	// it. With another input it has another key, and is made beside what it did before, if that
	// stands. An action that is not Keyed, or a Run, need not send it: see NoKey. A Call's or
	// Spawn's is its children's to show.
	NewKey string
	// RaisesKey says that NewKey is not the key the call had last, so the other side
	// takes it for a new request. It is set for a Do that was refused with a definite no
	// or that NextKey names. A Run has a new key at every reset, and it is not set there.
	RaisesKey bool
	// DependsOn are the calls before it that run again too: NewKey holds only
	// if its input does not change with them. Empty: the key holds.
	DependsOn []string
	Status    Status    // how it stands before the reset
	Unknown   bool      // it may have happened
	Ended     time.Time // when it ended; zero: it has not
	// NoKey says a finished or unknown effect is sent again with nothing to
	// dedupe it: an action that does not declare Keyed, or a Run that does
	// not declare ReadOnly, and has an effect (NoEffect).
	NoKey bool
	// EqualTo are the other calls with the same id and input: a reset that
	// changes how many are made moves a key or a decline between them.
	EqualTo []string
	// Children are the children the call starts again.
	Children []ChildLink
	// Signal is the kept signal that a Wait or a Select would take at once, if
	// the calls before it go as they did. A wait with SinceReached passes over what was
	// kept before it, but for what the reset offers again: the plan does not know that.
	Signal string
}

// notesOnKept names each call before the reset point that is between two tries or was cut
// off: the reset keeps it, and the flow makes its next try. A call that waits for its child
// waits on.
func (p *planner) notesOnKept() []string {
	var out []string
	for _, r := range p.calls {
		waits := r.Kind == KindCall && r.Status != StatusRetry && r.Status != StatusSnooze
		if p.runsAgain(r) || r.Finished() || !r.isEffect() || r.hasNoEffect() || waits {
			continue
		}
		note := r.Key + " is kept, and it is not over: when the flow comes to it, its next try is made"
		switch {
		case r.isEffectWithoutKey():
			note += ", with no key, and an earlier one may have done it: look at the other side first"
		case r.Kind == KindDo && r.Keyed:
			note += ", under its key"
		}
		out = append(out, note)
	}
	return out
}

// plannedCalls are the calls that run again.
func (p *planner) plannedCalls() []PlannedCall {
	free := p.freeSignals()
	var out []PlannedCall
	var before []string
	for _, r := range p.calls {
		if !p.runsAgain(r) {
			continue
		}
		c := PlannedCall{
			Key:       r.Key,
			Kind:      r.Kind,
			Action:    r.Action,
			DependsOn: slices.Clone(before),
			Status:    r.Status,
			Unknown:   r.Unknown(),
			Ended:     r.Ended,
			EqualTo:   p.equalTo(r),
		}
		switch r.Kind {
		case KindDo:
			request := r.Request
			if r.isUnasked() { // with the input it had now, or that of the attempt that sent it, it sends that request
				request = cmp.Or(r.Meant, p.named[r.Key].Request)
			}
			n := p.view.Declines[request]
			if c.RaisesKey = p.raise[request]; c.RaisesKey {
				n++
			}
			c.NewKey = WithDecline(request, n)
			c.NoKey = r.isEffectWithoutKey()
		case KindRun:
			c.NewKey = p.view.Instance + "/" + r.ID + "~a" + strconv.Itoa(p.view.Attempt+1)
			c.NoKey = r.isEffectWithoutKey()
		case KindCall, KindSpawn:
			for _, l := range p.view.Children {
				if l.Record == r.Key {
					c.Children = append(c.Children, l)
				}
			}
		case KindWait, KindSelect:
			c.Signal, free = r.takeFrom(free)
		}
		if r.hasAnswer() {
			before = append(before, r.Key)
		}
		out = append(out, c)
	}
	return out
}

// hasAnswer reports whether the call gives the flow something that a later call's
// input may depend on.
func (r Record) hasAnswer() bool { return r.RunsOrWaits() && r.Kind != KindSleep }

// freeSignals are the kept signals no call holds after the reset, in the order a
// run takes them: the store's, whatever their times. With DropSignals, those the calls
// that run again took stay taken. What a child told a call that runs again goes with that
// call: its new children tell anew.
func (p *planner) freeSignals() []Record {
	took := map[string]bool{}
	for _, r := range p.calls {
		if (!p.runsAgain(r) || p.req.DropSignals) && r.Took != "" {
			took[r.Took] = true
		}
	}
	var free []Record
	for _, r := range p.view.Records {
		if r.Kind != KindSignal || took[r.Key] {
			continue
		}
		if to, internal := AddressOf(r.ID); internal {
			if asked, ok := p.call(to.Key); !ok || p.runsAgain(asked) {
				continue
			}
		}
		free = append(free, r)
	}
	slices.SortStableFunc(free, func(a, b Record) int { return cmp.Compare(a.Seq, b.Seq) })
	return free
}

// takeFrom is the key of the signal among the free ones that a Wait or a Select
// takes at once, the first that any of its cases names, and what is left for the
// calls after it. The key is "" when the call has to wait.
func (r Record) takeFrom(free []Record) (key string, left []Record) {
	names := r.signalNames()
	i := slices.IndexFunc(free, func(s Record) bool { return slices.Contains(names, s.ID) })
	if i < 0 {
		return "", free
	}
	return free[i].Key, slices.Delete(slices.Clone(free), i, i+1)
}

// signalNames are the signals that a Wait or a Select may take.
func (r Record) signalNames() []string {
	var names []string
	for _, one := range strings.Split(r.Action, " | ") {
		name, _, _ := strings.Cut(one, " ")
		names = append(names, name)
	}
	return names
}

// equalTo are the other calls that run again and ask for the same as r.
func (p *planner) equalTo(r Record) []string {
	var out []string
	for _, o := range p.calls {
		if o.Key != r.Key && o.Kind == r.Kind && o.ID == r.ID && r.InputFP != "" && o.InputFP == r.InputFP && p.runsAgain(o) {
			out = append(out, o.Key)
		}
	}
	return out
}

// unknownBefore names what the generation's older attempts did whose outcome
// nobody knows, and that no later attempt asked for again under the same key.
func (p *planner) unknownBefore() []string {
	var out []string
	for _, s := range p.view.notEmptied(p.view.Stands()) {
		if s.in.mayStandPruned(p.view.stretches()[0]) {
			out = append(out, fmt.Sprintf("generation %d of attempt %d, which was pruned", s.Generation, s.Attempt)+s.aside())
			continue
		}
		if !s.isOf(p.view.Instance) || s.Attempt == p.view.Attempt || s.happened() || s.Reached || s.GivenBack {
			continue
		}
		out = append(out, fmt.Sprintf("%s of attempt %d", cmp.Or(s.Record.Key, "the body"), s.Attempt)+s.aside())
	}
	return out
}

// noteOnBody says what the newest body of a plain job does once more, which has no
// PlannedCall: with nothing to dedupe it, or under the new key that NextKey gives it.
func (p *planner) noteOnBody() []string {
	now := p.view.stretches()[0]
	end, twice := now.Trace(), now.perhapsTwice(Record{})
	switch {
	case end != BodyDone && end != BodyUnknown:
		return nil
	case !now.BodyKeyed:
		return []string{"the body " + ranWithoutKey + twice}
	case !p.next[BodyKey(p.view.Instance)]: // the identity: the key has moved on after a no
		if twice != "" {
			return []string{"the body is done" + twice + ": ask the provider before it is made again"}
		}
		return nil
	case end == BodyDone:
		return []string{"the body is done" + twice + ", and NextKey gives it a new key: that does it a second time"}
	}
	return []string{"nobody knows whether the body did its work, and NextKey gives it a new key: if it did, that does it a second time"}
}

// ranWithoutKey is what a plan says of a body that is made again.
const ranWithoutKey = "ran, saved no call and " + neverReadKey + ": what it did under no key is done again"

// neverReadKey is said of a body whose work no key names for sure. A worker that died in it
// told nobody whether it read its key.
const neverReadKey = "never read its key, or its worker was lost before that was known"

// notesOnTwice name the calls that are made again and that two tries may have done: of such a
// call PlannedCall shows one.
func (p *planner) notesOnTwice() (notes []string) {
	now := p.view.stretches()[0]
	for _, r := range p.calls {
		if twice := now.perhapsTwice(r); twice != "" && p.runsAgain(r) {
			notes = append(notes, r.Key+" is done"+twice+": ask the provider before it is made again")
		}
	}
	return notes
}

// notesOnDone name what the generation's older attempts did that stands, and that the
// calls of the current attempt do not show: made again without a key or under another
// one, it happens a second time. Of several tries under one key, or of one call without a
// key, the newest that is done is named, also when only an older one is known to be done. The
// older ones of a call without a key stand beside it, so a line of their own counts them.
func (p *planner) notesOnDone() (notes []string) {
	v, body := p.view, BodyKey(p.view.Instance)
	told := map[string]bool{}     // the keys, requests and places that somebody told already
	newest := map[string]string{} // by request the newest key that it stands under, which notesOnEarlier tells of
	var olders olderTries
	for _, h := range p.held {
		told[h.effect] = true
	}
	for _, s := range v.Stands() {
		r, request := s.Record, s.Record.Request
		if s.Body() {
			request = body
		}
		id := cmp.Or(s.effect, request, r.Key)
		if _, has := newest[request]; !has && s.isOf(v.Instance) && !s.GivenBack && s.happened() {
			newest[request] = s.sent
		}
		switch {
		case !s.isOf(v.Instance) || s.GivenBack || !s.happened():
			continue
		case s.Attempt == v.Attempt: // PlannedCall shows it, but not what an older try of its effect did
			told[id] = told[id] || s.Done
			continue
		case r.Kind == KindSpawn, r.Kind == KindCall: // the notes on the children tell it
			continue
		case s.Reached && !p.next[request] && !told[id]:
			continue
		}
		n := v.Declines[request]
		if p.raise[request] {
			n++
		}
		line := olders.line(v, told, id, cmp.Or(r.Key, "the body"), s, WithDecline(request, n))
		if line != "" && !(p.tellsEarlier(request) && s.sent == newest[request]) {
			notes = append(notes, line)
		}
	}
	return append(notes, olders.notes()...)
}

// olderTries are what older attempts did with no key at a place where a newer one did it
// again: each of them stands, and what a plan says of the newest says nothing of these.
type olderTries struct {
	ids      []string // in the order they were found
	names    map[string]string
	attempts map[string][]string
}

// line is what a plan says of s, which stands or may: what becomes of it when its place is
// reached again and the same request goes out under the key next. It is "" when told has the
// id already (isTold): then s is only counted, for notes. Who calls it passes over what has
// its line elsewhere.
func (o *olderTries) line(v View, told map[string]bool, id, name string, s Stand, next string) string {
	if isTold(told, id, s.happened()) {
		o.add(id, name, s)
		return ""
	}
	told[id] = s.happened()
	return fmt.Sprintf("%s of attempt %d %s: %s", name, s.Attempt, s.known(), v.madeAgain(s, next))
}

// add counts s, which stands, under id, when it had no key. name is what a note calls it.
func (o *olderTries) add(id, name string, s Stand) {
	if s.sent != "" || !s.happened() || s.Record.Kind == KindCall || s.Record.Kind == KindSpawn {
		return
	}
	if o.names == nil {
		o.names, o.attempts = map[string]string{}, map[string][]string{}
	}
	if o.names[id] == "" {
		o.ids, o.names[id] = append(o.ids, id), name
	}
	o.attempts[id] = append(o.attempts[id], strconv.Itoa(s.Attempt)+s.aside())
}

// notes has a line for each place, with every older attempt that did it.
func (o *olderTries) notes() (notes []string) {
	for _, id := range o.ids {
		at, attempts := slices.Clone(o.attempts[id]), "attempt "
		slices.Reverse(at)
		if len(at) > 1 {
			attempts = "attempts "
		}
		notes = append(notes, fmt.Sprintf("%s was done in %s%s too, with no key: that stands beside the newest one",
			o.names[id], attempts, strings.Join(at, " and ")))
	}
	return notes
}

// tellsEarlier reports whether notesOnEarlier have a line for the request.
func (p *planner) tellsEarlier(request string) bool {
	return slices.ContainsFunc(p.req.NextKey, func(k string) bool {
		return !p.asked(k) && p.named[k].Kind == KindDo && p.named[k].Request == request
	})
}

// bothHaveIt warns of a refund that cannot tell the old work from the new.
const bothHaveIt = ". The old and the new one have the same reference if it is made from the input, such as the order's id: " +
	"a refund by it may give both back, and undo gives the old one back once more. So settle the old one before this reset"

// secondOne says of the Do that NextKey names as k, which was call r, that some attempt did it,
// or may have, so that the new key makes a second one. "" when nothing of it stands.
func (p *planner) secondOne(k string, r Record) string {
	stands := slices.DeleteFunc(p.view.Stands(), func(s Stand) bool {
		return s.GivenBack || s.Reached || !s.isAskedFor(p.view.Instance, k, r) // of one Reached a later try says it
	})
	if len(stands) == 0 {
		return ""
	}
	if i := slices.IndexFunc(stands, Stand.happened); i >= 0 {
		return ", and the call is done already" + stands[i].aside() + ", so that makes a second one" + bothHaveIt
	}
	return ", and nobody knows whether the call is done" + stands[0].aside() + ": if it is, that makes a second one" + bothHaveIt
}

// notesOnCharged say of each Do that NextKey names, and that the current attempt asked for,
// that it is done, or may be, in this attempt or in an older one.
func (p *planner) notesOnCharged() (notes []string) {
	for _, k := range p.req.NextKey {
		r := p.named[k]
		if r.Kind != KindDo || !p.asked(k) {
			continue
		}
		if second := p.secondOne(k, r); second != "" {
			notes = append(notes, "NextKey gives "+k+" a new key"+second)
		}
	}
	return notes
}

// notesOnEarlier say of each Do that NextKey names and the current attempt has
// not made which attempt made it: the new key belongs to the input it had there. It is
// the attempt that is known to have done it, when there is one. What stands under an
// older key has its line in notesOnDone.
func (p *planner) notesOnEarlier() (notes []string) {
	for _, k := range p.req.NextKey {
		if p.asked(k) {
			continue
		}
		for _, s := range p.view.Past {
			if r, ok := s.asking(p.named[k]); ok && s.Instance == p.view.Instance && r.Kind == KindDo {
				by := p.view.doneUnder(s.Instance, k, r)
				name := k
				if by.Key != k { // that attempt made the calls in another order
					name += ", there " + by.Key + ","
				}
				note := fmt.Sprintf("NextKey gives %s of attempt %d a new key: it is sent when the call is made again with the input it had there", name, by.Attempt)
				notes = append(notes, note+p.secondOne(k, r))
				break
			}
		}
	}
	return notes
}

// asking is the call of the stretch that made the request of r, at whichever place.
func (s Stretch) asking(r Record) (Record, bool) {
	i := slices.IndexFunc(s.Records, func(o Record) bool { return r.Request != "" && o.Kind == r.Kind && o.Request == r.Request })
	if i < 0 {
		return Record{}, false
	}
	return s.Records[i], true
}

// doneUnder is the call that is known to have done what call r of a generation asks
// for, under the newest key that it stands under. Not done: r.
func (v View) doneUnder(instance, call string, r Record) Record {
	by, sent, done := r, "", false
	for _, s := range v.Stands() {
		if s.GivenBack || !s.happened() || !s.isAskedFor(instance, call, r) || done && s.sent != sent {
			continue
		}
		if by, done, sent = s.Record, true, s.sent; s.Done {
			break
		}
	}
	return by
}

// notesOnNoKey say what a child that starts again does once more with nothing
// to dedupe it, as PlannedCall.NoKey says of the run's own calls. at is the
// child's path. They also name the calls that hold their key only with the
// input they had, as PlannedCall.DependsOn does for the run's own.
func (v View) notesOnNoKey(at string) (notes []string) {
	note := func(what string, a ...any) { notes = append(notes, "child "+at+": "+fmt.Sprintf(what, a...)) }
	var holds []string
	gens, most := v.generations(), v.highestGeneration()
	told := map[string]bool{} // what notesOnOlder need not say again: see isTold and withoutKey
	for _, g := range gens {
		of := ""
		if most > 1 {
			of = " of generation " + strconv.Itoa(g.Generation)
		}
		for _, h := range sortedHeld(v.heldIn(g)) {
			if h.key == WithDecline(h.id, v.Declines[h.id]) { // else a later attempt has a new one already
				told[h.effect] = true
				note("%s", h.says(of))
			}
		}
		if end := g.Trace(); end != "" && end != BodyNo && !g.BodyKeyed {
			told[g.withoutKey(Record{})] = end == BodyDone
			note("the body%s "+ranWithoutKey+"%s", of, g.perhapsTwice(Record{}))
		} else if g.Generation > 1 && (end == BodyDone || end == BodyUnknown) {
			holds = append(holds, "the body of generation "+strconv.Itoa(g.Generation))
		}
		for _, r := range g.Records {
			key := CallName(most, g.Generation, r.Key)
			if !r.isEffectWithoutKey() {
				if r.hasInputKey() && (g.Generation > 1 || g.hasAnswerBefore(r)) {
					holds = append(holds, key)
				}
				continue
			}
			how := "is done" + g.perhapsTwice(r)
			if r.Status != StatusDone {
				how = "may have happened"
			}
			told[g.withoutKey(r)] = r.Status == StatusDone
			note("%s %s, and is made again with no key a provider could match", key, how)
		}
		text, _ := v.besideFailed(g, 0, func(string) (bool, error) { return true, nil }) // the notes on its own children say what stands of them
		if text != "" {
			note("%s", strings.Replace(text, "the body", "the body"+of, 1))
		}
		for _, r := range v.childCalls(g) { // also those that only an older attempt came to: visit looks into their children
			_, mine := g.has(r.Key)
			if of := v.stretchWith(g, r); !mine && r.hasInputKey() && (g.Generation > 1 || of.hasAnswerBefore(r)) {
				holds = append(holds, CallName(most, g.Generation, r.Key))
			}
		}
	}
	if len(holds) > 0 {
		note("a call before %s runs again and may answer otherwise: with another input that is another request, made beside what stands",
			strings.Join(holds, ", "))
	}
	for _, text := range v.notesOnOlder(told, func(s Stand) bool {
		return !s.Pruned && (s.Record.Kind == KindCall || s.Record.Kind == KindSpawn || // visit looks into every child
			slices.ContainsFunc(gens, func(g Stretch) bool { return g.Generation == s.Generation && g.Attempt == s.Attempt }))
	}) {
		note("%s", text)
	}
	return notes
}

// notesOnOlder say of what earlier attempts did, that stands or may, what becomes of it
// when the run comes to that place again: the newest attempt did not get that far, so
// nothing else in a plan shows it. skip passes over what the caller tells itself, and
// told has the keys and places somebody told already, true when as done.
func (v View) notesOnOlder(told map[string]bool, skip func(Stand) bool) (notes []string) {
	var olders olderTries
	most := v.highestGeneration()
	for _, s := range v.notEmptied(v.Stands()) {
		if s.GivenBack || s.Reached || skip(s) {
			continue
		}
		if s.Pruned {
			note := fmt.Sprintf("generation %d of attempt %d was pruned, and something it did stands or may%s: "+
				"with the input it had it is asked for under the same keys, and with another, or where it had no key, it is made beside that", s.Generation, s.Attempt, s.aside())
			if s.in.Pruned.Children > 0 {
				note += ". A child it called may be pruned too: such a call fails, and NextKey with the call of the run it is in makes all of it once more under new keys"
			}
			notes = append(notes, note)
			continue
		}
		g, r := s.in, s.Record
		name, request := CallName(most, s.Generation, r.Key), r.Request
		if s.Body() {
			name, request = CallName(most, s.Generation, "the body"), BodyKey(g.Instance)
		}
		id := cmp.Or(s.effect, g.withoutKey(r))
		if line := olders.line(v, told, id, name, s, WithDecline(request, v.Declines[request])); line != "" {
			notes = append(notes, line)
		}
	}
	return append(notes, olders.notes()...)
}

// madeAgain says what becomes of s, which stands or may, when its place is reached again and
// the same request goes out under the key next.
func (v View) madeAgain(s Stand, next string) string {
	later := v.laterAction(s)
	switch {
	case s.Record.Kind == KindSpawn:
		return "with the list it had it starts the same children, and another item makes another child"
	case s.sent == "":
		return "it had no key, so made again it happens a second time"
	case next != s.sent:
		return "made again, it goes out under another key and happens a second time"
	case later != "":
		return later
	}
	return "with the input it had it sends the same key, and with another it is made beside this one"
}

// laterAction says that a later attempt sent the same key with another action than the one
// that did x, "" when none did.
func (v View) laterAction(x Stand) string {
	if x.Record.Kind != KindDo || x.sent == "" {
		return ""
	}
	for _, s := range v.stretches() {
		if s.Instance != x.in.Instance || s.Attempt <= x.Attempt {
			continue
		}
		for _, r := range s.Records {
			if r.hasMatchedKey() && s.SentKey(r) == x.sent && s.effectKey(r) != x.effect {
				return fmt.Sprintf("it was action %s, and attempt %d sent the same key with action %s: at another provider that is a second one", x.Record.Action, s.Attempt, r.Action)
			}
		}
	}
	return ""
}

// isTold reports whether somebody told of the same key or place already: what is done
// is not told by a line that says nobody knows.
func isTold(told map[string]bool, id string, done bool) bool {
	saidDone, said := told[id]
	return said && (saidDone || !done)
}

// withoutKey names what call r of the stretch asked for with no key, over the attempts of
// its generation: its request, since the same call with another input is another one. A Run
// has none and is named by its place, and so is the body, the zero Record.
func (s Stretch) withoutKey(r Record) string { return cmp.Or(r.Request, s.Instance+" "+r.Key) }

// notesOnReplaced name what stands or may of the children that calls of v's generation
// started and that no call starts again now: NextKey or a definite no gave the call a new
// child since, or a later attempt made it with another input or list. A plan looks into
// the children that start again, so nothing else in it shows these. at is the path of v,
// and kept reports whether the reset leaves a call as it is.
func (w childWalk) notesOnReplaced(v View, at string, kept func(call string) bool) (notes []string, err error) {
	if w.read == nil {
		return nil, nil
	}
	v = v.withUndone()
	compensating := v.Compensating()
	for _, s := range v.stretches() {
		if s.Instance != v.Instance || s.Attempt > v.Attempt {
			continue
		}
		for _, l := range slices.Backward(s.Children) {
			r := s.record(l.Record)
			if w.told[l.Run] || compensating[l.Run] { // that one is judged with the effect it undid
				continue
			}
			w.told[l.Run] = true
			left, err := whatStands(w.read, l, v.claimOnRun(l))
			if err != nil || left == "" {
				if err != nil {
					return notes, err
				}
				continue
			}
			how := "made again it starts a new child, which does that a second time"
			if kept(l.Record) {
				how = "this reset does not make that call again"
			} else if c, err := w.read(l.Run); err == nil && c.isStartOf(v, l) {
				how = "with the input it had there it goes on with that child, and with another it starts one beside it"
			}
			call := CallName(v.highestGeneration(), s.Generation, l.Record)
			if r.Kind == KindSpawn {
				call += "/" + shortItem(v.atStretch(s).childrenOf(r), l.Identity)
			}
			notes = append(notes, fmt.Sprintf("%s%s of attempt %d left child %s behind (%s): %s", at, call, s.Attempt, l.Run, left, how))
		}
	}
	return notes, nil
}

// replacedChild is what a plan does with the runs that NextKey replaces by a new
// child.
type replacedChild struct {
	runs  []RunID
	told  []RunID  // those of runs that notes tell of: an operator's yes covers the others
	stop  []RunID  // those, and those below them, that may still act and that nothing else asks to stop
	live  []string // one note for each run of them that may still act
	notes []string // what stands or may of all of them: the new child makes it a second time, under a key of its own
}

// lookIntoReplaced looks at the runs a call had under an identity that NextKey
// gives a new key. at is the call as people name it.
func (v View) lookIntoReplaced(read ReadRun, identity, at string) (replacedChild, error) {
	var out replacedChild
	v = v.withUndone()
	for _, m := range v.runsFor(identity) {
		out.runs = append(out.runs, m.run)
		if said, err := v.isAccepted(read, m.run); err != nil {
			return out, err
		} else if said {
			continue
		}
		out.told = append(out.told, m.run)
		told := map[string]bool{}
		walk := standingWalk{read, func(s Standing) error {
			if s.Live && !s.Stopping {
				out.stop = append(out.stop, s.Run)
			}
			if text := s.madeAgain(told); text != "" {
				to := &out.notes
				if s.Live {
					to = &out.live
				}
				*to = append(*to, fmt.Sprintf("child %s becomes a new one: %s", s.Path, text))
			}
			return nil
		}}
		if err := walk.run(m.run, at, v.claimOnRun(ChildLink{Run: m.run, Identity: identity}), true); err != nil {
			return out, err
		}
	}
	return out, nil
}

// madeAgain says what a new child in the place of this one makes again, "" for nothing.
// Nothing of it may have been given back: such a reset is refused (childBlockers). told are
// the keys and requests a newer attempt said it of, true when that one is done; it adds this
// one. Without a key each try is an effect of its own, so one that is done is said also after
// a newer one of which nobody knows.
func (s Standing) madeAgain(told map[string]bool) string {
	what := "what its body did"
	if !s.Body() {
		what = CallName(s.Generations, s.Generation, s.Record.Key)
	}
	id := string(s.Run) + "/" + cmp.Or(s.effect, s.Record.Request, what)
	switch {
	case s.Gone:
		return fmt.Sprintf("its run %s is gone, so what it made may be made again under a new key", s.Run)
	case s.Live:
		return fmt.Sprintf("its run %s may still act and is asked to stop. While it has not stopped, your yes covers nothing of it: "+
			"the call waits for it, and asks again if anything stands. When it ends before the reset is made, your yes covers all that it did: "+
			"plan again once it has ended", s.Run)
	case s.Pruned:
		return fmt.Sprintf("its generation %d was pruned, and what it did%s is made again under a new key", s.Generation, s.aside())
	case s.Word == UndoneDone, isTold(told, id, s.happened()):
		return ""
	}
	told[id] = s.happened()
	if s.happened() {
		return what + " of it is done" + s.aside() + ", and is made again under a new key"
	}
	return "nobody knows whether " + what + " of it happened" + s.aside() + ", and it is made again under a new key"
}

// notesOnLeft say of each Call and Spawn whose input may change what its children
// leave behind then: with another input it starts others beside them.
func (p *planner) notesOnLeft() (notes []string, err error) {
	if p.read == nil {
		return nil, nil
	}
	keeps := ""
	if p.req.KeepDone {
		keeps = "KeepDone keeps what is done and is asked for again under the same key. "
	}
	now := p.view.stretches()[0]
	for _, r := range p.view.childCalls(now) {
		goes := func(ChildLink) bool { return true }
		look := func(goes func(ChildLink) bool) (leftBehind, error) {
			return p.view.childrenLeftBehind(p.read, r.Key, goes)
		}
		if cur, current := p.call(r.Key); !p.asked(r.Key) { // only an older attempt came to it, and the next one may
			if current && !p.runsAgain(cur) {
				continue
			}
			of := p.view.stretchWith(now, r)
			if !of.hasAnswerBefore(r) && !(current && p.hasAnswerBefore(cur)) { // in the order of that attempt, or of this one
				continue
			}
			if old, ok := of.asking(r); ok && old.Key != r.Key { // it has moved, and its child stands under the older place
				look = func(goes func(ChildLink) bool) (leftBehind, error) {
					return p.view.childrenLeftIn(of, p.read, old.Key, goes)
				}
			}
			goes = func(l ChildLink) bool { // notesOnReplaced tells of the others
				c, err := p.read(l.Run)
				return !p.next[l.Identity] && (err != nil || c.isStartOf(p.view, l))
			}
		} else if !p.runsAgain(r) || !p.hasAnswerBefore(r) {
			continue
		}
		left, err := look(goes)
		switch {
		case err != nil:
			return notes, err
		case len(left.kids) == 0:
		case r.Kind == KindSpawn:
			notes = append(notes, fmt.Sprintf("%s: %sif it is made with another list this time, the items that are no longer in it stay as they are: %s",
				r.Key, keeps, left.items()))
		default:
			notes = append(notes, fmt.Sprintf("%s: %sif it is made with another input this time, child %s stays as it is: %s", r.Key, keeps, left.kids[0].run, left.kids[0].left))
		}
	}
	return notes, nil
}

// hasAnswerBefore reports whether a call before r runs again too and may answer
// otherwise, so that r may be made with another input.
func (p *planner) hasAnswerBefore(r Record) bool {
	return slices.ContainsFunc(p.calls, func(o Record) bool { return p.runsAgain(o) && o.Seq < r.Seq && o.hasAnswer() })
}

// stretchWith is the attempt of g's generation that made call r.
func (v View) stretchWith(g Stretch, r Record) Stretch {
	for _, s := range v.stretches() {
		if s.Instance == g.Instance && s.Attempt <= g.Attempt {
			if slices.ContainsFunc(s.Records, func(o Record) bool { return o.Seq == r.Seq && o.Kind == r.Kind }) { // its key may be another there: standIn
				return s
			}
		}
	}
	return g
}

// has is the call of the stretch with this key.
func (s Stretch) has(call string) (Record, bool) {
	// an older try of a job may have had an event of that name
	i := slices.IndexFunc(s.Records, func(r Record) bool { return r.Key == call && r.Kind != KindEvent })
	if i < 0 {
		return Record{}, false
	}
	return s.Records[i], true
}

// hasAnswerBefore reports whether a call of the stretch before r gave the flow something
// that r's input may depend on.
func (s Stretch) hasAnswerBefore(r Record) bool {
	return slices.ContainsFunc(s.Records, func(o Record) bool { return o.Seq < r.Seq && o.hasAnswer() })
}

// leftChild is a child that a call made with another input leaves as it is, and
// what of it stands or may.
type leftChild struct {
	run  RunID
	item string // of a Spawn: its short name, as NextKey takes it
	left string
}

// leftBehind are the children that a call made again leaves as they are.
type leftBehind struct {
	attempt int         // the newest that made the call; 0: none did
	kids    []leftChild // the first few of which something stands or may, or that may still act
	more    bool        // there are more of those
}

// childrenLeftBehind looks at the children the call had in the newest attempt
// that made it, and only at those that goes holds for. Another input is another
// request, so nobody is asked about them.
func (v View) childrenLeftBehind(read ReadRun, call string, goes func(ChildLink) bool) (leftBehind, error) {
	for _, s := range v.stretches() {
		if s.Instance == v.Instance && slices.ContainsFunc(s.Children, func(l ChildLink) bool { return l.Record == call }) {
			return v.childrenLeftIn(s, read, call, goes)
		}
	}
	return leftBehind{}, nil
}

// childrenLeftIn is childrenLeftBehind for the children that the call had in stretch s.
func (v View) childrenLeftIn(s Stretch, read ReadRun, call string, goes func(ChildLink) bool) (leftBehind, error) {
	out := leftBehind{attempt: s.Attempt}
	v = v.withUndone()
	r := s.record(call)
	for _, l := range s.Children {
		if l.Record != call || !goes(l) {
			continue
		}
		left, err := whatStands(read, l, v.claimOnRun(l))
		if err != nil {
			return leftBehind{}, err
		}
		if left == "" {
			continue
		}
		if len(out.kids) == 3 {
			out.more = true
			return out, nil
		}
		c := leftChild{run: l.Run, left: left}
		if r.Kind == KindSpawn {
			c.item = shortItem(v.atStretch(s).childrenOf(r), l.Identity)
		}
		out.kids = append(out.kids, c)
	}
	return out, nil
}

// items names the items of an older list and what stands of each.
func (b leftBehind) items() string {
	var out []string
	for _, c := range b.kids {
		out = append(out, fmt.Sprintf("%s (child %s): %s", c.item, c.run, c.left))
	}
	if b.more {
		out = append(out, "and more")
	}
	return strings.Join(out, "; ")
}

// whatStands names the first few things that stand of a child and of those below
// it. A run that may still act comes first: what it does next is told nowhere
// else.
func whatStands(read ReadRun, l ChildLink, above compensationClaim) (string, error) {
	var live, out []string
	named := map[string]bool{}
	err := standingWalk{read, func(s Standing) error {
		who := cmp.Or(s.Path, "it")
		switch {
		case s.Gone:
			out = append(out, who+" is gone, so nobody can say what it made")
			return nil
		case s.Live && s.Stopping:
			live = append(live, who+" was asked to stop, and may act until it has")
			return nil
		case s.Live:
			live = append(live, fmt.Sprintf("%s has not ended, and may still act (run %s)", who, s.Run))
			return nil
		case s.Word == UndoneDone, s.Reached:
			return nil
		}
		name := CallName(s.Generations, s.Generation, s.Record.Key)
		if s.Path != "" {
			name = s.Path + "/" + name
		}
		switch {
		case s.Pruned:
			name = fmt.Sprintf("generation %d, which was pruned,", s.Generation)
		case s.Body():
			name = "the work of its body"
		}
		if named[name] { // a later attempt, told first, did it too
			name += fmt.Sprintf(" in attempt %d", s.Attempt)
		}
		named[name] = true
		out = append(out, name+" "+string(s.state())+s.in.perhapsTwice(s.Record))
		return nil
	}}.run(l.Run, "", above, !l.Detached)
	out = append(live, out...)
	if n := len(out) - 3; n > 0 {
		out = append(out[:3], fmt.Sprintf("%d more", n))
	}
	return strings.Join(out, ", "), err
}
