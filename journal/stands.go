package journal

import (
	"cmp"
	"errors"
	"fmt"
	"iter"
	"slices"
	"time"
)

// This file is the one answer to "what of a run stands or may": View.Stands
// reads one run, and Standings walks from it to every run below. The definite
// no, the guard against a second effect, the notes of NextKey and undo all ask
// here, and nothing else judges it.

// Stand is one thing a run did in one attempt and generation that stands, or
// may.
type Stand struct {
	Generation int // the generation that did it, from 1
	// Attempt is the attempt whose history holds it. When a reset kept the
	// call it is a later one than Record.Attempt, which made the call.
	Attempt int
	// Record is the call that did it: a Do, a Run, a Call or a Spawn with an
	// effect. The zero Record: the body itself, whose work is in no saved call,
	// or, with Pruned, a pruned generation.
	Record Record
	// Done: it happened. Else nobody knows whether it did.
	Done bool
	// GivenBack: it was compensated: one compensation of it is done, and none is in
	// doubt. One that was refused does not count, so it says nothing of a part. Of a
	// pruned generation: nothing of it was left when it was pruned. It speaks for this try
	// alone, by the compensations of its own run; Standing.Word speaks for the whole effect.
	// What package undo gave back it does not say: see UndoBegan.
	GivenBack bool
	// Reached: a later attempt sent the same request again under the same key with the
	// same action, and did it or may have, so it speaks for this one, or it ran the same body
	// to where it had its effect. A try without a key is never settled by a later one. Of a
	// Spawn: each run that it started was asked for the same again since.
	Reached bool
	// Pruned: its generation was pruned, so nobody can say what of it stands,
	// only that something does or may.
	Pruned bool
	// UndoBegan: an undo that was to give it back began, and may have done so since. The
	// run does not know what came of it: undo.Plan says it, of a run that has stopped.
	UndoBegan bool

	in         *Stretch // the part of the history that holds it: with its keys and its instance
	sent       string   // the key it was asked for under, "" when nothing matches it
	effect     string   // the same with the action that sent it (Stretch.effectKey)
	doneBefore bool     // nobody knows what this try did, and an older one of the same effect is done and stands
	word       word     // what the compensations did of it, all tries of one effect joined. Stands asks those of the run, and withWords those above it too
}

// isOf reports whether the generation with that instance id did it. A number is not
// enough: a child that starts again may come to a second generation 2, with another input.
func (s Stand) isOf(instance string) bool { return !s.Pruned && s.in.Instance == instance }

// Body reports whether it is the work of a body.
func (s Stand) Body() bool { return s.Record.Key == "" && !s.Pruned }

// isAskedFor reports whether it is what NextKey asks a new key for in a generation, in
// any attempt: the body, or the request of call r, which another attempt may have made
// at another place. A Spawn and a Run have no request, so their place says it.
func (s Stand) isAskedFor(instance, key string, r Record) bool {
	switch {
	case !s.isOf(instance):
		return false
	case key == FromBody:
		return s.Body()
	case r.Request != "":
		return s.Record.Request == r.Request
	case r.Meant != "": // nobody has sent that request yet
		return false
	}
	return r.Key != "" && s.Record.Key == r.Key
}

// happened reports whether it is known to have happened: it is done, or an older try
// of the same effect was.
func (s Stand) happened() bool { return s.Done || s.doneBefore }

// Stands lists what of this run stands or may, the newest attempt first. A run below is not
// looked into: the record of the call that started it is listed, unless the child told that
// nothing of it does, or it is a Spawn of no items. For a list of what is to give back, pass
// over those with GivenBack or Reached. Of one with UndoBegan only undo.Plan knows whether it
// still stands.
func (v View) Stands() []Stand {
	v = v.withUndone()
	var out []Stand
	no := declinedKeys{}
	// The effects (effectKey) of what newer stretches did, or may have: a no settles nothing
	// that was done. True: asked for under the key.
	later := map[string]bool{}
	bodies := reachedBodies{}
	again := map[childAsked]bool{} // what the calls of newer stretches asked of their children
	all := v.stretches()
	for i, s := range all {
		at := Stand{Generation: s.Generation, Attempt: s.Attempt, in: &all[i]}
		if s.Pruned != nil {
			if s.Pruned.Stood {
				if at.Pruned, at.GivenBack = true, s.Pruned.NothingLeft; at.GivenBack {
					at.word.state = UndoneDone
				}
				at.UndoBegan = !at.GivenBack && v.UndoBeganOver(s)
				out = append(out, at)
			}
			continue
		}
		no.add(s)
		sent := map[string]bool{}
		for _, r := range s.Records {
			if !r.isStandingEffect() || r.Status != StatusDone && no.answers(r, s) || v.startedNone(r, s) {
				continue
			}
			x := at
			x.Record, x.Done, x.word = r, r.Status == StatusDone, v.claimOn(r, s).word()
			x.GivenBack = x.word.state == UndoneDone
			x.UndoBegan = v.undoBeganFor(r, s)
			if r.hasMatchedKey() {
				x.sent, x.effect = s.SentKey(r), s.effectKey(r)
				read, sentAgain := later[x.effect]
				x.Reached = sentAgain && (read || !r.IsKeyOpen()) // a try that never read the key asked nobody about one that did
				sent[x.effect] = sent[x.effect] || r.SpeaksForKey()
			}
			if r.Kind == KindSpawn {
				x.Reached = s.areAllIn(r, again)
			}
			out = append(out, x)
		}
		for _, l := range s.Children {
			again[childAsked{l.Run, l.Identity}] = true
		}
		if no.leavesBody(s) {
			x := at
			x.Done, x.Reached = s.Trace() == BodyDone, !bodies.hasMissed(s)
			if s.BodyKeyed {
				x.sent, x.effect = s.BodyKey, s.BodyKey
			}
			out = append(out, x)
		}
		for key, read := range sent {
			later[key] = later[key] || read
		}
		bodies.add(s)
	}
	done := map[string]bool{}
	for i, x := range slices.Backward(out) { // the oldest first
		if x.effect != "" && x.Done && !x.GivenBack {
			done[x.effect] = true
		}
		out[i].doneBefore = !x.Done && x.effect != "" && done[x.effect]
	}
	joinWords(out)
	return out
}

// AskedAgain are the calls and the bodies of later attempts that may be the same work as
// what line, the line that a prune left of an older attempt, speaks for: they were asked for
// in the same generation, so under the same keys. A body has the Key FromBody. With a Call or
// a Spawn goes all that the runs below it did. Who gives back what line speaks for is not to
// give these back with it, or they are given back twice.
func (v View) AskedAgain(line Stretch) []CallPlace {
	var out []CallPlace
	givesBack := v.CompensatingCalls()
	for _, s := range v.Stands() {
		if s.Pruned || givesBack[s.place(v.Run)] || s.Reached || !line.isLineBefore(*s.in) || s.sent == "" && s.Record.Kind != KindSpawn {
			continue
		}
		at := s.place(v.Run)
		at.Key = cmp.Or(at.Key, FromBody)
		out = append(out, at)
	}
	return out
}

// isGivenBack reports whether an effect of a stretch was: one compensation
// of it is done, and none is in doubt.
func (v View) isGivenBack(r Record, s Stretch) bool {
	w := v.claimOn(r, s)
	return w.made && !w.uncertain
}

// declinedKeys are the effects (effectKey) whose latest answer was a definite no, and the
// keys of bodies that got one. They are filled from the newest stretch to the oldest, so
// what a stretch is asked about was answered in it or later. The key of a body is never
// the key of a call, so neither speaks for the other. The value says whether some try
// behind the no read the key: when none did, the no settles a try only when that one never
// sent the key either.
type declinedKeys map[string]bool

// add notes what got a definite no in a stretch: its calls, and its body when no saved
// call holds its work.
func (no declinedKeys) add(s Stretch) {
	for _, r := range s.Records {
		if r.hasMatchedKey() && r.Declined() {
			key := s.effectKey(r)
			no[key] = no[key] || r.SpeaksForKey()
		}
	}
	if s.Trace() == BodyNo && s.BodyKeyed {
		no[s.BodyKey] = true
	}
}

// leavesBody reports whether the body of stretch s did its work outside any saved call, or
// may have: it ended done, or nobody knows how, and no later answer under its key says that
// nothing was done.
func (no declinedKeys) leavesBody(s Stretch) bool {
	end := s.Trace()
	return end == BodyDone || end == BodyUnknown && !(s.BodyKeyed && no[s.BodyKey])
}

// answers reports whether the key that a call of stretch s was sent under got a
// definite no that speaks for this call, in this stretch or later.
func (no declinedKeys) answers(r Record, s Stretch) bool {
	if !r.hasMatchedKey() {
		return false
	}
	read, declined := no[s.effectKey(r)]
	return declined && (read || !r.IsKeyOpen())
}

// SentKey is the idempotency key that a keyed call of the stretch was sent under:
// its request, and how many definite answers or NextKeys had moved it to a new key by
// then. Two calls with one key are one effect outside, and two keys are two. It is
// "" for a call that sent none (Record.Request is empty), and says nothing of a call
// that is not Keyed.
func (s Stretch) SentKey(r Record) string { return sentKey(r, s.Declines) }

// effectKey names what a call with a matched key asked for outside: its SentKey, and for a
// Do its action. The code may name another action for the same id and input after a reset.
// That may be another provider, which never saw the key, or a new name for the same one. So
// what one action answered says nothing of what the other did, and where both may have done
// something nobody knows whether that is one effect or two. A child is matched by its store,
// and its key names its flow.
func (s Stretch) effectKey(r Record) string {
	if r.Kind != KindDo {
		return s.SentKey(r)
	}
	return s.SentKey(r) + "\x00" + r.Action
}

// SentKey is Stretch.SentKey for a call of the current attempt, one of Records.
func (v View) SentKey(r Record) string { return sentKey(r, v.Declines) }

func sentKey(r Record, declines map[string]int) string {
	return WithDecline(r.Request, declines[r.Request])
}

// reachedBodies are what later attempts did under each body key: what a trace
// needs to count as made again.
type reachedBodies map[string]struct{ done, called bool }

func (b reachedBodies) add(s Stretch) {
	if s.BodyKey == "" {
		return
	}
	r := b[s.BodyKey]
	r.done, r.called = r.done || s.BodyEnd == BodyDone && s.BodyKeyed, r.called || s.Called
	b[s.BodyKey] = r
}

// hasMissed reports whether no later attempt reached the work of a stretch's
// body: a body that began and failed before it sent anything reaches nothing, and a
// saved call is another request than one that the body sent under its own key.
func (b reachedBodies) hasMissed(s Stretch) bool {
	later := b[s.BodyKey]
	return !(later.done && s.BodyKeyed) && (s.Trace() == BodyDone || !later.called || s.BodyKeyed)
}

// isLive reports whether a run may still act.
func (s RunStatus) isLive() bool {
	return s == RunQueued || s == RunRunning || s == RunWaiting || s == RunChanged
}

// Standing is one Stand of a run or of a run below it, or a run there that may
// still act (Live) or cannot be read (Gone).
type Standing struct {
	Stand       // zero with Live or Gone
	Run   RunID // the run it is of
	// Path is the calls that lead to the run, as people name them: "" for the run asked
	// about, "pay#0" for the child of a Call, "supply#0/<hash>#0" for one of a Spawn, with the
	// whole hash of the item (ItemName). It has no "/" at its end. With "/" and the key of a
	// call of the current attempt behind it, it is the name that undo.Skip takes; a call of an
	// older attempt has another name there, which undo.Plan gives.
	Path string
	// Generations is how many the run had: with more than one, a name of its
	// calls says which.
	Generations int
	Live        bool // the run is queued, running, waiting or changed, so it may still act
	Gone        bool // the store no longer has the run, so nobody can say what it did
	Stopping    bool // Live: it was asked to stop
	// Word is what the compensation that covers it did, its own or one of a call
	// above: UndoneDone (it was given back), UndoneUnknown (nobody knows), or ""
	// when none covers it, also when undo.Run gave it back. Tries under one key with one
	// action are one effect, so each of them has the same Word: UndoneUnknown when nobody
	// knows it of one of them. Of a run that is Gone it is UndoneUnknown when a compensation of
	// the call that started it is done, or may be.
	Word   Undone
	By     string    // the call that is that compensation, by its path; "" without a Word, and for a pruned generation of which nothing was left
	ByCall CallPlace // where the call By is, zero when By is ""
}

// Standings calls yield for all that stands or may in the run and in every run
// below it, the run's own first.
//
// What undo.Run was to give back is yielded too, without a Word and with UndoBegan: the run
// does not know what came of it. Who shows that to a person as money still held has it given
// back twice. So for a run that has stopped ask undo.Plan, whose PlannedEffect.Undone says it,
// also when some call is not covered: Plan tells of the others beside its error.
//
// A compensation of a call covers what the last attempt of its child did, in every
// generation, and what the last attempt of each run that attempt called did, but never an
// effect that its own run gave back, or may have. It is sure only in runs that ended
// before it was made. In one that worked on after it, or whose worker was found dead after
// it, nobody knows what the compensation had seen: the Word is UndoneUnknown, but for what
// is known to have begun after it.
//
// What the last attempt could not give back itself, it knows, and its result or its error
// may have told the caller, who then gave that back too: the Word is UndoneUnknown.
//
// The error of a run that failed names all that it left, what its earlier attempts did
// too. The caller may have given that back, so the Word is UndoneUnknown there, and for
// all that the runs below it left. For a run that ended done such a compensation says
// nothing of what an earlier attempt alone did, since its caller was not told. But where
// the call had failed for the caller all the same, since its Timeout passed, the caller
// heard of a failure, and the Word is UndoneUnknown too.
//
// A compensating call, and what is below it, is judged with the effect it undid:
// it is never yielded.
//
// An empty run id is refused with ErrMisuse: it is no run that is gone.
func Standings(read ReadRun, run RunID, yield func(Standing) error) error {
	if run == "" {
		return fmt.Errorf("%w: the standings of a run with an empty id: a ref by flow and key has none, and Engine.Info gives it", ErrMisuse)
	}
	return standingWalk{read, yield}.run(run, "", compensationClaim{}, false)
}

// standingWalk yields all that stands or may in a run and in the runs below it.
type standingWalk struct {
	read  ReadRun
	yield func(Standing) error
}

// run walks a run at the path at, on which above is the claim. stopping says that
// the run is asked to stop with what is above it.
func (w standingWalk) run(id RunID, at string, above compensationClaim, stopping bool) error {
	v, err := w.read(id)
	if errors.Is(err, ErrNotFound) {
		gone := Standing{Run: id, Path: at, Gone: true}
		if c := above.word(); c.state != "" { // nobody can say what of it the compensation had seen
			gone.Word, gone.By, gone.ByCall = UndoneUnknown, c.by.path, c.by.at
		}
		return w.yield(gone)
	}
	if err != nil {
		return err
	}
	v, stopping = v.withUndone(), stopping || v.CancelAsked
	if v.Status.isLive() {
		if err := w.yield(Standing{Run: id, Path: at, Live: true, Stopping: stopping}); err != nil {
			return err
		}
	}
	if err := w.own(id, v, at, above); err != nil {
		return err
	}
	var began map[RunID]time.Time
	if above.isShortOf(v) {
		began = v.childrenBegan()
	}
	for c := range v.startedRuns() {
		l := c.ChildLink
		if c.compensates {
			continue
		}
		claim := v.claimOnChild(c, at, above.since(v, began[l.Run]))
		if err := w.run(l.Run, v.pathTo(at, c.in, l), claim, stopping && c.current && !v.Status.Ended() && !l.Detached); err != nil {
			return err
		}
	}
	return nil
}

// claimOnChild is the claim on what child c did, by claimBelow. The calls of several attempts
// that started it are one effect, as the tries in withWords are: a doubt about an older one is
// a doubt about the child, which did its work for both. When no compensation covers the newest,
// one of an older call may be for what the child did before, so nobody knows; what is known to
// have begun after that one is outside of it.
func (v View) claimOnChild(c startedRun, at string, above compensationClaim) compensationClaim {
	newest := v.claimBelow(c.starter, c.in, &c.ChildLink, at, above)
	if newest.uncertain || newest.inherited {
		return newest
	}
	for _, o := range c.older {
		switch older := v.claimBelow(o.in.record(o.key), o.in, &c.ChildLink, at, above); {
		case !newest.made && older.made:
			older.uncertain = true
			return older
		case older.uncertain:
			newest.uncertain = true
			return newest
		}
	}
	return newest
}

// claimOnRun is claimOnChild for child l of the run, over every call that started it for the
// same, in whichever attempt and at whichever place. Who asks about one child takes this and
// not the claim on the call at hand: the refund may name the call at the place it had before.
// Whoever asks of many looks with withUndone first.
func (v View) claimOnRun(l ChildLink) compensationClaim {
	if v.undone == nil {
		v = v.withUndone()
	}
	if len(v.undone) == 0 {
		return compensationClaim{}
	}
	return v.claimOnCalls(l, v.callsOf(l), compensationClaim{})
}

// claimOnCalls is claimOnChild for child l, which these calls asked for the same, the newest
// first.
func (v View) claimOnCalls(l ChildLink, calls []startingCall, above compensationClaim) compensationClaim {
	if len(calls) == 0 {
		return compensationClaim{}
	}
	newest := calls[0]
	return v.claimOnChild(startedRun{ChildLink: l, starter: newest.in.record(newest.key), in: newest.in, older: calls[1:]}, "", above)
}

// claimUnder is the claim on what thing s of the run did, for who reads the run alone. That on
// a Call or a Spawn is joined from those on its children, by the same rule as Standings has for
// each, over every call that asked for it: it is sure when each of them is. A child that a later
// call asked for the same is that one's.
func (v View) claimUnder(s Stand, above compensationClaim) (claim compensationClaim) {
	if s.Record.Kind != KindCall && s.Record.Kind != KindSpawn || s.Reached {
		return v.claimBelow(s.Record, *s.in, nil, "", above)
	}
	some := false
	for _, l := range s.in.Children {
		if l.Record != s.Record.Key {
			continue
		}
		calls := v.callsOf(l)
		if c := calls[0]; c.key != l.Record || c.in.Instance != s.in.Instance || c.in.Attempt != s.in.Attempt {
			continue
		}
		of := v.claimOnCalls(l, calls, above)
		switch {
		case !some:
			claim = of
		case of.made != claim.made || of.uncertain:
			if of.made {
				claim = of
			}
			claim.uncertain = true
		}
		some = true
	}
	if !some {
		return v.claimBelow(s.Record, *s.in, nil, "", above)
	}
	return claim
}

// startedRun is a child of a run, with the newest call that started it: the one that the
// child's last attempt belongs to.
type startedRun struct {
	ChildLink
	starter Record
	in      Stretch
	current bool           // the call is one of the current attempt
	older   []startingCall // those of older attempts that asked it for the same, the newest first

	compensates bool // that call names an effect that the child undoes, or an older one did that asked for the same and may have undone it
}

// areAllIn reports whether each child that call r of the stretch started is in asked.
func (s Stretch) areAllIn(r Record, asked map[childAsked]bool) bool {
	some := false
	for _, l := range s.Children {
		if l.Record == r.Key {
			if some = true; !asked[childAsked{l.Run, l.Identity}] {
				return false
			}
		}
	}
	return some
}

// callsOf are the calls that asked child l for the same, in whichever attempt and at whichever
// place, the newest first.
func (v View) callsOf(l ChildLink) []startingCall {
	all := v.asked
	if all == nil {
		all = map[childAsked][]startingCall{}
	}
	if len(all) == 0 {
		for _, s := range v.stretches() {
			for _, c := range slices.Backward(s.Children) {
				key := childAsked{c.Run, c.Identity}
				all[key] = append(all[key], startingCall{c.Record, s})
			}
		}
	}
	return all[childAsked{l.Run, l.Identity}]
}

// startingCall is a call that started a child, and the stretch it is in.
type startingCall struct {
	key string
	in  Stretch
}

// startedRuns are the children of the run in every attempt and generation, each once, the
// newest first.
func (v View) startedRuns() iter.Seq[startedRun] {
	return func(yield func(startedRun) bool) {
		seen, linked := map[RunID]bool{}, v.linkedChildren()
		all := map[childAsked][]startingCall{}
		for _, s := range v.stretches() {
			for _, l := range slices.Backward(s.Children) {
				asked := childAsked{l.Run, l.Identity}
				all[asked] = append(all[asked], startingCall{l.Record, s})
			}
		}
		for i, s := range v.stretches() {
			for _, l := range slices.Backward(s.Children) {
				if seen[l.Run] {
					continue
				}
				seen[l.Run] = true
				r, asked := s.record(l.Record), childAsked{l.Run, l.Identity}
				if !yield(startedRun{l, r, s, i == 0, all[asked][1:], r.Compensates != "" || linked[asked]}) {
					return
				}
			}
		}
	}
}

// childAsked is a child, and what a call asked of it (ChildLink.Identity).
type childAsked struct {
	run      RunID
	identity string
}

// linkedChildren are the children that gave something back for a call with a link, or may
// have (mayHaveUndone), by what it asked. One that was refused gave nothing back, so its link
// says nothing of what the child does for a later call that has none.
func (v View) linkedChildren() map[childAsked]bool {
	out, no := map[childAsked]bool{}, declinedKeys{}
	for _, s := range v.stretches() {
		no.add(s)
		for _, l := range s.Children {
			if s.record(l.Record).mayHaveUndone(s, no) {
				out[childAsked{l.Run, l.Identity}] = true
			}
		}
	}
	return out
}

// Compensating says of each child of the run whether what it did is a compensation: the
// newest call that started it has a link, or an older one that asked for the same and gave
// something back, or may have. The code of either may have forgotten the link. A child that
// no kept call started is not there.
func (v View) Compensating() map[RunID]bool {
	out := map[RunID]bool{}
	for c := range v.startedRuns() {
		out[c.Run] = c.compensates
	}
	return out
}

// MayHaveUndone are the calls with a link (Record.Compensates) that undid what they
// compensate, or may have, in every attempt and generation, each by its place. One that got
// no answer is not among them when a later try under the same key got a no.
func (v View) MayHaveUndone() map[CallPlace]bool {
	out, no := map[CallPlace]bool{}, declinedKeys{}
	for _, s := range v.stretches() {
		no.add(s)
		for _, r := range s.Records {
			if r.mayHaveUndone(s, no) {
				out[CallPlace{v.Run, s.Generation, s.Attempt, r.Key}] = true
			}
		}
	}
	return out
}

// CompensatingCalls are the calls of the run whose effect gave something back, in every
// attempt and generation, each by its place: those with a link (Record.Compensates), and any
// other try of the same effect. Code that forgot the link may have sent a refund before a
// reset, or after one: with one key and one action it is one refund, and it is enough that one
// try that did it, or may have, has the link. Compensating says the same of children. A
// refund under another key, or by another action, may be a second one, and only its own link
// counts.
func (v View) CompensatingCalls() map[CallPlace]bool {
	if v.undone != nil && len(v.undone) == 0 { // withUndone looked: no call has a link
		return nil
	}
	linked, no := map[string]bool{}, declinedKeys{} // linked by effectKey
	for _, s := range v.stretches() {
		no.add(s)
		for _, r := range s.Records {
			if r.hasMatchedKey() && r.mayHaveUndone(s, no) {
				linked[s.effectKey(r)] = true
			}
		}
	}
	out := map[CallPlace]bool{}
	for _, s := range v.stretches() {
		for _, r := range s.Records {
			if r.Compensates != "" || r.hasMatchedKey() && r.mayStand() && linked[s.effectKey(r)] {
				out[CallPlace{v.Run, s.Generation, s.Attempt, r.Key}] = true
			}
		}
	}
	return out
}

// place is where the thing stands in run id.
func (s Stand) place(id RunID) CallPlace {
	return CallPlace{id, s.Generation, s.Attempt, s.Record.Key}
}

// own yields what the run itself did. above is the claim on it.
func (w standingWalk) own(id RunID, v View, at string, above compensationClaim) error {
	compensating := v.CompensatingCalls()
	stands := slices.DeleteFunc(v.Stands(), func(s Stand) bool {
		return s.Record.Kind == KindCall || s.Record.Kind == KindSpawn || compensating[s.place(v.Run)]
	})
	for _, s := range withWords(stands, func(s Stand) compensationClaim { return v.claimBelow(s.Record, *s.in, nil, at, above.forEffect(v, s)) }) {
		x := Standing{Stand: s, Run: id, Path: at, Generations: v.highestGeneration(), Word: s.word.state, By: s.word.by.path, ByCall: s.word.by.at}
		if err := w.yield(x); err != nil {
			return err
		}
	}
	return nil
}

// word is what the compensations of an effect did, and the call that says so.
type word struct {
	state Undone
	by    compensatingCall
}

// withWords gives each of the stands of a run, the newest first, its word under the claim on
// it. This is the one place that joins the tries of one effect, for the error of a run and for
// Standings, and so for undo, the list of a refused reset, and what a plan says and asks of
// children: who said it by a rule of their own would tell a person that a charge is back while
// another is not sure. What asks Stand.GivenBack asks about one try.
//
// The doubt about one try is a doubt about the effect. Without one, the newest try says it,
// but for one that no compensation covers after an older one was given back: it asked for
// the same again after that, and nobody knows whether the provider still knew the key.
// Each body has its own word, since a body may work under no key at all.
func withWords(stands []Stand, claim func(Stand) compensationClaim) []Stand {
	out := slices.Clone(stands)
	for i, s := range out {
		if out[i].word = claim(s).word(); s.Pruned && s.GivenBack {
			out[i].word = word{state: UndoneDone}
		}
	}
	joinWords(out)
	return out
}

// word is what the claim says of an effect.
func (w compensationClaim) word() word {
	switch {
	case w.uncertain:
		return word{UndoneUnknown, w.by}
	case w.made:
		return word{UndoneDone, w.by}
	}
	return word{}
}

// joinWords gives all tries of one effect one word, in place.
func joinWords(stands []Stand) {
	joined := map[string]word{}
	for _, s := range stands {
		if s.effect == "" || s.Body() {
			continue
		}
		own := s.word
		newer, known := joined[s.effect]
		switch {
		case !known || own.state == UndoneUnknown && newer.state != UndoneUnknown:
			joined[s.effect] = own
		case newer.state == "" && own.state == UndoneDone:
			joined[s.effect] = word{UndoneUnknown, own.by}
		}
	}
	for i, s := range stands {
		if w, ok := joined[s.effect]; ok && !s.Body() {
			stands[i].word = w
		}
	}
}

// claimBelow is the claim on what call r of stretch s did, when above is the claim on the run,
// which is at the path at: the run's own compensation of the call, or else what the one above
// says of it. Behind the run's own compensation stands the one above, when whoever made that
// may have been told of what this one left. child is the run that is asked about, when the
// call started it; nil: all that the call did.
func (v View) claimBelow(r Record, s Stretch, child *ChildLink, at string, above compensationClaim) compensationClaim {
	last, sure := false, false
	if above.made {
		last, sure = v.isOfLastAttempt(r, s, child)
	}
	own := v.claimOn(r, s)
	above.ofFailed = above.ofFailed || v.Status != RunDone
	switch {
	case last && above.inherited:
		return above
	case own.made:
		own.behind = above.behind
		if above.made && !above.inherited && (last || above.ofFailed) { // whoever made that one may have been told of what this one left
			above.uncertain = true
			own.behind = &above
		}
		if at != "" {
			own.by.path, own.lastBy.path = at+"/"+own.by.path, at+"/"+own.lastBy.path
		}
		return own
	case !above.made || above.inherited:
		return compensationClaim{}
	case last: // what the run could not give back, its result or its error may have named to the caller
		above.uncertain = above.uncertain || !sure
		return above
	case above.ofFailed: // the caller may have given this back too
		above.uncertain = true
		return above
	case above.behind != nil:
		return *above.behind // it covers the run between, so it was made after the nearer one, which covers this run
	}
	return compensationClaim{}
}

// isOfLastAttempt reports whether a compensation of the call that started the run speaks for
// call r of stretch s: the last attempt did it, or holds the same work (sameWork). It is not
// sure when the last attempt was refused without asking for that very effect: the caller may
// have given back only what that attempt did, which is nothing. Nor when the run ended done
// though its last attempt got a no here, or no answer: its caller was told of what the run did,
// not of what it left. So it is with a run of a Spawn whose end the last attempt did not take,
// or took as a failure (isHeardDone). The line of a pruned generation says whether that holds
// for it (PrunedStretch.SureIfDone). Nor when the run could not give it back itself, after the
// last time that it did it.
func (v View) isOfLastAttempt(r Record, s Stretch, child *ChildLink) (last, sure bool) {
	if p := s.Pruned; p != nil && (p.Doubt || p.GaveBack && !p.NothingLeft && !p.SureIfDone) {
		return s.Attempt == v.Attempt || s.Continued, false // what it could not give back for sure
	}
	work := v.sameWork(r, s)
	if r.Kind == KindSpawn && child != nil { // no key matches two Spawns: the run that both asked does
		work = append(work, v.askedSince(*child, s)...)
	}
	// The effect itself speaks before a call that only told of it.
	told := slices.DeleteFunc(slices.Clone(work), func(t tryOf) bool { return t.same })
	itself := slices.DeleteFunc(work, func(t tryOf) bool { return !t.same })
	for _, t := range append(itself, told...) {
		if t.in.Attempt == v.Attempt || t.in.Continued { // or a generation before the one it is in
			sure = t.sure && t.same && (v.Status != RunDone || v.isHeardDone(t, child) || s.Pruned != nil && s.Pruned.SureIfDone)
			if sure && v.isHeardDone(t, child) { // it did the work once more, whatever became of a refund before that
				r, s = t.call, t.in
			}
			return true, sure && !v.hasTriedToUndo(r, s)
		}
	}
	return false, false
}

// askedSince are the calls of later attempts than that of stretch s that asked child l for the
// same: it did its work for them too.
func (v View) askedSince(l ChildLink, s Stretch) (out workTries) {
	for _, c := range v.callsOf(l) {
		if c.in.Instance == s.Instance && c.in.Attempt > s.Attempt {
			out = append(out, tryOf{call: c.in.record(c.key), in: c.in, sure: true, same: true})
		}
	}
	return out
}

// pathTo is the path to child l of stretch s, of a run at the path at.
func (v View) pathTo(at string, s Stretch, l ChildLink) string {
	r := s.record(l.Record)
	name := CallName(v.highestGeneration(), s.Generation, r.Key)
	if r.Kind == KindSpawn {
		name += "/" + ItemName(l.Identity)
	}
	if at != "" {
		name = at + "/" + name
	}
	return name
}

// record is a call of the stretch, with its key alone when it is not there.
func (s Stretch) record(key string) Record {
	if r, ok := s.has(key); ok {
		return r
	}
	return Record{Key: key}
}

// hasTriedToUndo reports whether the run itself made a compensation of effect
// r, a record of its stretch s, whatever became of it. When that one failed, nobody
// can say whether the caller heard of it, so no claim of the caller is sure of it.
func (v View) hasTriedToUndo(r Record, s Stretch) bool {
	if v.undone != nil && len(v.undone) == 0 {
		return false
	}
	work := v.sameWork(r, s)
	if v.isNeverUndone(work) {
		return false
	}
	return slices.ContainsFunc(v.stretches(), func(x Stretch) bool {
		return slices.ContainsFunc(x.Records, func(c Record) bool {
			speaks, _ := work.isUndoneBy(c, x)
			return speaks && c.triesToUndo()
		})
	})
}

// stretches are every part of the run's history, the newest first.
func (v View) stretches() []Stretch {
	out := []Stretch{{Instance: v.Instance, Generation: v.Generation, Attempt: v.Attempt, Records: v.Records, Children: v.Children, Declines: v.Declines,
		BodyKey: v.BodyKey, BodyEnd: v.BodyEnd, BodyKeyed: v.BodyKeyed, BodyTwice: v.BodyTwice, Called: slices.ContainsFunc(v.Records, Record.RunsOrWaits)}}
	for _, s := range slices.Backward(v.Past) {
		out = append(out, s)
	}
	for i := range out {
		out[i] = out[i].sinceWentOn()
	}
	return out
}

// atStretch is the run with the calls and children of its stretch s as the
// current ones.
func (v View) atStretch(s Stretch) View {
	v.Instance = s.Instance
	v.Generation = s.Generation
	v.Attempt = s.Attempt
	v.Records = s.Records
	v.Children = s.Children
	return v
}
