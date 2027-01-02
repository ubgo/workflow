package journal

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// ResetPlan is what a reset of one run would do, read from its history and
// changing nothing: the preview an operator sees, and what a store acts on.
type ResetPlan struct {
	From    string // the point asked for
	Attempt int    // the attempt the reset starts
	// Again are the calls that run again, in the order they were made. The
	// new attempt may make others the old one never reached, and it may not come
	// to all of these: when a card that was refused pays now, the flow never asks
	// for the card that paid instead of it, and both charges stand.
	Again []PlannedCall
	// Kept are the keys of the calls that stay. One that is not over, between two tries or cut
	// off by a crash, goes on from there: when the flow comes to it, its next try is made.
	// Notes names each of these that may have an effect.
	Kept []string
	// Effects are all that was done, was given back, still stands or still runs,
	// over the run and every run below it, when the run gave something back in the
	// generation it is in: a reset makes nothing of an older one again.
	Effects []Effect
	// Notes are what else an operator should know: the effects inside the children that start
	// again that are sent again with nothing to dedupe them, and those that get a new key. A
	// call that was refused under a key that did its work in an older attempt keeps the key,
	// and a note says so. When the body went on after a call that failed, a note names what it
	// did then: if that call works this time, the body may never come to it, and it stands
	// beside the call. What older attempts did and that stands is named too: of the tries of
	// one call that sent no key the newest has its line, or is in Again, and one more line
	// counts the others. Those on children that still run come first, StillRunning of them.
	Notes []string
	// StillRunning is how many runs below, which the reset starts again or replaces, may
	// still act: the first StillRunning of Notes name each, with the way out. What such a run
	// does until it has stopped is in no plan. When it starts again itself, what it did
	// with no key is made a second time, and nobody is asked.
	StillRunning int
	// Unknown are the effects of older attempts whose outcome nobody knows and
	// that no later attempt asked for again under the same key, "charge#0 of
	// attempt 1". The same call with another input or a new key, or one that sends
	// no key, is another request. An attempt that was pruned is named as a whole, "generation
	// 1 of attempt 1, which was pruned". Ask the provider about them.
	Unknown []string
	// Raises are the identities whose decline count the reset raises: those of the Do
	// calls in Again with RaisesKey, those of children that start again as new runs, and
	// the body of a plain job. An identity is a key without its count, so it is not
	// equal to a NewKey ("…/charge~h2e43#0", and the NewKey is "…/charge~h2e43#0~d1"):
	// ask RaisesKey.
	Raises []string
	// Read are the other runs the plan was worked out from, below this one and
	// above it. Notes and the names of Effects may speak of any of them: a host
	// that hides runs shows neither to somebody who may not see one of these.
	// It is for showing, never for deciding.
	Read []RunID
	// Mark stands for all that the plan was worked out from. Give it back in
	// ResetRequest.Seen, and the reset is refused with ErrPlanChanged when something in it
	// changed since. It is short text to pass on, not to read.
	Mark string
}

// ReadRun reads another run of the store: a child, ErrNotFound when there is
// none.
type ReadRun func(RunID) (View, error)

// PlanReset works out a reset of the run v shows. It changes nothing. Once undo.Run began on
// the run, it takes only a reset that makes each call which that gives back anew, by NextKey:
// one that is kept, or that goes out again under its old key, would count as paid for a
// payment that is back by now. It refuses what the reset would: a cancelled run
// (ErrRunEnded), a child whose end the run above it took (ErrMisuse), and a reset with a
// compensation or an undo in its way (*ForwardError). A View does not say whether a running
// run still has its worker, nor whether another run has the key of a done one: the caller
// asks its store. read is asked for the runs below that would start again, and for those
// above; only a run that never had either can be planned without one.
func PlanReset(v View, req ResetRequest, read ReadRun) (ResetPlan, error) {
	if v.Status == RunCancelled {
		return ResetPlan{}, wasCancelled(v.Run)
	}
	if read == nil && v.hasFamily() {
		return ResetPlan{}, fmt.Errorf("%w: the plan of a reset of run %s needs a way to read its children and the run above it", ErrMisuse, v.Run)
	}
	seen := map[RunID]bool{}
	if read != nil {
		from := readOnce(read)
		read = func(id RunID) (View, error) {
			c, err := from(id)
			if err == nil && id != v.Run {
				seen[id] = true
			}
			return c, err
		}
	}
	p, steps, err := planReset(v, req, read)
	if err == nil {
		err = v.handedOver(read)
	}
	if err == nil {
		p.Mark, err = markOf(v, req, p, steps, read)
	}
	p.Read = slices.Sorted(maps.Keys(seen))
	return p, err
}

// wasCancelled refuses to reset a run that was cancelled.
func wasCancelled(run RunID) error {
	return fmt.Errorf("%w: run %s was cancelled: start a new run, which sends again what still stands of this one (undo.Plan says what does)", ErrRunEnded, run)
}

// hasFamily reports whether a run called v, or v ever called one, in whichever
// attempt or generation.
func (v View) hasFamily() bool {
	return v.Parent != nil || slices.ContainsFunc(v.stretches(), func(s Stretch) bool { return len(s.Children) > 0 })
}

// resetSteps are what a store does for a reset beside the changes a plan shows.
type resetSteps struct {
	fromSeq  int64   // the records created at or after it run again
	looked   []RunID // the children of the calls that run again
	replaced []RunID // the runs that NextKey replaces
	stop     []RunID // those below them that no cancel of the reset would reach
}

// planReset is PlanReset with the steps of the store. With an error the plan
// holds what was found before it.
func planReset(v View, req ResetRequest, read ReadRun) (ResetPlan, resetSteps, error) {
	out := ResetPlan{From: req.From, Attempt: v.Attempt + 1}
	p, err := newPlanner(v, req, read)
	if err != nil {
		return out, resetSteps{}, err
	}
	steps, err := p.run(&out)
	return out, steps, err
}

// planner is one reset that is asked for: the run, the point it goes back to and
// the keys it changes.
type planner struct {
	view  View
	read  ReadRun // nil: the run has no other above or below it
	req   ResetRequest
	calls []Record          // of the current attempt
	from  Record            // the call at the reset point; the zero Record: the start
	named map[string]Record // what NextKey can name, by key: see callsByKey
	next  map[string]bool   // the identities that NextKey gives a new key
	raise map[string]bool   // the identities whose decline count goes up: next, and what was declined and is not held
	held  []heldKey         // the declined keys that stay as they are, of what runs again
}

// newPlanner checks the reset point and NextKey, and works out which keys change.
func newPlanner(v View, req ResetRequest, read ReadRun) (*planner, error) {
	p := &planner{view: v, read: read, req: req, calls: v.calls()}
	job := !slices.ContainsFunc(p.calls, Record.RunsOrWaits)
	if err := p.setResetPoint(job); err != nil {
		return nil, err
	}
	p.named = v.callsByKey()
	var err error
	if p.next, err = v.newKeys(p.named, req, job); err != nil {
		return nil, err
	}
	p.raise = maps.Clone(p.next)
	raised, kept := v.refusedKeys(p.from.Seq, job)
	for _, id := range raised {
		p.raise[id] = true
	}
	p.held = slices.DeleteFunc(kept, func(h heldKey) bool { return p.next[h.id] })
	return p, nil
}

// callsByKey are the calls of the run's generation by their key, each from the
// newest attempt that says what it asked for (isUnnamed): the next attempt may make one
// again that the current one never reached. One that ended before it sent anything gives
// way to the older one it stands for (standIn).
func (v View) callsByKey() map[string]Record {
	out := map[string]Record{}
	for _, s := range v.stretches() {
		if s.Instance != v.Instance {
			continue
		}
		for _, r := range s.Records {
			newer, found := out[r.Key]
			if (!found || newer.isUnnamed() && r.isNamed()) && r.Kind != KindSignal {
				out[r.Key] = r
			}
		}
	}
	for key, r := range out {
		out[key] = v.standIn(v.Instance, r)
	}
	return out
}

// standIn is the call that speaks for call r of a generation where r sent nothing: the newest
// one that made the request r would have made, at whichever place, as a call at the place of r.
// With none it is r: nobody has used that key yet.
func (v View) standIn(instance string, r Record) Record {
	if !r.isUnasked() || r.Meant == "" {
		return r
	}
	for _, s := range v.stretches() {
		if s.Instance != instance || s.Attempt > r.Attempt {
			continue
		}
		for _, o := range s.Records {
			if o.Kind == r.Kind && o.Request == r.Meant {
				o.Key = r.Key
				return o
			}
		}
	}
	return r
}

// setResetPoint finds the call the reset goes back to. job says that the current
// attempt saved no call that runs or waits.
func (p *planner) setResetPoint(job bool) error {
	v, from := p.view, p.req.From
	hadCalls := job && slices.ContainsFunc(v.Past, func(s Stretch) bool { return slices.ContainsFunc(s.Records, Record.RunsOrWaits) })
	switch {
	case hadCalls && (from == FromStart || from == FromBody): // an earlier attempt saved calls, so both words fit
		return nil
	case hadCalls:
		return fmt.Errorf("%w: run %s has no call %q in its current attempt, which has saved none yet: reset it from %q", ErrNotFound, v.Run, from, FromStart)
	case job && from != FromBody:
		return fmt.Errorf("%w: run %s is a plain job: reset it from %q", ErrMisuse, v.Run, FromBody)
	case !job && from == FromBody:
		return fmt.Errorf("%w: run %s saved calls: reset it from one of them or from %q", ErrMisuse, v.Run, FromStart)
	case from == FromBody, from == FromStart:
		return nil
	}
	r, ok := p.call(from)
	if !ok {
		return fmt.Errorf("%w: run %s has no call %q in its current attempt", ErrNotFound, v.Run, from)
	}
	p.from = r
	return nil
}

// call is the call of the current attempt with this key.
func (p *planner) call(key string) (Record, bool) {
	i := slices.IndexFunc(p.calls, func(r Record) bool { return r.Key == key })
	if i < 0 {
		return Record{}, false
	}
	return p.calls[i], true
}

// asked is the call of the current attempt with this key, when it got as far as a request.
func (p *planner) asked(key string) bool {
	r, ok := p.call(key)
	return ok && !r.isUnasked()
}

// runsAgain reports whether the reset makes a call of the current attempt again.
func (p *planner) runsAgain(r Record) bool { return r.Seq >= p.from.Seq }

// run works the plan out into out, or refuses the reset.
func (p *planner) run(out *ResetPlan) (resetSteps, error) {
	steps := resetSteps{fromSeq: p.from.Seq}
	if err := p.checkUndone(); err != nil { // first: no other refusal knows that what stands was given back
		return steps, err
	}
	if err := p.checkForwardOnly(out); err != nil {
		return steps, err
	}
	for _, k := range p.req.NextKey {
		key, _, _ := strings.Cut(k, "/")
		if r, ok := p.call(key); ok && !p.runsAgain(r) {
			return steps, fmt.Errorf("%w: NextKey names %s, which is before the reset point %s and does not run again: reset from it or earlier",
				ErrMisuse, k, p.req.From)
		}
	}
	for _, r := range p.calls { // an earlier attempt may have made the same request as another call
		if !p.runsAgain(r) && r.Request != "" && p.next[r.Request] {
			return steps, fmt.Errorf("%w: NextKey names a request that %s made too, which is before the reset point %s and does not run again: reset from it or earlier",
				ErrMisuse, r.Key, p.req.From)
		}
	}
	for _, r := range p.calls {
		if !p.runsAgain(r) {
			out.Kept = append(out.Kept, r.Key)
		}
	}
	out.Notes = append(out.Notes, p.notesOnKept()...)
	found, err := p.lookIntoChildren(&steps)
	out.StillRunning = len(found.live)
	out.Notes = slices.Concat(found.live, found.failing, out.Notes, found.notes)
	if err != nil {
		return steps, err
	}
	if err := p.req.refuseQuestions(found.asks); err != nil {
		return steps, err
	}
	out.Raises = slices.Sorted(maps.Keys(p.raise))
	for _, h := range p.held {
		note := h.says("")
		if !p.view.GivesBack() { // there NextKey is refused for it
			note += ". NextKey with " + h.call + " sends a new one, which does it a second time if it stands"
		}
		out.Notes = append(out.Notes, note)
	}
	left, err := p.notesOnLeft()
	if out.Notes = append(out.Notes, left...); err != nil {
		return steps, err
	}
	beside, err := p.notesOnBeside()
	if out.Notes = append(out.Notes, beside...); err != nil {
		return steps, err
	}
	out.Notes = slices.Concat(out.Notes, p.noteOnBody(), p.notesOnTwice(), p.notesOnDone(), p.notesOnCharged(), p.notesOnEarlier(),
		// a run whose parent started it again from its first generation comes to the later ones
		// anew
		p.view.notesOnOlder(map[string]bool{}, func(s Stand) bool {
			// Nothing else tells of a pruned line, or of a generation with this one's number that
			// began with another input (ContinueAsNew)
			return s.Generation < p.view.Generation || s.isOf(p.view.Instance)
		}))
	out.Again, out.Unknown = p.plannedCalls(), p.unknownBefore()
	return steps, nil
}

// newKeys are the identities that NextKey gives a new key. A Run has a new one at
// every reset, and a compensation that is done or may be never gets one: it would
// be a second refund. job says that the reset starts the body of a plain job again,
// whichever word it starts from.
func (v View) newKeys(byKey map[string]Record, req ResetRequest, job bool) (map[string]bool, error) {
	out, back := map[string]bool{}, v.ofGeneration(v.Instance)
	var stand []Stand // what of a run that gives something back is done, or may be
	if v.GivesBack() {
		stand = v.Stands()
	}
	for _, k := range req.NextKey {
		key, item, one := strings.Cut(k, "/")
		if slices.ContainsFunc(stand, func(s Stand) bool { return s.isAskedFor(v.Instance, key, byKey[key]) }) {
			return nil, fmt.Errorf("%w: NextKey names %s, which is done or may be, in a run that gives something back: a new key would give it back a second time",
				ErrMisuse, k)
		}
		if k == FromBody && job {
			out[BodyKey(v.Instance)] = true
			continue
		}
		r, ok := byKey[key]
		if !ok || one && r.Kind != KindSpawn {
			return nil, fmt.Errorf("%w: NextKey names %q, which no attempt of the run has made", ErrNotFound, k)
		}
		i := slices.IndexFunc(back, func(u compensation) bool { return u.Key == r.Key || r.Request != "" && u.Request == r.Request })
		if i >= 0 {
			return nil, fmt.Errorf("%w: NextKey names %s, which %s %s: a new key would give it back a second time",
				ErrMisuse, k, back[i].verb(), back[i].Compensates)
		}
		switch {
		case r.Kind == KindSpawn:
			links := v.childrenOf(r)
			if !one && len(links) == 0 {
				return nil, fmt.Errorf("%w: NextKey names %s, which started no child: there is no key to change", ErrMisuse, k)
			}
			if !one {
				for _, l := range links {
					out[l.Identity] = true
				}
				break
			}
			ids := matchItems(links, item)
			switch {
			case len(ids) == 0:
				return nil, fmt.Errorf("%w: NextKey names %q, and %s has no child for that item", ErrNotFound, k, key)
			case len(ids) > 1:
				return nil, fmt.Errorf("%w: NextKey names %q, which fits %d items of %s: give more of its hash", ErrMisuse, k, len(ids), key)
			}
			out[ids[0]] = true
		case r.isUnasked():
			return nil, fmt.Errorf("%w: NextKey names %s, which sent nothing: its key is not used yet", ErrMisuse, k)
		case r.Kind == KindDo, r.Kind == KindCall:
			out[r.Request] = true
		default:
			return nil, fmt.Errorf("%w: NextKey names %s, a %s: only a Do, a Call or a Spawn keeps its key across resets", ErrMisuse, k, r.Kind)
		}
	}
	return out, nil
}

// childrenOf are the children the next attempt may ask for again at a Call or
// Spawn: those linked to it, and those that earlier attempts of this generation
// started for it, of a Spawn also for items the current list lacks.
func (v View) childrenOf(r Record) []ChildLink {
	var out []ChildLink
	linked := map[string]bool{}
	for _, c := range v.Children {
		linked[c.Identity] = true
		if c.Record == r.Key {
			out = append(out, c)
		}
	}
	for _, s := range slices.Backward(v.Past) { // the newest child of a request is the one that counts
		for _, c := range s.Children {
			id, _, _ := strings.Cut(c.Record, "#")
			mine := r.Kind == KindSpawn && id == r.ID || r.Request != "" && c.Identity == r.Request
			if s.Instance == v.Instance && mine && !linked[c.Identity] {
				linked[c.Identity] = true
				out = append(out, c)
			}
		}
	}
	return out
}

// lookIntoChildren looks into every child that would start again: at what a new
// one would replace, and at what is sent again. It adds the runs that NextKey
// replaces, and those to stop below them, to steps.
func (p *planner) lookIntoChildren(steps *resetSteps) (questions, error) {
	v, found, told := p.view, questions{}, map[RunID]bool{}
	for _, r := range v.childCalls(v.stretches()[0]) {
		if now, current := p.call(r.Key); current && !p.runsAgain(now) { // r may be of an older attempt
			for _, l := range v.Children { // it stays, and so does its child
				told[l.Run] = told[l.Run] || l.Record == r.Key
			}
			continue
		}
		links := v.childrenOf(r)
		if len(links) > 0 && p.read == nil {
			return found, fmt.Errorf("%w: a plan of a run with children needs a way to read them", ErrMisuse)
		}
		for _, l := range links {
			steps.looked = append(steps.looked, l.Run)
			call := r.Key
			if r.Kind == KindSpawn {
				call += "/" + shortItem(links, l.Identity)
			}
			if p.next[l.Identity] {
				old, err := v.lookIntoReplaced(p.read, l.Identity, call)
				steps.replaced, steps.stop = append(steps.replaced, old.runs...), append(steps.stop, old.stop...)
				found.live, found.notes = append(found.live, old.live...), append(found.notes, old.notes...)
				for _, run := range old.told {
					told[run] = true
				}
				if err != nil {
					return found, err
				}
				continue
			}
			w := childWalk{read: p.read, call: call, keepDone: p.req.KeepDone, dropSignals: p.req.DropSignals, told: told}
			more, err := w.child(v, r, links, l, "", p.raise[l.Identity])
			if err != nil {
				return found, err
			}
			if !v.isAskedAbout(r, l.Identity) { // the newest list lacks it, so it is left behind too
				more = more.onlyNotes()
				delete(told, l.Run)
			}
			found.add(more)
		}
	}
	left, err := childWalk{read: p.read, told: told}.notesOnReplaced(v, "", func(call string) bool {
		r, current := p.call(call)
		return current && !p.runsAgain(r)
	})
	found.notes = append(found.notes, left...)
	return found, err
}

// generations are the current stretch, then every ended generation the run went
// through since it last started from its first, and the newest stretch of each one that
// only an earlier start came to: the next start may come to it again.
func (v View) generations() []Stretch {
	out := v.stretches()[:1]
	for i, s := range v.Past {
		newer := func(o Stretch) bool { return o.Instance == s.Instance }
		if s.Continued || v.Instance != s.Instance && !slices.ContainsFunc(v.Past[i+1:], newer) {
			out = append(out, s)
		}
	}
	return out
}

// isOfThisStart reports whether the stretch, one of generations, belongs to the run
// since it last started from its first generation.
func (v View) isOfThisStart(s Stretch) bool {
	return s.Continued || s.Generation == v.Generation && s.Attempt == v.Attempt
}

// highestGeneration is the highest generation the history knows: the current one, or a
// later one that the run had come to before it started from its first again. The names
// of its calls say which generation they are of when it is above 1.
func (v View) highestGeneration() int {
	n := v.Generation
	for _, s := range v.Past {
		n = max(n, s.Generation)
	}
	return n
}
