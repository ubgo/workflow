package undo

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// groupByRequest groups the tries of the run's Do calls by the request they made,
// each group in creation order. A compensating call is never undone, nor is an older try of
// it that code without the link made (journal.View.CompensatingCalls), and a read or
// a call with no effect (a draw from a rate limit) leaves nothing to undo. A compensating call
// that got a clear no is among them all the same: its no is the answer to the key, also for an
// older try without the link of which nobody heard.
func groupByRequest(calls []callRecord) [][]callRecord {
	groupOf := map[string]int{}
	var out [][]callRecord
	for _, r := range calls {
		if r.Kind != journal.KindDo || r.ReadOnly || r.NoEffect || r.compensates && !(r.Declined() && r.SpeaksForKey()) {
			continue
		}
		id := cmp.Or(r.Request, r.instance+"/"+r.Key+"~a"+strconv.Itoa(r.Attempt))
		n, ok := groupOf[id]
		if !ok {
			n = len(out)
			groupOf[id] = n
			out = append(out, nil)
		}
		out[n] = append(out[n], r)
	}
	return out
}

// planRequest plans the effects of one request, whose tries are in creation
// order. A keyed action's successes under one key are one effect; any other
// action's are one each. A try that a later no under its key settled did nothing.
func (w *runPlanner) planRequest(tries []callRecord) error {
	var keyed, unkeyed bool
	for _, r := range tries {
		if r.stands {
			keyed, unkeyed = keyed || r.Keyed, unkeyed || !r.Keyed
		}
	}
	switch {
	case keyed && unkeyed:
		return w.refuseTries(tries)
	case keyed:
		return w.planKeyed(tries)
	default:
		tries = slices.DeleteFunc(tries, func(r callRecord) bool { return !r.stands })
		w.noteSettling(tries, func(callRecord) bool { return true })
		for _, r := range tries {
			if err := w.planTry(r, r.compensation); err != nil {
				return err
			}
		}
	}
	return nil
}

// refuseTries refuses every try that may be an effect, each by its own name, since the action
// was keyed in some of them and not in others: so a Skip of one never passes over another. One
// that has a done compensation of its own is settled by that.
func (w *runPlanner) refuseTries(tries []callRecord) error {
	for _, r := range tries {
		switch {
		case !r.stands:
		case r.compensation.state == journal.UndoneDone:
			w.noteGivenBack(w.path(r.name), r.Action, r.compensation)
		default:
			if r.Keyed {
				r.keyedID = keyedEffectID(tries[0], slices.DeleteFunc(slices.Clone(tries), func(o callRecord) bool {
					return !o.Keyed || o.sentKey != r.sentKey || o.Action != r.Action
				}))
			}
			why := r.Action + ", " + string(r.Status) + ": keyed in some tries and not in others, so its effects cannot be counted"
			if err := w.refuseEffect(r, r.compensation, why, w.byHand()); err != nil {
				return err
			}
		}
	}
	return nil
}

// refuseEffect refuses the effect of try r, which covered may have given back, for the reason
// why, with the way out for a person. It names what the run's own flow tried as well.
// When an earlier Run undid it, or began to, before the run was changed, the store lost something
// or the action was left out, the way out says that. That Run named the effect by the tries as
// they are here, as long as those with its key were the only ones.
func (w *runPlanner) refuseEffect(r callRecord, covered compensation, why, out string) error {
	if r.Status == journal.StatusDone {
		run, err := readUndoRun(w.read, undoRunID(w.effectOf(r)))
		if err != nil {
			return err
		}
		out = run.wayOut(out)
	}
	same, _ := w.sameAsRefund(r)
	out = same + out
	if refused := w.refusedOf(r); covered.by != "" && refused != "" {
		if covered.by == refused {
			covered.by = "an older try of it"
		}
		covered.by = refused + " was refused, and " + covered.by
	}
	w.refuse(w.path(r.name), r.Action, covered, why, out)
	return nil
}

// planKeyed plans a keyed action's effects, one for each key its tries were
// sent under: a definite no and an operator's NextKey each lead to a new key.
func (w *runPlanner) planKeyed(tries []callRecord) error {
	placeOf := map[string]int{}
	var keys [][]callRecord
	for _, r := range tries {
		n, ok := placeOf[r.sentKey]
		if !ok {
			n = len(keys)
			placeOf[r.sentKey] = n
			keys = append(keys, nil)
		}
		keys[n] = append(keys[n], r)
	}
	for _, sent := range keys {
		if err := w.planKey(tries[0], sent); err != nil {
			return err
		}
	}
	return nil
}

// planKey plans the tries sent under one key. Those of one action are one effect. When
// several actions sent it, each may have made an effect of its own, at another provider, or
// one is a new name of the other and there is one effect: nobody can say, so a person looks
// at each that stands. Skip settles the tries of the action it names, and leaves the
// others. When one action alone did something, any of the tries names that one effect.
func (w *runPlanner) planKey(first callRecord, sent []callRecord) error {
	var actions []string
	byAction := map[string][]callRecord{}
	for _, r := range sent {
		if r.stands && !slices.Contains(actions, r.Action) {
			actions = append(actions, r.Action)
		}
		byAction[r.Action] = append(byAction[r.Action], r)
	}
	w.noteSettling(sent, func(r callRecord) bool { return len(actions) == 1 || slices.Contains(actions, r.Action) })
	switch {
	case len(actions) == 0 || len(actions) == 1 && w.isSkipped(sent):
		return nil
	case len(actions) == 1: // the no of another action says nothing of this one
		return w.planEffect(first, byAction[actions[0]])
	}
	actions = slices.DeleteFunc(actions, func(a string) bool { return w.isSkipped(byAction[a]) })
	if len(actions) == 1 {
		return w.planEffect(first, byAction[actions[0]])
	}
	for _, a := range actions {
		tries := byAction[a]
		// Nobody is asked about it, so it has the name it has where the others are skipped.
		if coverOf(tries).state == journal.UndoneDone {
			if err := w.planEffect(first, tries); err != nil {
				return err
			}
			continue
		}
		r := lastToSpeak(tries)
		if i := slices.IndexFunc(tries, func(r callRecord) bool { return r.Status == journal.StatusDone }); i >= 0 {
			r = tries[i]
			r.keyedID = keyedEffectID(first, tries)
		}
		others := strings.Join(slices.DeleteFunc(slices.Clone(actions), func(b string) bool { return b == a }), " and ")
		why := r.Action + ", " + string(r.Status) + ": the same key was sent with action " + others +
			" too, so nobody knows whether that is one effect or two"
		if err := w.refuseEffect(r, coverOf(tries), why, w.byHand()); err != nil {
			return err
		}
	}
	return nil
}

// isSkipped reports whether undo.Skip names any of the tries: the page of the run shows
// each of them, and all asked for one thing.
func (w *runPlanner) isSkipped(tries []callRecord) bool {
	return slices.ContainsFunc(tries, func(r callRecord) bool { return w.skip[w.path(r.name)] })
}

// coverOf is the compensation of tries of one effect. journal.Standings gives each of them
// that did something the same one.
func coverOf(tries []callRecord) compensation {
	for _, r := range tries {
		if r.compensation.state != "" {
			return r.compensation
		}
	}
	return compensation{}
}

// planEffect plans the one effect of the tries that one action sent under one key: its newest
// success, or its last try when none succeeded. first is the first try of the
// whole request. Skip settles it by the name of any of the tries.
func (w *runPlanner) planEffect(first callRecord, sent []callRecord) error {
	if w.isSkipped(sent) {
		return nil
	}
	covered := coverOf(sent)
	for _, r := range slices.Backward(sent) {
		if r.Status == journal.StatusDone {
			r.keyedID = keyedEffectID(first, sent)
			return w.planTry(r, covered)
		}
	}
	return w.planTry(lastToSpeak(sent), covered)
}

// lastToSpeak is the try that says what became of tries sent under one key, none of
// which is done: the last one, or an older one whose key is open when no later try
// read it, since their no is no answer to it.
func lastToSpeak(sent []callRecord) callRecord {
	last := sent[len(sent)-1]
	if last.Unknown() {
		return last
	}
	for _, r := range slices.Backward(sent) {
		if r.IsKeyOpen() {
			return r
		}
		if r.SpeaksForKey() {
			break
		}
	}
	return last
}

// keyedEffectID names the one keyed effect of tries under one key, from what never changes
// once it is saved: its request and the order of the first success under its key. A
// reset that runs the call again under the same key reaches the same undo run,
// and a success under a new key gets one of its own. first is the first try of the request;
// "" when none of the tries is done.
func keyedEffectID(first callRecord, tries []callRecord) string {
	oldest := int64(-1)
	for _, r := range tries {
		if r.Status == journal.StatusDone && (oldest < 0 || r.Seq < oldest) {
			oldest = r.Seq
		}
	}
	if oldest < 0 {
		return ""
	}
	return cmp.Or(first.Request, first.instance+"/"+first.Key) + "\x00@" + strconv.FormatInt(oldest, 10)
}

// codeUnsaved is the code that workflow.ErrUnsaved is saved under.
const codeUnsaved = "unsaved"

// planTry plans one success, or one try whose outcome is unknown. covered is
// the compensation that covers it.
func (w *runPlanner) planTry(r callRecord, covered compensation) error {
	path := w.path(r.name)
	switch {
	case r.Status != journal.StatusDone && !r.Unknown(): // it never happened
	case covered.state == journal.UndoneDone:
		w.noteGivenBack(path, r.Action, covered)
	case r.Status != journal.StatusDone:
		out := w.byHand()
		// Without a key, asking again could do it twice. After a refund that may have worked, a yes
		// under the same key is about a charge that is back.
		if r.Keyed && r.oldAttempt == 0 && covered.state == "" && w.takesReset(r) {
			out = "reset the run from there, so that it asks again under the same key, while the provider still knows that key, or " + w.byHand()
		}
		why := r.Action + ", " + string(r.Status) + ": nobody knows whether it happened"
		if r.Err != nil && slices.Contains(strings.Split(r.Err.Code, "+"), codeUnsaved) {
			why = r.Action + ": it was done, and its result was not saved"
		}
		return w.refuseEffect(r, covered, why, out)
	case covered.state == journal.UndoneUnknown && r.Unsure:
		return w.refuseEffect(r, compensation{}, r.Action+": an earlier try got no answer and may have made an effect too, since the action is not keyed, and "+
			covered.by+" gave back one of the two, or nobody knows", w.byHand())
	case covered.state == journal.UndoneUnknown:
		return w.refuseEffect(r, covered, r.Action, w.byHand())
	case !r.Keyed && r.Unsure:
		// A try that failed or whose worker crashed may have made an effect
		// of its own, and without a key nothing ties it to this success.
		why := r.Action + ": an earlier try failed or its worker crashed, and the action is not keyed, so that try may have made an effect too"
		return w.refuseEffect(r, covered, why, w.byHand())
	case w.skip[path]:
	case w.byName[r.Action] == nil:
		return w.refuseEffect(r, covered, r.Action+", finished", "pass its undo action, or give it back by hand and pass its name to undo.Skip. "+w.notAgain())
	case len(r.Input) == 0 || len(r.Output) == 0:
		return w.refuseEffect(r, covered, r.Action+": its saved input or result is no longer kept", w.byHand())
	default:
		if _, doubt := w.sameAsRefund(r); doubt {
			return w.refuseEffect(r, covered, r.Action+", finished", w.byHand())
		}
		w.placed = append(w.placed, placedEffects{seq: r.Seq, effects: []effect{w.effectOf(r)}})
	}
	return nil
}

// takesReset reports whether the run takes a reset from call r of its current attempt: a cancelled
// one takes none, nor does one that only goes forward. Below a cancelled target a reset helps
// nobody: no run takes the answer. Where nothing between two calls matters to a reset
// (resetMarks) it takes one from both or from neither, and is asked once: a run may have
// thousands of calls, and each plan of a reset reads them all.
func (w *runPlanner) takesReset(r callRecord) bool {
	if w.cancelled {
		return false
	}
	if w.resets == nil {
		w.resets, w.marks = map[int]bool{}, w.resetMarks()
	}
	place, isMark := slices.BinarySearch(w.marks, r.Seq)
	takes, asked := w.resets[place]
	if !asked || isMark {
		_, err := journal.PlanReset(w.view, journal.ResetRequest{From: r.Key}, w.read)
		takes = err == nil
	}
	if !isMark {
		w.resets[place] = takes
	}
	return takes
}

// resetMarks are the places, in order, of the calls of the current attempt whose being kept or
// made again may decide whether the run takes a reset: what gives something back or was given
// back, what has a child or had one, and where the run is itself part of giving back, what has
// no key. In an undo run every call that is done would be one more, but no plan reads one
// (checkNoUndo).
func (w *runPlanner) resetMarks() []int64 {
	matters := map[string]bool{}
	for _, r := range w.calls {
		if r.Compensates != "" {
			matters[r.Compensates] = true
		}
		if r.Compensates != "" || r.compensates || r.Kind == journal.KindCall || r.Kind == journal.KindSpawn {
			matters[r.Key] = true // also when only an older attempt had it there
		}
	}
	note := func(links []journal.ChildLink) { // also of a call that is not kept
		for _, l := range links {
			matters[l.Record] = true
		}
	}
	note(w.view.Children)
	for _, s := range w.view.Past {
		note(s.Children)
	}
	var out []int64
	for _, r := range w.calls {
		if r.oldAttempt == 0 && (matters[r.Key] || w.view.GivesBack() && !r.Keyed) {
			out = append(out, r.Seq)
		}
	}
	return out // w.calls are in this order
}

// refusedOf names the compensation in the run's own flow that was refused for effect r, ""
// when none was: who looks at the provider wants to know what was tried.
func (w *runPlanner) refusedOf(r callRecord) string {
	for _, c := range slices.Backward(w.calls) {
		if c.Compensates == r.Key && c.instance == r.instance && c.oldAttempt == r.oldAttempt && c.Declined() && !c.OnlyLooks() && !c.gaveBack {
			return w.path(c.name)
		}
	}
	return ""
}

// sameAsRefund says of effect r, for the way out, that another try of the same request was made
// to give a call back and gave nothing back, "" when none was. r may be that refund then, sent
// by code without the link: who passes over r alone has undo give the call back a second time.
// doubt says that nobody knows whether that call is back: to undo r then may take the money again.
// Where tries were made for several calls, one in doubt is named first.
func (w *runPlanner) sameAsRefund(r callRecord) (says string, doubt bool) {
	if r.Compensates != "" || r.Request == "" {
		return "", false
	}
	if w.refused == nil {
		w.refused = map[string][]callRecord{}
		for _, c := range slices.Backward(w.calls) {
			if c.Compensates != "" && c.Request != "" && !c.OnlyLooks() && !c.gaveBack {
				id := c.Request + "\x00" + c.Action
				w.refused[id] = append(w.refused[id], c)
			}
		}
	}
	for _, c := range w.refused[r.Request+"\x00"+r.Action] {
		of, ok := w.linkedTo(c)
		if !ok {
			continue
		}
		if doubt = of.compensation.state == journal.UndoneUnknown; says == "" || doubt {
			paid := w.path(of.name)
			says = w.path(c.name) + " asked for the same to give back " + paid + ", and gave nothing back: if this one did, pass its name and " +
				paid + " to undo.Skip, or " + paid + " is given back twice; if not, "
		}
		if doubt {
			break
		}
	}
	return says, doubt
}

// linkedTo is the call that c Compensates. A reset keeps what came before its place, and the
// next attempt has it then: so it is the one of c's own attempt, or of the first one after it.
func (w *runPlanner) linkedTo(c callRecord) (callRecord, bool) {
	attempt := func(r callRecord) int { return cmp.Or(r.oldAttempt, w.view.Attempt) }
	var of callRecord
	found := false
	for _, o := range w.calls {
		if o.Key == c.Compensates && o.instance == c.instance && attempt(o) >= attempt(c) && (!found || attempt(o) < attempt(of)) {
			of, found = o, true
		}
	}
	return of, found
}

// effectOf is the effect of one success. Its ID may never change for a run that
// exists: an effect that was undone under another ID is undone again. And no later run may
// make the same one: an id of the app can name a new run once the old one is gone, and its
// undo runs may still be there. So the instance of the generation that made the effect is in
// it: a request holds it too (keyedEffectID).
func (w *runPlanner) effectOf(r callRecord) effect {
	id := "s\x00" + r.instance + "\x00" + r.Key + "\x00" + strconv.FormatInt(r.Seq, 10) // one success
	if r.keyedID != "" {
		id = "k\x00" + r.keyedID // every success under one key
	}
	h := sha256.Sum256([]byte(string(w.view.Run) + "\x00" + id))
	return effect{
		ID: "undo-" + hex.EncodeToString(h[:8]), Path: w.path(r.name), Action: r.Action,
		Run: w.view.Run, RunKey: w.view.Key, Flow: w.view.Flow, Labels: w.view.Labels, Key: r.Key, Request: r.Request, SentKey: r.sentKey,
		Codec: r.Codec, OutCodec: r.OutputCodec(), Input: r.Input, Output: r.Output,
	}
}
