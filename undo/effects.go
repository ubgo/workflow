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
// action's are one each.
func (w *runPlanner) planRequest(tries []callRecord) error {
	var keyed, unkeyed bool // of the tries that did something, or may have
	for _, r := range tries {
		if r.Status == journal.StatusDone || r.Unknown() {
			keyed, unkeyed = keyed || r.Keyed, unkeyed || !r.Keyed
		}
	}
	switch {
	case keyed && unkeyed:
		return w.refuseTries(tries)
	case keyed:
		w.planKeyed(tries)
	default:
		w.noteSettling(tries, func(r callRecord) bool { return r.Status == journal.StatusDone || r.Unknown() })
		for _, r := range tries {
			w.planTry(r, r.compensation)
		}
	}
	return nil
}

// refuseTries refuses every try that may be an effect, each by its own name, since the action
// was keyed in some of them and not in others: so a Skip of one never passes over another. One
// that has a done compensation of its own is settled by that. One that an earlier Run undid,
// before the action changed, says so: who gives back by hand would do it once more.
func (w *runPlanner) refuseTries(tries []callRecord) error {
	for _, r := range tries {
		switch {
		case r.Status != journal.StatusDone && !r.Unknown():
		case r.compensation.state == journal.UndoneDone:
			w.noteGivenBack(w.path(r.name), r.Action, r.compensation)
		default:
			why, out := "keyed in some tries and not in others, so its effects cannot be counted", byHand
			switch undone, err := w.isUndone(r, tries); {
			case err != nil:
				return err
			case undone:
				out = "undo gave this one back already, so give back nothing for it, and pass its name to undo.Skip"
			}
			w.refuse(w.path(r.name), r.Action+", "+string(r.Status)+": "+why+": "+out)
		}
	}
	return nil
}

// isUndone reports whether an earlier Run undid what try r did, one of the tries of its
// request. That Run named the effect by the tries as they are here, as long as those with its
// key were the only ones.
func (w *runPlanner) isUndone(r callRecord, tries []callRecord) (bool, error) {
	if r.Status != journal.StatusDone {
		return false, nil
	}
	if r.Keyed {
		oldest := r.Seq
		for _, o := range tries {
			if o.Keyed && o.Status == journal.StatusDone && o.sentKey == r.sentKey && o.Action == r.Action {
				oldest = min(oldest, o.Seq)
			}
		}
		r.keyedID = keyedEffectID(tries[0], oldest)
	}
	run, err := readUndoRun(w.read, undoRunID(w.effectOf(r)))
	return run.undone, err
}

// planKeyed plans a keyed action's effects, one for each key its tries were
// sent under: a definite no and an operator's NextKey each lead to a new key.
func (w *runPlanner) planKeyed(tries []callRecord) {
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
		w.planKey(tries[0], sent)
	}
}

// planKey plans the tries sent under one key. Those of one action are one effect. When
// several actions sent it, each may have made an effect of its own, at another provider, or
// one is a new name of the other and there is one effect: nobody can say, so a person looks
// at each that stands. Skip settles the tries of the action it names, and leaves the
// others. When one action alone did something, any of the tries names that one effect.
func (w *runPlanner) planKey(first callRecord, sent []callRecord) {
	var actions []string
	byAction := map[string][]callRecord{}
	for _, r := range sent {
		if (r.Status == journal.StatusDone || r.Unknown()) && !slices.Contains(actions, r.Action) {
			actions = append(actions, r.Action)
		}
		byAction[r.Action] = append(byAction[r.Action], r)
	}
	w.noteSettling(sent, func(r callRecord) bool { return len(actions) == 1 || slices.Contains(actions, r.Action) })
	if len(actions) < 2 {
		if w.isSkipped(sent) {
			return
		}
		if len(actions) == 1 { // the no of another action says nothing of this one
			sent = byAction[actions[0]]
		}
		w.planEffect(first, sent)
		return
	}
	actions = slices.DeleteFunc(actions, func(a string) bool { return w.isSkipped(byAction[a]) })
	if len(actions) == 1 {
		w.planEffect(first, byAction[actions[0]])
		return
	}
	for _, a := range actions {
		tries := byAction[a]
		r := lastToSpeak(tries)
		if i := slices.IndexFunc(tries, func(r callRecord) bool { return r.Status == journal.StatusDone }); i >= 0 {
			r = tries[i]
		}
		if c := coverOf(tries); c.state == journal.UndoneDone {
			w.noteGivenBack(w.path(r.name), r.Action, c)
		} else {
			w.refuse(w.path(r.name), r.Action+", "+string(r.Status)+": the same key was sent with action "+
				strings.Join(slices.DeleteFunc(slices.Clone(actions), func(b string) bool { return b == a }), " and ")+
				" too, so nobody knows whether that is one effect or two: "+byHand)
		}
	}
}

// isSkipped reports whether undo.Skip names any of the tries: the page of the run shows
// each of them, and all asked for one thing.
func (w *runPlanner) isSkipped(tries []callRecord) bool {
	return slices.ContainsFunc(tries, func(r callRecord) bool { return w.skip[w.path(r.name)] })
}

// coverOf is the compensation of tries of one effect: unknown when it is of any try, else
// done when it is of any.
func coverOf(tries []callRecord) (covered compensation) {
	for _, r := range tries {
		if r.compensation.state == journal.UndoneUnknown || r.compensation.state == journal.UndoneDone && covered.state == "" {
			covered = r.compensation
		}
	}
	return covered
}

// planEffect plans the one effect of the tries that one action sent under one key: its newest
// success, or its last try when none succeeded. first is the first try of the
// whole request. Skip settles it by the name of any of the tries.
func (w *runPlanner) planEffect(first callRecord, sent []callRecord) {
	if w.isSkipped(sent) {
		return
	}
	newest, oldest, covered := -1, -1, coverOf(sent)
	for i, r := range sent {
		if r.Status == journal.StatusDone {
			newest = i
			if oldest < 0 || r.Seq < sent[oldest].Seq {
				oldest = i
			}
		}
	}
	if newest < 0 {
		w.planTry(lastToSpeak(sent), covered)
		return
	}
	r := sent[newest]
	r.keyedID = keyedEffectID(first, sent[oldest].Seq)
	w.planTry(r, covered)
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

// keyedEffectID names one keyed effect from what never changes once it is
// saved: its request and the order of the first success under its key. A
// reset that runs the call again under the same key reaches the same undo run,
// and a success under a new key gets one of its own.
func keyedEffectID(first callRecord, seq int64) string {
	return cmp.Or(first.Request, first.instance+"/"+first.Key) + "\x00@" + strconv.FormatInt(seq, 10)
}

// planTry plans one success, or one try whose outcome is unknown. covered is
// the compensation that covers it.
func (w *runPlanner) planTry(r callRecord, covered compensation) {
	path := w.path(r.name)
	switch {
	case r.Status != journal.StatusDone && !r.Unknown(): // it never happened
	case covered.state == journal.UndoneDone:
		w.noteGivenBack(path, r.Action, covered)
	case r.Status != journal.StatusDone:
		out := byHand
		if r.Keyed && r.oldAttempt == 0 { // without a key, asking again could do it twice
			out = "reset the run from there, so that it asks again under the same key, or " + byHand
		}
		w.refuse(path, r.Action+", "+string(r.Status)+": nobody knows whether it happened: "+out)
	case covered.state == journal.UndoneUnknown && r.Unsure:
		w.refuse(path, r.Action+": an earlier try got no answer and may have made an effect too, since the action is not keyed, and "+
			covered.by+" gave back one of the two, or nobody knows: "+byHand)
	case covered.state == journal.UndoneUnknown:
		w.refuse(path, r.Action+": "+w.refusedOf(r)+covered.by+" may have given it back, or not: "+byHand)
	case !r.Keyed && r.Unsure:
		// A try that failed or whose worker crashed may have made an effect
		// of its own, and without a key nothing ties it to this success.
		w.refuse(path, r.Action+": an earlier try failed or its worker crashed, and the action is not keyed, so that try may have made an effect too: "+byHand)
	case w.skip[path]:
	case w.byName[r.Action] == nil:
		w.refuse(path, r.Action+", finished: pass its undo action, or give it back by hand and pass its name to undo.Skip")
	case len(r.Input) == 0 || len(r.Output) == 0:
		w.refuse(path, r.Action+": its saved input or result is no longer kept: "+byHand)
	case !w.canOpen(r.Codec) || !w.canOpen(r.OutputCodec()):
		w.refuse(path, r.Action+": its payloads are sealed by a codec this store does not have: give Run the store with it (journal.WithCodec)")
	default:
		w.placed = append(w.placed, placedEffects{seq: r.Seq, effects: []effect{w.effectOf(r)}})
	}
}

// refusedOf says which compensation in the run's own flow was refused for effect r, ""
// when none was: who looks at the provider wants to know what was tried.
func (w *runPlanner) refusedOf(r callRecord) string {
	for _, c := range slices.Backward(w.calls) {
		if c.Compensates == r.Key && c.instance == r.instance && c.oldAttempt == r.oldAttempt && c.Declined() && !c.OnlyLooks() {
			return w.path(c.name) + " was refused, and "
		}
	}
	return ""
}

// canOpen reports whether the undo can open payloads saved with the codec
// name, as decoder does: checked while planning, so no undo starts that would
// stop halfway.
func (p *planner) canOpen(name string) bool {
	if name == "" || name == journal.JSONCodec {
		return true
	}
	c := journal.CodecOf(p.store)
	return c != nil && c.Name() == name
}

// effectOf is the effect of one success. Its ID may never change for a run that
// exists: an effect that was undone under another ID is undone again.
func (w *runPlanner) effectOf(r callRecord) effect {
	id := "s\x00" + r.Key + "\x00" + strconv.FormatInt(r.Seq, 10) // one success
	if r.keyedID != "" {
		id = "k\x00" + r.keyedID // every success under one key
	}
	h := sha256.Sum256([]byte(string(w.view.Run) + "\x00" + id))
	return effect{
		ID: "undo-" + hex.EncodeToString(h[:8]), Path: w.path(r.name), Action: r.Action,
		Run: w.view.Run, RunKey: w.view.Key, Flow: w.view.Flow, Labels: w.view.Labels, Key: r.Key,
		Codec: r.Codec, OutCodec: r.OutputCodec(), Input: r.Input, Output: r.Output,
	}
}
