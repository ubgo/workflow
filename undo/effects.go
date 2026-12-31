package undo

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"

	"github.com/ubgo/workflow/journal"
)

// groupByRequest groups the tries of the run's Do calls by the request they made,
// each group in creation order. A compensating call is never undone, and a read or
// a call with no effect (a draw from a rate limit) leaves nothing to undo.
func groupByRequest(calls []callRecord) [][]callRecord {
	groupOf := map[string]int{}
	var out [][]callRecord
	for _, r := range calls {
		if r.Kind != journal.KindDo || r.Compensates != "" || r.ReadOnly || r.NoEffect {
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
func (w *runPlanner) planRequest(tries []callRecord) {
	keyed := slices.ContainsFunc(tries, func(r callRecord) bool { return r.Keyed })
	switch {
	case keyed && slices.ContainsFunc(tries, func(r callRecord) bool { return !r.Keyed }):
		w.refuseTries(tries, "keyed in some tries and not in others, so its effects cannot be counted")
	case keyed:
		w.planKeyed(tries)
	default:
		for _, r := range tries {
			w.planTry(r, r.compensation)
		}
	}
}

// refuseTries refuses every try that may be an effect, each by its own name,
// so a Skip of one never passes over another.
func (w *runPlanner) refuseTries(tries []callRecord, why string) {
	for _, r := range tries {
		if r.Status == journal.StatusDone || r.Unknown() {
			w.refuse(w.path(r.name), r.Action+", "+string(r.Status)+": "+why)
		}
	}
}

// planKeyed plans a keyed action's effects, one for each key its tries were
// sent under.
func (w *runPlanner) planKeyed(tries []callRecord) {
	keys, declines := splitByKey(tries)
	done, unknown := 0, false
	for _, r := range tries {
		if r.Status == journal.StatusDone {
			done++
		} else if r.Unknown() {
			unknown = true
		}
	}
	// The count does not match (an operator's NextKey leaves no trace): a
	// success covers another try only when both are known to share a key.
	if declines != w.view.Declines[tries[0].Request] && (done > 1 || done > 0 && unknown) {
		w.planUnknownKeys(tries, done)
		return
	}
	for _, sent := range keys {
		w.planKey(tries[0], sent)
	}
}

// splitByKey splits a keyed request's tries by the key each was sent under, and
// counts the declines they show: a reset that moves a definite no to history
// raises that count, and the count makes the next key.
func splitByKey(tries []callRecord) (keys [][]callRecord, declines int) {
	for _, r := range tries {
		if declines == len(keys) {
			keys = append(keys, nil)
		}
		keys[declines] = append(keys[declines], r)
		if r.inHistory && r.Declined() {
			declines++
		}
	}
	return keys, declines
}

// planUnknownKeys plans tries of which done succeeded, when the key that each was
// sent under cannot be told. One success stands as its own effect once the caller
// dealt by hand with every try that may have happened, which is how a reset
// with NextKey is recovered. With two successes, a Skip of one may name the
// other's effect too, so they stay refused.
func (w *runPlanner) planUnknownKeys(tries []callRecord, done int) {
	inDoubt := func(r callRecord) bool { return r.Unknown() && !w.skip[w.path(r.name)] }
	if done != 1 || slices.ContainsFunc(tries, inDoubt) {
		w.refuseTries(tries, "the keys its tries were sent under cannot be told (a reset gave it a new key)")
		return
	}
	for _, r := range tries {
		if r.Status == journal.StatusDone {
			// Named as the plan before the reset named it, so an effect
			// undone then is not undone again.
			r.keyedID = keyedEffectID(tries[0], r.Seq)
			w.planTry(r, r.compensation)
		}
	}
}

// planKey plans the one effect of the tries sent under one key: its newest
// success, or its last try when none succeeded. first is the first try of the
// whole request.
func (w *runPlanner) planKey(first callRecord, sent []callRecord) {
	newest, oldest := -1, -1
	var compensation journal.Undone // unknown when it is of any try, else done when it is of any
	for i, r := range sent {
		if r.Status == journal.StatusDone {
			newest = i
			if oldest < 0 || r.Seq < sent[oldest].Seq {
				oldest = i
			}
		}
		if r.compensation == journal.UndoneUnknown || r.compensation == journal.UndoneDone && compensation == "" {
			compensation = r.compensation
		}
	}
	if newest < 0 {
		w.planTry(sent[len(sent)-1], compensation)
		return
	}
	r := sent[newest]
	r.keyedID = keyedEffectID(first, sent[oldest].Seq)
	w.planTry(r, compensation)
}

// keyedEffectID names one keyed effect from what never changes once it is
// saved: its request and the order of the first success under its key. A
// reset that runs the call again under the same key, or a NextKey after
// which the key index cannot be told, reaches the same undo run.
func keyedEffectID(first callRecord, seq int64) string {
	return cmp.Or(first.Request, first.instance+"/"+first.Key) + "\x00@" + strconv.FormatInt(seq, 10)
}

// planTry plans one success, or one try whose outcome is unknown. compensation is
// what became of the one that covers it.
func (w *runPlanner) planTry(r callRecord, compensation journal.Undone) {
	path := w.path(r.name)
	switch {
	case r.Status != journal.StatusDone && !r.Unknown(): // it never happened
	case compensation == journal.UndoneDone: // a compensation gave it back
	case r.Status != journal.StatusDone:
		w.refuse(path, r.Action+", "+string(r.Status)+": may have happened")
	case compensation == journal.UndoneUnknown:
		w.refuse(path, r.Action+": its compensation may or may not have undone it")
	case !r.Keyed && (r.Unsure || r.Tries > 1 || len(r.TryErrs) > 0 || r.Reclaims > 0):
		// A try that failed or whose worker crashed may have made an effect
		// of its own, and without a key nothing ties it to this success.
		w.refuse(path, r.Action+": an earlier try failed or its worker crashed, and the action is not keyed, so that try may have made an effect too")
	case w.skip[path]:
	case w.byName[r.Action] == nil:
		w.refuse(path, r.Action+", finished, no undo given")
	case len(r.Input) == 0 || len(r.Output) == 0:
		w.refuse(path, r.Action+": its saved input or result is no longer kept")
	case !w.canOpen(r.Codec) || !w.canOpen(r.OutputCodec()):
		w.refuse(path, r.Action+": its payloads are sealed by a codec this store does not have")
	default:
		w.placed = append(w.placed, placedEffects{seq: r.Seq, effects: []effect{w.effectOf(r)}})
	}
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
