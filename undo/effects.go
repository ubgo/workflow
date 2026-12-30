package undo

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"

	"github.com/ubgo/workflow/journal"
)

// requests groups the run's Do effects by the request they made, each group
// in creation order. A compensating call is never undone, and a read or a
// call with no effect (a rate-limit take, a health wait) leaves nothing to
// undo.
func requests(recs []rec) [][]rec {
	idx := map[string]int{}
	var out [][]rec
	for _, r := range recs {
		if r.Kind != journal.KindDo || r.Compensates != "" || r.ReadOnly || r.NoEffect {
			continue
		}
		id := cmp.Or(r.Request, r.instance+"/"+r.Key+"~a"+strconv.Itoa(r.Attempt))
		n, ok := idx[id]
		if !ok {
			n = len(out)
			idx[id] = n
			out = append(out, nil)
		}
		out[n] = append(out[n], r)
	}
	return out
}

// doEffects plans the effects of one request, whose tries are in creation
// order. A keyed action's successes under one key are one effect; any other
// action's are one each.
func (w *runWalk) doEffects(tries []rec) {
	keyed := slices.ContainsFunc(tries, func(r rec) bool { return r.Keyed })
	switch {
	case keyed && slices.ContainsFunc(tries, func(r rec) bool { return !r.Keyed }):
		w.refuseTries(tries, "keyed in some tries and not in others, so its effects cannot be counted")
	case keyed:
		w.keyedEffects(tries)
	default:
		for _, r := range tries {
			w.effect(r, r.word)
		}
	}
}

// refuseTries refuses every try that may be an effect, each by its own name,
// so a Skip of one never passes over another.
func (w *runWalk) refuseTries(tries []rec, why string) {
	for _, r := range tries {
		if r.Status == journal.StatusDone || r.Unknown() {
			w.refuse(w.path(r.name), r.Action+", "+string(r.Status)+": "+why)
		}
	}
}

// keyedEffects plans a keyed action's effects, one for each key its tries were
// sent under.
func (w *runWalk) keyedEffects(tries []rec) {
	keys, declines := byKey(tries)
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
	if declines != w.v.Declines[tries[0].Request] && (done > 1 || done > 0 && unknown) {
		w.untoldKeys(tries, done)
		return
	}
	for _, sent := range keys {
		w.oneKey(tries[0], sent)
	}
}

// byKey splits a keyed request's tries by the key each was sent under, and
// counts the declines they show: a reset raises the decline count, which makes
// the next key, after moving a definite no.
func byKey(tries []rec) (keys [][]rec, declines int) {
	for _, r := range tries {
		if declines == len(keys) {
			keys = append(keys, nil)
		}
		keys[declines] = append(keys[declines], r)
		if r.moved && r.Declined() {
			declines++
		}
	}
	return keys, declines
}

// untoldKeys plans tries of which done succeeded, when the key each was sent
// under cannot be told. One success stands as its own effect once the caller
// dealt by hand with every try that may have happened, which is how a reset
// with NextKey is recovered. With two successes, a Skip of one may name the
// other's effect too, so they stay refused.
func (w *runWalk) untoldKeys(tries []rec, done int) {
	open := func(r rec) bool { return r.Unknown() && !w.skip[w.path(r.name)] }
	if done != 1 || slices.ContainsFunc(tries, open) {
		w.refuseTries(tries, "the keys its tries were sent under cannot be told (a reset gave it a new key)")
		return
	}
	for _, r := range tries {
		if r.Status == journal.StatusDone {
			// Named as the plan before the reset named it, so an effect
			// undone then is not undone again.
			r.effect = keyedEffect(tries[0], r.Seq)
			w.effect(r, r.word)
		}
	}
}

// oneKey plans the one effect of the tries sent under one key: its newest
// success, or its last try when none succeeded. first is the first try of the
// whole request.
func (w *runWalk) oneKey(first rec, sent []rec) {
	newest, oldest := -1, -1
	var word journal.Undone // unknown when it is of any try, else done when it is of any
	for i, r := range sent {
		if r.Status == journal.StatusDone {
			newest = i
			if oldest < 0 || r.Seq < sent[oldest].Seq {
				oldest = i
			}
		}
		if r.word == journal.UndoneUnknown || r.word == journal.UndoneDone && word == "" {
			word = r.word
		}
	}
	if newest < 0 {
		w.effect(sent[len(sent)-1], word)
		return
	}
	r := sent[newest]
	r.effect = keyedEffect(first, sent[oldest].Seq)
	w.effect(r, word)
}

// keyedEffect names one keyed effect from what never changes once it is
// saved: its request and the order of the first success under its key. A
// reset that runs the call again under the same key, or a NextKey after
// which the key index cannot be told, reaches the same undo run.
func keyedEffect(first rec, seq int64) string {
	return cmp.Or(first.Request, first.instance+"/"+first.Key) + "\x00@" + strconv.FormatInt(seq, 10)
}

// effect plans one success, or one try whose outcome is unknown; s is what became
// of the compensation that speaks for it.
func (w *runWalk) effect(r rec, s journal.Undone) {
	path := w.path(r.name)
	switch {
	case r.Status != journal.StatusDone && !r.Unknown(): // it never happened
	case s == journal.UndoneDone: // a compensation gave it back
	case r.Status != journal.StatusDone:
		w.refuse(path, r.Action+", "+string(r.Status)+": may have happened")
	case s == journal.UndoneUnknown:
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
		w.blocks = append(w.blocks, block{seq: r.Seq, steps: []step{w.stepOf(r)}})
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

// stepOf is the undo step of one success.
func (w *runWalk) stepOf(r rec) step {
	id := "s\x00" + r.Key + "\x00" + strconv.FormatInt(r.Seq, 10) // one success
	if r.effect != "" {
		id = "k\x00" + r.effect // every success under one key
	}
	h := sha256.Sum256([]byte(string(w.v.Run) + "\x00" + id))
	return step{
		ID: "undo-" + hex.EncodeToString(h[:8]), Path: w.path(r.name), Action: r.Action,
		Run: w.v.Run, RunKey: w.v.Key, Flow: w.v.Flow, Labels: w.v.Labels, Key: r.Key,
		Codec: r.Codec, OutCodec: r.OutputCodec(), Input: r.Input, Output: r.Output,
	}
}
