package journal

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
	"time"
)

// deliver sends a signal ev with the delivery id to the child, and answers how
// many the child keeps then.
func (w *world) deliver(id string) int {
	w.t.Helper()
	_, err := w.st.Deliver(bg, "k", Record{ID: "ev", DeliveryID: id, Output: []byte(`1`), At: w.now})
	w.no(err)
	return len(w.runs["k"].Signals)
}

// continueChild lets the child, begun under l, take the first signal it keeps and
// continue as new.
func (w *world) continueChild(l Lease) {
	w.t.Helper()
	k := w.runs["k"]
	w.no(w.st.Put(bg, "k", l, Record{Key: "ev#0", ID: "ev", Kind: KindWait, Status: StatusDone, Attempt: k.Attempt, Took: k.Signals[0].Record.Key}))
	w.settle("k", l, Settlement{Status: RunQueued, Continue: &Continue{Input: []byte(`{}`), Codec: JSONCodec, Instance: "i_2"}})
}

// pruneChild prunes the ended generations of the child.
func (w *world) pruneChild() {
	w.t.Helper()
	yes, no := func([]RunID) (bool, error) { return true, nil }, func([]RunID) (bool, error) { return false, nil }
	if got, err := PruneOld(w.runs["k"], w.now.Add(time.Second), Below{Final: yes, GaveBack: no}); err != nil || len(got.Instances) != 1 {
		w.t.Fatalf("prune the ended generation: %+v, %v", got, err)
	}
}

// A run that starts again offers the signals its waits took, in any generation,
// so their ids are of the first generation again. Dropped ones leave their ids in
// the history.
func TestADeliveryIDGoesWhereItsSignalGoes(t *testing.T) {
	for _, drop := range []bool{false, true} {
		w := newWorld(t, shapes[0])
		w.create(w.req)
		w.deliver("taken")
		w.deliver("open")
		w.continueChild(w.work("k"))
		k := w.runs["k"]
		if len(k.Delivered) != 1 || !k.Delivered["open"] || !slices.Equal(k.Past[0].Delivered, []string{"taken"}) {
			t.Fatalf("after the continue the generation has %v and the history %v, want open and taken", k.Delivered, k.Past[0].Delivered)
		}
		w.done("k")
		w.resetParent()
		w.req.DropSignals = drop
		if b := w.create(w.req); b.Generation != 1 || b.Attempt != 2 {
			t.Fatalf("the child did not start again: %+v", b)
		}
		if k.Delivered["taken"] == drop || !k.Delivered["open"] || slices.Contains(k.Past[0].Delivered, "taken") != drop {
			t.Errorf("DropSignals %v: the generation has %v and the history %v", drop, k.Delivered, k.Past[0].Delivered)
		}
		had := len(k.Signals)
		if a, b := w.deliver("taken"), w.deliver("open"); a != had || b != had {
			t.Errorf("DropSignals %v: sent again, the run keeps %d and %d signals, want %d", drop, a, b, had)
		}
	}
}

// The end of a child that comes after the generation it belongs to is kept once
// in the history, and the same end after the prune of that generation changes
// nothing of the run.
func TestALateEndIsForgottenWithItsGeneration(t *testing.T) {
	w := newWorld(t, shapes[0])
	w.create(w.req)
	k := w.runs["k"]
	at := Address{Instance: k.Instance, Attempt: 1, Key: "g#0"}
	w.deliver("taken")
	w.continueChild(w.work("k"))
	end := func() string {
		t.Helper()
		w.no(k.deliver(Record{ID: at.EndSignal(), DeliveryID: at.String() + "~end/g/i@a1", Output: []byte(`{}`), At: w.now}, w.now))
		b, err := json.Marshal(k)
		w.no(err)
		return string(b)
	}
	before := len(k.Past[0].Records)
	first := end()
	if len(k.Past) != 1 || len(k.Past[0].Records) != before+1 || len(k.Delivered) != 0 {
		t.Fatalf("the late end is not in the history: %s", first)
	}
	if again := end(); again != first {
		t.Errorf("the same end again changed the run:\n%s\n%s", first, again)
	}
	w.pruneChild()
	pruned, err := json.Marshal(k)
	w.no(err)
	if after := end(); after != string(pruned) {
		t.Errorf("an end sent to the pruned generation changed the run:\n%s\n%s", pruned, after)
	}
	if bytes.Contains(pruned, []byte(at.Instance+"@a1")) {
		t.Errorf("the run still names calls of the generation that was pruned: %s", pruned)
	}
}
