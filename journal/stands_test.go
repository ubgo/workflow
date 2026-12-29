package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// The matrix of "what may stand" (design 4.7): every kind of effect in every
// state, in the child and in a child of it, in its last attempt, an earlier
// one and an ended generation, as each reader of it answers.

var effectKinds = []string{"keyed do", "do", "run", "keyed job", "job", "read-only"}

var effectStates = []string{"done", "unknown", "no", "unknown, then no", "live"}

var effectPlaces = []string{"last", "earlier", "generation"}

type standCase struct {
	kind, state, place string
	below              bool // in a child of the child
}

func (c standCase) String() string {
	at := "child"
	if c.below {
		at = "grandchild"
	}
	return c.kind + "/" + c.state + "/" + at + "/" + c.place
}

func (c standCase) job() bool { return strings.HasSuffix(c.kind, "job") }

// exists reports whether the case can happen.
func (c standCase) exists() bool {
	switch {
	case c.state == "live": // only a run below the child can still act once the child ended
		return c.below && c.kind == "keyed do"
	case c.job() && !c.below && c.place == "last" && c.state == "done": // the child ended done, so it gave no failure
		return false
	case c.job() && !c.below && c.place == "generation": // a generation ends by continuing, which is done
		return c.state == "done"
	}
	return true
}

// answers are what the design says; "" where it does not settle it.
type standAnswers struct{ definite, guard, notes string }

func (c standCase) design() standAnswers {
	yes := func(b bool) string { return map[bool]string{true: "yes", false: "no"}[b] }
	stands := c.kind != "read-only" && (c.state == "done" || c.state == "unknown" || c.state == "live" ||
		c.state == "unknown, then no" && !strings.HasPrefix(c.kind, "keyed"))
	a := standAnswers{definite: yes(!stands), guard: yes(stands && c.kind != "run" && c.place == "earlier"), notes: yes(stands)}
	if c.kind == "run" && c.state == "unknown, then no" { // a Run declares no key, and may send its CallKey: 4.7 speaks of actions and bodies
		a.definite, a.notes = "", ""
	}
	if c.state == "live" && c.place != "earlier" { // the compensation speaks for the last attempt, yet the run below may still act
		a.guard = ""
	}
	return a
}

// effects makes the case on a real store.
type effects struct {
	*world
	c standCase
}

// act does the effect in the current pass of a run and leaves it to its
// caller to end the run. It returns the lease and the record's key, "" for a
// body.
func (w effects) act(id RunID) (Lease, string) {
	l := w.work(id)
	if w.c.job() {
		if w.c.state == "unknown, then no" { // a try of JobRetry
			w.settle(id, l, Settlement{Status: RunQueued, BodyTries: 1, BodyKeyed: w.c.kind == "keyed job", Err: &SavedError{Msg: "lost"}})
			l = w.work(id)
		}
		return l, ""
	}
	s := w.runs[id]
	r := Record{Key: "e#0", ID: "e", Kind: KindDo, Request: string(s.Instance) + "/e", Keyed: w.c.kind == "keyed do", ReadOnly: w.c.kind == "read-only", Attempt: s.Attempt, Tries: 1}
	if w.c.kind == "run" || w.c.kind == "read-only" {
		r.Kind, r.Request = KindRun, ""
	}
	lost := SavedError{Msg: "lost"}
	switch w.c.state {
	case "done":
		r.Status, r.Definite = StatusDone, true
	case "unknown":
		r.Status, r.Err, r.TryErrs = StatusFailed, &lost, []SavedError{lost}
	case "no":
		r.Status, r.Definite, r.Err = StatusFailed, true, &SavedError{Msg: "no"}
	case "unknown, then no":
		r.Status, r.TryErrs = StatusRunning, []SavedError{lost}
		w.no(w.st.Put(bg, id, l, r))
		r.Status, r.Definite, r.Tries, r.Err = StatusFailed, true, 2, &SavedError{Msg: "no"}
		r.TryErrs = append(r.TryErrs, *r.Err)
	case "live":
		r.Status = StatusRunning
	}
	w.no(w.st.Put(bg, id, l, r))
	return l, r.Key
}

// end ends a run the way its effect did.
func (w effects) end(id RunID, l Lease, anchor string) {
	set := Settlement{Status: RunFailed, Anchor: anchor, Err: &SavedError{Msg: "e"}}
	if anchor == "" {
		set.BodyKeyed, set.BodyDefinite = w.c.kind == "keyed job", w.c.state != "unknown"
	}
	if w.c.state == "done" {
		set.Status, set.Err, set.Anchor, set.Output, set.Codec = RunDone, nil, "", []byte("1"), JSONCodec
	}
	w.settle(id, l, set)
}

// refuses ends a run with a plain no of a call that has nothing to do with
// the effect.
func (w effects) refuses(id RunID, l Lease) {
	w.no(w.st.Put(bg, id, l, Record{Key: "no#0", ID: "no", Kind: KindDo, Request: string(w.runs[id].Instance) + "/no", Keyed: true, Status: StatusFailed, Definite: true, Attempt: w.runs[id].Attempt}))
	w.settle(id, l, Settlement{Status: RunFailed, Anchor: "no#0", Err: &SavedError{Msg: "no"}})
}

// below makes the effect in a child g of k, and gives k its end.
func (w effects) below(l Lease) {
	k := w.runs["k"]
	r := Record{Key: "g#0", ID: "g", Kind: KindCall, Request: "gkey", Child: "gkey", Status: StatusRunning, Attempt: k.Attempt}
	w.no(w.st.Put(bg, "k", l, r))
	at := Address{Instance: k.Instance, Attempt: k.Attempt, Key: "g#0"}
	w.create(BeginRequest{Run: "g", Flow: "g", Key: "gkey", Version: 1, Input: []byte(`{}`), InputFP: "fp", Now: w.now, ParentLease: l, Parent: &Parent{Run: "k", Address: at.String(), Identity: "gkey"}})
	gl, anchor := w.act("g")
	if w.c.state == "live" {
		return
	}
	w.end("g", gl, anchor)
	for _, s := range k.Signals {
		if s.Record.ID == at.EndSignal() {
			var e ChildEnd
			w.no(json.Unmarshal(s.Record.Output, &e))
			r.Took, r.Status, r.Definite = s.Record.Key, StatusDone, true
			if e.Status != RunDone {
				r.Status, r.Definite = StatusFailed, e.Definite
			}
		}
	}
	w.no(w.st.Put(bg, "k", l, r))
}

// play runs the case, and leaves the parent failed with the child's end told.
func (c standCase) play(t *testing.T) (*world, ChildEnd) {
	w := effects{newWorld(t, shapes[0]), c}
	named := func() {
		w.no(w.st.Put(bg, "p", w.lease, Record{Key: "c#0", ID: "c", Kind: KindCall, Request: "key", Child: "key", Status: StatusRunning, Attempt: w.at}))
	}
	named()
	w.create(w.req)
	var l Lease
	var anchor string
	if c.below {
		l = w.work("k")
		w.below(l)
	} else {
		l, anchor = w.act("k")
	}
	switch {
	case c.place == "generation":
		w.settle("k", l, Settlement{Status: RunQueued, BodyKeyed: true, Continue: &Continue{Input: []byte(`{}`), Codec: JSONCodec, Instance: "second"}})
		w.refuses("k", w.work("k"))
	case c.job() && !c.below:
		w.end("k", l, anchor)
	default:
		w.refuses("k", l)
	}
	if c.place == "earlier" {
		w.resetParent()
		named()
		if c.job() && !c.below { // a later try of the same job that never began, so it reached nothing
			w.req.Refused = &SavedError{Msg: "refused"}
			w.create(w.req)
		} else {
			w.create(w.req)
			w.refuses("k", w.work("k"))
		}
	}
	ends := w.ends()
	if len(ends) != 1 {
		t.Fatalf("%s: the parent has %d ends", c, len(ends))
	}
	return w.world, ends[0]
}

// answers asks the code.
func (c standCase) answers(t *testing.T) standAnswers {
	yes := func(b bool) string { return map[bool]string{true: "yes", false: "no"}[b] }
	w, end := c.play(t)
	read := func(id RunID) (View, error) { return w.st.View(bg, id) }
	plan := func(compensated bool, req ResetRequest) (ResetPlan, error) {
		v, err := read("p")
		w.no(err)
		for i := range v.Records {
			if v.Records[i].Key == "c#0" {
				v.Records[i].Status = StatusFailed
			}
		}
		if compensated {
			v.Records = append(v.Records, Record{Key: "void#0", ID: "void", Kind: KindDo, Request: "void", Keyed: true, Compensates: "c#0", Status: StatusDone, Definite: true, Attempt: v.Attempt, Seq: 1 << 30})
		}
		return PlanReset(v, req, read)
	}
	_, err := plan(true, ResetRequest{From: "c#0"})
	if err != nil && !errors.Is(err, ErrMisuse) {
		t.Fatalf("%s: %v", c, err)
	}
	next, nerr := plan(false, ResetRequest{From: "c#0", NextKey: []string{"c#0"}})
	if nerr != nil {
		t.Fatalf("%s: NextKey: %v", c, nerr)
	}
	return standAnswers{yes(end.Definite), yes(err != nil), yes(len(next.Notes) > 0)}
}

func TestWhatStands(t *testing.T) {
	var open []string
	wrong, asked := map[string]int{}, 0
	for _, kind := range effectKinds {
		for _, state := range effectStates {
			for _, place := range effectPlaces {
				for _, below := range []bool{false, true} {
					c := standCase{kind, state, place, below}
					if !c.exists() {
						continue
					}
					got, want := c.answers(t), c.design()
					for _, x := range []struct{ reader, got, want string }{{"definite no", got.definite, want.definite}, {"guard refuses", got.guard, want.guard}, {"NextKey names it", got.notes, want.notes}} {
						asked++
						switch {
						case x.want == "":
							open = append(open, fmt.Sprintf("%s, %s: the code says %s", c, x.reader, x.got))
						case x.got != x.want:
							wrong[x.reader]++
							t.Errorf("%s: %s: %s, the design says %s", c, x.reader, x.got, x.want)
						}
					}
				}
			}
		}
	}
	t.Logf("%d answers, wrong: %v\nnot settled by the design:\n%s", asked, wrong, strings.Join(open, "\n"))
}
