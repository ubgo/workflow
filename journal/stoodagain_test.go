package journal

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// The row of "What may stand" for an effect that a run gave back itself and an
// operator said stands since: no compensation above speaks for it. The top run
// calls c#0 and compensates it; the effect is one, two or three calls down.

// stoodTree makes the runs. marks and later are the effect's history.
func stoodTree(kind string, depth, generation int, mark []Compensation, refund ...Record) map[RunID]View {
	link := func(key, child string) (Record, ChildLink) {
		r := does(key, child)
		r.Kind = KindCall
		return r, ChildLink{Run: RunID(child), Record: key, Identity: child}
	}
	void := does("void#0", "top/void", undoes("c#0"))
	void.Seq = 9
	call, l := link("c#0", "k1")
	call.Seq = 1
	runs := map[RunID]View{"top": {Run: "top", Status: RunFailed, Generation: 1, Attempt: 1, Records: []Record{call, void}, Children: []ChildLink{l}}}
	for i := 1; i < depth; i++ {
		r, l := link("n#0", fmt.Sprintf("k%d", i+1))
		id := RunID(fmt.Sprintf("k%d", i))
		runs[id] = View{Run: id, Key: string(id), Status: RunDone, Generation: 1, Attempt: 1, Records: []Record{r}, Children: []ChildLink{l}}
	}
	id := RunID(fmt.Sprintf("k%d", depth))
	at := id
	e := does("a#0", "e/a")
	var kids []ChildLink
	switch kind {
	case "run":
		e.Kind, e.Request = KindRun, ""
	case "call", "body":
		e, l = link("a#0", "x")
		kids = append(kids, l)
		x := View{Run: "x", Key: "x", Status: RunDone, Generation: 1, Attempt: 1, Records: []Record{does("b#0", "x/b")}}
		if kind == "body" {
			x.Records, x.BodyKey, x.BodyEnd = nil, "x/body", BodyDone
		}
		runs["x"] = x
	case "item":
		at = "x"
		g := does("g#0", "")
		g.Kind = KindSpawn
		runs[id] = View{Run: id, Key: string(id), Status: RunDone, Generation: 1, Attempt: 1, Records: []Record{g}, Children: []ChildLink{{Run: "x", Record: "g#0", Identity: "g/beef#0"}}}
	}
	e.Compensation = mark
	recs := append([]Record{e}, refund...)
	v := View{Run: at, Key: string(at), Status: RunDone, Generation: 1, Attempt: 1, Records: recs, Children: kids}
	if at == "x" {
		v.Key = "g/beef#0"
	}
	if generation > 1 { // the effect is in a generation that continued as new
		v.Past = []Stretch{{Generation: 1, Attempt: 1, Continued: true, Records: recs, Children: kids}}
		v.Generation, v.Records, v.Children = generation, nil, nil
	}
	runs[at] = v
	return runs
}

func TestStoodAgain(t *testing.T) {
	first := does("u#0", "e/u", undoes("a#0"))
	next := does("u#1", "e/u2", undoes("a#0"))
	same := does("u#0", "e/u", undoes("a#0"), func(r *Record) { r.Attempt = 2 })
	kept := []Compensation{{By: "u#0", Request: "e/u", Attempt: 1, Outcome: UndoneSettled, Was: UndoneDone}}
	stories := map[string]struct {
		mark   []Compensation
		refund []Record
		stands bool
	}{
		"given back":       {nil, []Record{first}, false},
		"given back, kept": {kept, []Record{first}, true},
		"given back, kept, given back by another call":  {kept, []Record{first, next}, false},
		"given back, kept, given back by the same call": {kept, []Record{same}, false},
	}
	for name, c := range stories {
		for _, kind := range []string{"do", "run", "call", "body", "item"} {
			for depth := 1; depth <= 3; depth++ {
				for generation := 1; generation <= 2; generation++ {
					where := fmt.Sprintf("%s: %s, %d deep, generation 1 of %d", name, kind, depth, generation)
					runs := stoodTree(kind, depth, generation, c.mark, c.refund...)
					read := func(id RunID) (View, error) { return runs[id], nil }
					top := runs["top"]
					_, err := PlanReset(top, ResetRequest{From: "c#0"}, read)
					if want := c.stands && kind != "run"; (err != nil) != want { // a Run is made again by every attempt, so the guard never asks about one
						t.Errorf("%s: the reset gave %v, want a refusal %v", where, err, want)
						continue
					}
					if err != nil && !strings.Contains(err.Error(), `once it is given back or accepted, reset from c#0 with NextKey("c#0")`) {
						t.Errorf("%s: %v", where, err)
					}
					plan, err := PlanReset(top, ResetRequest{From: "c#0", NextKey: []string{"c#0"}}, read) // the way on
					if err != nil {
						t.Errorf("%s: the way on is refused: %v", where, err)
						continue
					}
					if told := slices.ContainsFunc(plan.Notes, func(n string) bool { return strings.Contains(n, "is made again under a new key") }); told != c.stands {
						t.Errorf("%s: the notes %q, want it named %v", where, plan.Notes, c.stands)
					}
				}
			}
		}
	}
}
