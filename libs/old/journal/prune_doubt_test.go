package journal

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// What a prune leaves of a generation says as much as the generation said, or more
// carefully: a line reads as given back only when all that it stands for did. Every history
// here has two charges in its first generation, over one or two attempts, with what became
// of each and of its own refund, and a refund of the whole run by a call above.
func TestAPrunedGenerationIsNoSurerThanItWas(t *testing.T) {
	noon := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	charges := map[string]func(*Record){
		"done":    func(*Record) {},
		"twice":   func(r *Record) { r.Unsure, r.Keyed = true, false },
		"unknown": func(r *Record) { r.Status, r.Definite = StatusFailed, false },
		"refused": func(r *Record) { r.Status = StatusFailed },
	}
	refunds := map[string]func(*Record){
		"none":    nil,
		"done":    func(*Record) {},
		"unknown": func(r *Record) { r.Status, r.Definite = StatusFailed, false },
		"refused": func(r *Record) { r.Status = StatusFailed },
	}
	bodies := map[string]func(*PastState){
		"calls":        func(*PastState) {},
		"body done":    func(p *PastState) { p.BodyKey, p.BodyEnd, p.Records = "b", BodyDone, nil },
		"body twice":   func(p *PastState) { p.BodyKey, p.BodyEnd, p.BodyTwice, p.Records = "b", BodyDone, true, nil },
		"body unknown": func(p *PastState) { p.BodyKey, p.BodyEnd, p.Records = "b", BodyUnknown, nil },
	}
	seen := map[string]int{}
	play := func(name, charge, refund, body string, resetBetween bool, status RunStatus, above string, worked time.Duration) {
		change := func(f func(*Record), more ...func(*Record)) func(*Record) {
			return func(r *Record) {
				r.Started = noon.Add(-time.Hour)
				f(r)
				for _, m := range more {
					m(r)
				}
			}
		}
		first := []*Stored{{Record: does("a#0", "i/a", keyed, change(charges[charge]))}}
		if f := refunds[refund]; f != nil {
			first = append(first, &Stored{Record: does("ua#0", "i/ua", keyed, undoes("a#0"), change(f))})
		}
		second := []*Stored{{Record: does("b#0", "i/b", keyed, change(charges["done"]))}}
		st := &RunState{}
		st.Run, st.Status, st.Attempt, st.Instance, st.Generation = "pay", RunQueued, 1, "j", 2
		one := &PastState{Instance: "i", Generation: 1, Attempt: 1, Records: append(first, second...), Offerable: true, Ended: noon.Add(-time.Minute)}
		if resetBetween {
			for _, s := range second {
				s.Record.Attempt = 2
			}
			st.Attempt = 2
			st.Past = []*PastState{{Instance: "i", Generation: 1, Attempt: 1, Records: first}}
			one.Attempt, one.Records = 2, second
		}
		bodies[body](one)
		one.Called = len(one.Records) > 0
		st.Past = append(st.Past, one)
		order := View{Run: "order", Status: RunFailed, Instance: "o", Attempt: 1, Generation: 1,
			Records:  []Record{does("pay#0", "pay", kind(KindCall)), does("back#0", "o/back", undoes("pay#0"), change(refunds[above], func(r *Record) { r.Started = noon }))},
			Children: []ChildLink{{Run: "pay", Record: "pay#0", Identity: "pay"}}}
		type place struct{ generation, attempt int }
		words := func() map[place][]Undone {
			ended := *st
			ended.Status, ended.LastPass = status, noon.Add(worked)
			out := map[place][]Undone{}
			err := Standings(func(id RunID) (View, error) {
				if id == "order" {
					return order, nil
				}
				return ended.view(), nil
			}, "order", func(s Standing) error {
				if s.Run == "pay" && !s.Reached {
					at := place{s.Generation, s.Attempt}
					out[at] = append(out[at], s.Word)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			return out
		}
		kept := words()
		none := func([]RunID) (bool, error) { return false, nil }
		if got, err := PruneOld(st, noon, Below{Final: none, GaveBack: none}); err != nil || len(got.Instances) != 1 {
			t.Fatalf("setting: %s: pruned %+v, %v", name, got, err)
		}
		pruned := words()
		for at, was := range kept {
			is := pruned[at]
			if len(is) != 1 {
				t.Errorf("%s: attempt %d said %q, and its line says %q", name, at.attempt, was, is)
				continue
			}
			if is[0] == UndoneUnknown && !slices.ContainsFunc(was, func(w Undone) bool { return w != UndoneDone }) {
				t.Errorf("%s: attempt %d said %q before the prune, and nobody knows after it", name, at.attempt, was)
			}
			for _, w := range was {
				seen[fmt.Sprintf("%s: %q, then %q", status, w, is[0])]++
				if is[0] == UndoneDone && w != UndoneDone {
					t.Errorf("%s: attempt %d said %q before the prune, and is given back after it", name, at.attempt, was)
				}
			}
		}
	}
	for charge := range charges {
		for refund := range refunds {
			for body := range bodies {
				for _, reset := range []bool{false, true} {
					for _, status := range []RunStatus{RunFailed, RunDone, RunCancelled} {
						for _, above := range []string{"done", "unknown", "refused"} {
							for _, worked := range []time.Duration{-time.Second, time.Second} {
								name := fmt.Sprintf("charge %s, its refund %s, %s, reset %v, %s, refund above %s, last pass %v from it", charge, refund, body, reset, status, above, worked)
								play(name, charge, refund, body, reset, status, above, worked)
							}
						}
					}
				}
			}
		}
	}
	for _, status := range []RunStatus{RunFailed, RunDone} {
		for _, word := range []Undone{UndoneDone, UndoneUnknown} {
			if want := fmt.Sprintf("%s: %q, then %q", status, word, word); seen[want] == 0 {
				t.Errorf("no history of the table was %s: %v", want, seen)
			}
		}
	}
}
