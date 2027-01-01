package journal

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

// A trip asks for a card, makes two groups of bookings and fails. The points are the places
// where a reset makes the failure again, in the order of the run.
func TestResetPoints(t *testing.T) {
	failed := func(key string, kind Kind, seq int64) Record {
		return Record{Key: key, Kind: kind, Status: StatusFailed, Seq: seq}
	}
	done := func(key string, kind Kind, seq int64) Record {
		return Record{Key: key, Kind: kind, Status: StatusDone, Seq: seq}
	}
	hotels := done("hotels#0", KindSpawn, 2)
	flights := done("flights#0", KindSpawn, 4)
	detached := flights
	detached.Detached = true
	heard := done("all#0", KindWait, 5)
	heard.Took = SignalKey(Address{Instance: "i", Attempt: 1, Key: "flights#0"}.GroupSignal(), 0)
	children := []ChildLink{{Run: "h1", Record: "hotels#0"}, {Run: "gone", Record: "flights#0"}, {Run: "f1", Record: "flights#0"}, {Run: "f2", Record: "flights#0"}}
	ok, no := RunDone, RunFailed
	for name, c := range map[string]struct {
		status  RunStatus
		records []Record
		anchor  string
		wraps   string // the call that the error names
		h1, f2  RunStatus
		want    string // From, "+" for KeepDone, "?" for a guess
	}{
		"the error wraps a call":                         {no, []Record{done("a#0", KindDo, 1), failed("card#0", KindDo, 2)}, "card#0", "card#0", ok, ok, "card#0"},
		"it names the later of two":                      {no, []Record{failed("b#0", KindDo, 3), failed("a#0", KindDo, 1)}, "a#0", "b#0", ok, ok, "a#0"},
		"it wraps none":                                  {no, []Record{failed("card#0", KindDo, 1)}, "card#0", "", ok, ok, "card#0?"},
		"a child failed":                                 {no, []Record{hotels, flights}, "", "", ok, no, "flights#0+"},
		"a child was cancelled":                          {no, []Record{hotels, flights}, "", "", ok, RunCancelled, "flights#0+"},
		"children of two Spawns failed":                  {no, []Record{flights, hotels}, "", "", no, no, "hotels#0+ flights#0+"},
		"a card was refused, and then a child failed":    {no, []Record{failed("card#0", KindDo, 1), hotels, flights}, "card#0", "", ok, no, "flights#0+ card#0+?"},
		"the error is of a card before the failed child": {no, []Record{failed("card#0", KindDo, 1), flights}, "card#0", "card#0", ok, no, "card#0+ flights#0+"},
		"the error is of a card after it":                {no, []Record{flights, failed("card#0", KindDo, 6)}, "card#0", "card#0", ok, no, "flights#0+ card#0"},
		"a refused card after it":                        {no, []Record{flights, failed("card#0", KindDo, 6)}, "card#0", "", ok, no, "flights#0+ card#0?"},
		"nobody waited for the detached child":           {no, []Record{detached}, "", "", ok, no, ""},
		"the flow heard of the detached child":           {no, []Record{detached, heard}, "", "", ok, no, "flights#0+"},
		"no call failed":                                 {no, []Record{done("a#0", KindDo, 1), hotels}, "", "", ok, ok, ""},
		"a plain job":                                    {no, nil, "", "", ok, ok, FromBody},
		"a plain job with an event":                      {no, []Record{done("seen#0", KindEvent, 1)}, "", "", ok, ok, FromBody},
		"it is done":                                     {ok, []Record{failed("card#0", KindDo, 1)}, "", "", ok, no, ""},
		"it changed":                                     {RunChanged, []Record{failed("card#0", KindDo, 1), flights}, "", "", ok, no, ""},
		"it waits":                                       {RunWaiting, []Record{failed("card#0", KindDo, 1)}, "", "", ok, no, ""},
	} {
		t.Run(name, func(t *testing.T) {
			v := View{Run: "trip", Status: c.status, Instance: "i", Generation: 1, Attempt: 1, Records: c.records, Anchor: c.anchor,
				Children: children, Err: &SavedError{Msg: "no trip", Call: c.wraps}}
			before := slices.Clone(c.records)
			points, err := v.ResetPoints(func(id RunID) (View, error) {
				status, is := map[RunID]RunStatus{"h1": c.h1, "f1": ok, "f2": c.f2}[id]
				if !is {
					return View{}, ErrNotFound
				}
				return View{Run: id, Status: status}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for i, p := range points {
				text := p.From
				if p.KeepDone {
					text += "+"
				}
				if p.IsGuess {
					text += "?"
				}
				got = append(got, text)
				if child := (map[string]RunID{"hotels#0": "h1", "flights#0": "f2"})[p.From]; p.Child != child {
					t.Errorf("%s names child %q, want %q", p.From, p.Child, child)
				}
				hasLater := i+1 < len(points) && !points[i+1].IsGuess && !p.IsGuess
				if p.Why == "" || hasLater != strings.Contains(p.Why, "Begin at "+points[min(i+1, len(points)-1)].From) {
					t.Errorf("%s says %q; a later point is there: %v", p.From, p.Why, hasLater)
				}
			}
			if text := strings.Join(got, " "); text != c.want {
				t.Errorf("the points are %q, want %q", text, c.want)
			}
			if !slices.EqualFunc(before, v.Records, func(a, b Record) bool { return a.Key == b.Key }) {
				t.Error("it changed the order of the records it was asked about")
			}
		})
	}
}

// A store that does not answer is no child that went well.
func TestResetPointsNeedTheChildren(t *testing.T) {
	v := View{Status: RunFailed, Instance: "i", Records: []Record{{Key: "parts#0", Kind: KindSpawn, Status: StatusDone, Seq: 1}},
		Children: []ChildLink{{Run: "c", Record: "parts#0"}}}
	if _, err := v.ResetPoints(nil); !errors.Is(err, ErrMisuse) {
		t.Errorf("with no way to read a child: %v, want ErrMisuse", err)
	}
	down := errors.New("the database is down")
	if _, err := v.ResetPoints(func(RunID) (View, error) { return View{}, down }); !errors.Is(err, down) {
		t.Errorf("the store failed: %v, want its error", err)
	}
}

// After an undo a reset is refused unless it makes anew what was given back. Each point says
// that there was one, and a later attempt without a mark says nothing of it.
func TestResetPointsTellOfAnUndo(t *testing.T) {
	plain := View{Status: RunFailed}
	order := View{Status: RunFailed, Instance: "i", Anchor: "ship#0", Err: &SavedError{Call: "ship#0"}, Records: []Record{
		{Key: "charge#0", Kind: KindDo, Status: StatusDone, Seq: 1}, {Key: "ship#0", Kind: KindDo, Status: StatusFailed, Seq: 2}}}
	for _, v := range []View{plain, order} {
		for _, mark := range []*UndoMark{nil, {Whole: true}} {
			v.Undone = mark
			ps, err := v.ResetPoints(nil)
			if err != nil || len(ps) != 1 || strings.Contains(ps[0].Why, "An undo of this run began") != (mark != nil) {
				t.Errorf("with the mark %v: %+v, %v", mark, ps, err)
			}
		}
	}
}
