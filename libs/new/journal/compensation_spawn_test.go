package journal

import "testing"

// A run made two others with a Spawn and ended done, and its caller gave it back. That speaks for
// sure of a run of the Spawn only when the flow took an end that says it is done or left nothing.
func TestARefundSpeaksForARunWhoseEndWasTaken(t *testing.T) {
	at := Address{Instance: "i", Attempt: 1, Key: "pay#0"}
	done, failed, empty := ChildEnd{Status: RunDone}, ChildEnd{Status: RunFailed}, ChildEnd{Status: RunFailed, NothingLeft: true}
	signal := func(key, id string, body any) Record {
		return Record{Key: key, Kind: KindSignal, ID: id, Output: mustJSON(body)}
	}
	takes := func(key, signal string) Record {
		return rec(9, key, StatusDone, kind(KindWait), func(r *Record) { r.Took = signal })
	}
	group := func(a, b ChildEnd) Record {
		a.Ref.ID, b.Ref.ID = "a", "b"
		return signal("~all", at.GroupSignal(), GroupOf([]ChildEnd{a, b}, false))
	}
	one := func(key string, run RunID, e ChildEnd) Record {
		e.Ref.ID = run
		return signal(key, at.EndedSignal(), e)
	}
	for name, c := range map[string]struct {
		status RunStatus
		heard  []Record
		wentOn bool // run b was started again alone since
		a, b   Undone
	}{
		"both are done":                    {RunDone, []Record{group(done, done), takes("w#0", "~all")}, false, UndoneDone, UndoneDone},
		"b failed":                         {RunDone, []Record{group(done, failed), takes("w#0", "~all")}, false, UndoneDone, UndoneUnknown},
		"b failed, and left nothing":       {RunDone, []Record{group(done, empty), takes("w#0", "~all")}, false, UndoneDone, UndoneDone},
		"nobody waited for them":           {RunDone, nil, false, UndoneUnknown, UndoneUnknown},
		"the end came, and nobody took it": {RunDone, []Record{group(done, done)}, false, UndoneUnknown, UndoneUnknown},
		"only the end of a was taken":      {RunDone, []Record{one("~a", "a", done), one("~b", "b", done), takes("w#0", "~a")}, false, UndoneDone, UndoneUnknown},
		"b went on alone":                  {RunDone, []Record{group(done, done), takes("w#0", "~all")}, true, UndoneDone, UndoneUnknown},
		"the run itself failed":            {RunFailed, []Record{group(done, failed), takes("w#0", "~all")}, false, UndoneDone, UndoneDone},
	} {
		mid := view(append([]Record{rec(1, "pay#0", StatusDone, kind(KindSpawn))}, c.heard...)...)
		mid.Status, mid.Parent = c.status, &Parent{Run: "top", Identity: "t/mid"}
		mid.Children = []ChildLink{{Run: "a", Record: "pay#0", Identity: "p/a"}, {Run: "b", Record: "pay#0", Identity: "p/b", WentOn: c.wentOn}}
		top := view(rec(1, "mid#0", StatusDone, func(r *Record) { r.Kind, r.Request = KindCall, "t/mid" }), rec(2, "refund#0", StatusDone, keyed, undoes("mid#0")))
		if c.status == RunFailed {
			top.Records[0].Status, top.Records[0].Err = StatusFailed, &SavedError{Msg: "no"}
		}
		top.Run, top.Children = "top", []ChildLink{{Run: "r", Record: "mid#0", Identity: "t/mid"}}
		runs := map[RunID]View{"top": top, "r": mid}
		for _, id := range []RunID{"a", "b"} {
			runs[id] = View{Run: id, Key: "p/" + string(id), Status: RunCancelled, Instance: string(id), Generation: 1, Attempt: 1,
				Parent: &Parent{Run: "r", Identity: "p/" + string(id)}, Records: []Record{does("charge#0", string(id)+"/charge", keyed)}}
		}
		words := map[RunID]Undone{}
		if err := Standings(reader(runs), "top", func(s Standing) error {
			words[s.Run] = s.Word
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if words["a"] != c.a || words["b"] != c.b {
			t.Errorf("%s: a is %q and b is %q, want %q and %q", name, words["a"], words["b"], c.a, c.b)
		}
		// What the run tells its caller names the Spawn when one of the two is in doubt.
		if c.status == RunDone && len(c.heard) > 0 {
			names, _ := mid.namesOf(mid.untold(mid.Stands()))
			if got, want := len(names) > 0, c.a != UndoneDone || c.b != UndoneDone; got != want {
				t.Errorf("%s: the run tells its caller of %q, want it told: %v", name, names, want)
			}
		}
	}
}
