package journal

import (
	"testing"
	"time"
)

// The order's Call of pay timed out, and the order gives it back with a call that is not over.
// Pay charged after that call began. While the call may still see the charge nobody knows, and
// the word says so; once the order stopped, nothing of the refund is to come.
func TestARefundAtWorkMaySeeALaterCharge(t *testing.T) {
	for name, c := range map[string]struct {
		order  RunStatus
		refund Status
		want   Undone
	}{
		"it runs":                    {RunRunning, StatusRunning, UndoneUnknown},
		"it waits for its next try":  {RunWaiting, StatusRetry, UndoneUnknown},
		"cut off, the order stopped": {RunFailed, StatusRunning, ""},
	} {
		call := rec(1, "pay#0", StatusFailed, begun(10), func(r *Record) { r.Kind, r.Ended = KindCall, time.Unix(20, 0) })
		order := view(call, rec(2, "refund#0", c.refund, keyed, undoes("pay#0"), begun(30)))
		order.Status, order.LastPass = c.order, time.Unix(35, 0)
		order.Children = []ChildLink{{Run: "pay", Record: "pay#0", Identity: "i/pay"}}
		pay := View{Run: "pay", Key: "i/pay", Status: RunDone, Instance: "p", Generation: 1, Attempt: 1, LastPass: time.Unix(50, 0),
			Parent:  &Parent{Run: "r", Identity: "i/pay"},
			Records: []Record{rec(1, "charge#0", StatusDone, keyed, begun(40))}}
		word := Undone("none")
		if err := Standings(reader(map[RunID]View{"r": order, "pay": pay}), "r", func(s Standing) error {
			if s.Record.Key == "charge#0" {
				word = s.Word
			}
			return nil
		}); err != nil || word != c.want {
			t.Errorf("%s: the charge is %q, %v, want %q", name, word, err, c.want)
		}
	}
}

// A new child in the place of one that gave something back asks nobody whether that stands, also
// when the newest call of that child lost its link: it is one refund.
func TestReplacingARefundChildAsksAlikeWithoutItsLink(t *testing.T) {
	const identity = "i/back"
	asks := func(before, now string) string {
		call := func(seq int64, n int, link string) Record {
			return rec(seq, "back#0", StatusFailed, attempt(n), undoes(link), func(r *Record) { r.Kind, r.Request = KindCall, identity })
		}
		kids := []ChildLink{{Run: "back", Record: "back#0", Identity: identity}}
		v := view(rec(1, "charge#0", StatusDone, keyed), call(5, 2, now))
		v.Attempt, v.Children = 2, kids
		was := older(1, rec(1, "charge#0", StatusDone, keyed), call(2, 1, before))
		was.Children = kids
		v.Past = []Stretch{was}
		back := View{Run: "back", Key: identity, Status: RunFailed, Instance: "b", Generation: 1, Attempt: 2, Parent: &Parent{Run: v.Run, Undoing: true},
			Records: []Record{does("bank#0", "b/bank", keyed, attempt(2))}}
		q, err := childWalk{read: reader(map[RunID]View{v.Run: v, "back": back}), call: "back#0"}.replace(v, identity, "back#0")
		if err != nil {
			t.Fatal(err)
		}
		out := ""
		for _, a := range q.asks {
			out += a.what + "\n"
		}
		return out
	}
	if asks("", "") == "" {
		t.Fatal("setting: nothing is asked of a child that no call names as a refund")
	}
	for name, now := range map[string]string{"with its link": "charge#0", "without": ""} {
		if got := asks("charge#0", now); got != "" {
			t.Errorf("%s it asks %q, want nothing", name, got)
		}
	}
}
