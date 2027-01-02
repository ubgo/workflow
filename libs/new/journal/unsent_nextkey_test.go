package journal

import (
	"slices"
	"testing"
)

// Attempt 1 charged under the key of charge#0. In attempt 2 the codec refused the input
// for good, so nothing was sent and the record names no request. The bank shows that the
// first charge was returned: NextKey has to reach the request of attempt 1.
func TestNextKeyOfACallThatTheNewestAttemptDidNotSend(t *testing.T) {
	charged := rec(3, "charge#0", StatusDone, keyed)
	unsent := rec(5, "charge#0", StatusFailed, keyed, definite, attempt(2), func(r *Record) { r.Request, r.InputFP = "", "" })
	v := view(unsent)
	v.Attempt, v.Past = 2, []Stretch{{Instance: "i", Generation: 1, Attempt: 1, Called: true, Records: []Record{charged}}}
	if got := v.Stands(); len(got) != 1 || got[0].Attempt != 1 || !got[0].Done {
		t.Fatalf("setting: the charge of attempt 1 stands, and nothing else: %+v", got)
	}
	p, err := PlanReset(v, ResetRequest{From: "charge#0", NextKey: []string{"charge#0"}}, nil)
	if err != nil {
		t.Fatalf("attempt 1 sent that key: %v", err)
	}
	if !slices.Contains(p.Raises, charged.Request) {
		t.Errorf("it raises %v, want %s", p.Raises, charged.Request)
	}
}
