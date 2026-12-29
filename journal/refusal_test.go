package journal

import (
	"strings"
	"testing"
)

// A refusal's requests are followed word for word, so none of them may name what
// the reset would refuse: a call that becomes a new child has nothing to keep.
func TestRefusalOffersOnlyWhatIsAccepted(t *testing.T) {
	left := question{kind: askLeft, what: "child pay#0 made card#0", next: "pay#0"}
	undone := question{kind: askUndone, what: "nobody knows whether void#0 undid it", next: "pay#0", keep: "pay#0/g2/charge#0"}
	other := question{kind: askUndone, what: "nobody knows whether back#0 undid it", next: "gift#0", keep: "gift#0"}
	for _, tt := range []struct {
		name string
		asks []question
		made string
		kept string // empty: there is no second request
	}{
		{"left", []question{left}, `NextKey("pay#0")`, ""},
		{"undone", []question{undone}, `NextKey("pay#0")`, `KeepCompensated("pay#0/g2/charge#0")`},
		{"both of one call", []question{undone, left}, `NextKey("pay#0")`, ""},
		{"of two calls", []question{undone, left, other}, `NextKey("pay#0", "gift#0")`, `NextKey("pay#0") and KeepCompensated("gift#0")`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := (&ResetPlan{From: "pay#0", asks: tt.asks}).refusal()
			first, second, _ := strings.Cut(err.Error(), ", or with ")
			if !strings.Contains(first, "reset from pay#0 with "+tt.made+", which") && !strings.Contains(first, "reset from pay#0 with "+tt.made+" when") {
				t.Errorf("first request: %v", err)
			}
			if second = strings.TrimSuffix(second, " when it was not"); second != tt.kept {
				t.Errorf("second request %q, want %q", second, tt.kept)
			}
		})
	}
}

// A person who said that something in a child stands, and is now told to make a
// new child, gets a request without that name: the new child has nothing to keep.
func TestRefusalDropsWhatTheNewChildCannotKeep(t *testing.T) {
	p := &ResetPlan{From: "pay#0", used: map[int]bool{0: true, 1: true, 2: true}, asks: []question{{kind: askLeft, what: "child pay#0 made card#0", next: "pay#0"}},
		req: ResetRequest{NextKey: []string{"gift#0"}, KeepCompensated: []string{"pay#0/charge#0", "pay#0", "payback#0", "answers nothing#0"}}}
	if err := p.refusal(); !strings.Contains(err.Error(), `with NextKey("gift#0", "pay#0") and KeepCompensated("payback#0"), which`) {
		t.Error(err)
	}
}

// A write gives a request one new key, however many of its rules ask for it.
func TestARaiseCountsOnce(t *testing.T) {
	st := &RunState{}
	raise(st, []string{"b", "a", "b"})
	if st.Declines["a"] != 1 || st.Declines["b"] != 1 {
		t.Errorf("%v", st.Declines)
	}
}
