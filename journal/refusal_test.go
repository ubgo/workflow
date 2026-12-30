package journal

import (
	"errors"
	"strings"
	"testing"
)

// A refusal's one request answers every question it asks, with the names the
// person gave already.
func TestRefusalNamesTheWholeRequest(t *testing.T) {
	left := question{kind: askLeft, what: "child pay#0 made card#0", next: "pay#0"}
	live := question{kind: askLive, what: "child gift#0 waits", next: "gift#0"}
	for name, tt := range map[string]struct {
		asks []question
		want string
	}{
		"left":           {[]question{left}, `once it is given back or accepted, reset from pay#0 with NextKey("box#0", "pay#0") and KeepDoneChildren(), which makes`},
		"live":           {[]question{live}, `or reset from pay#0 with NextKey("box#0", "gift#0") and KeepDoneChildren(), which asks it to stop`},
		"both":           {[]question{left, live}, `once it is given back or accepted, reset from pay#0 with NextKey("box#0", "pay#0", "gift#0") and KeepDoneChildren(), which makes`},
		"twice the same": {[]question{left, left}, `reset from pay#0 with NextKey("box#0", "pay#0") and KeepDoneChildren()`},
	} {
		p := &ResetPlan{From: "pay#0", asks: tt.asks, req: ResetRequest{NextKey: []string{"box#0"}, KeepDone: true}}
		if err := p.refusal(); !errors.Is(err, ErrMisuse) || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v\nwant %s", name, err, tt.want)
		}
	}
	if err := (&ResetPlan{From: "pay#0"}).refusal(); err != nil {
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
