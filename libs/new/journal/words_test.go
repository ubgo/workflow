package journal

import "testing"

// Tries under one key with one action are one effect, and each reader of what a run left asks
// one of them: so all have to have the same word, and it is the doubt where there is any.
func TestTheTriesOfOneEffectHaveOneWord(t *testing.T) {
	const none = Undone("")
	for name, c := range map[string]struct {
		newest, older, want Undone
	}{
		"no compensation":              {none, none, none},
		"both given back":              {UndoneDone, UndoneDone, UndoneDone},
		"the older is in doubt":        {UndoneDone, UndoneUnknown, UndoneUnknown},
		"the newest is in doubt":       {UndoneUnknown, UndoneDone, UndoneUnknown},
		"in doubt or not covered":      {none, UndoneUnknown, UndoneUnknown},
		"the refund came after both":   {UndoneDone, none, UndoneDone},
		"asked again after the refund": {none, UndoneDone, UndoneUnknown},
	} {
		said := map[string]Undone{"newest": c.newest, "older": c.older, "other": UndoneDone, "body": UndoneUnknown}
		claim := func(s Stand) compensationClaim {
			w := said[s.sent]
			return compensationClaim{made: w != "", uncertain: w == UndoneUnknown, by: compensatingCall{path: s.sent}}
		}
		call := Record{Key: "charge#0"}
		got := withWords([]Stand{
			{sent: "newest", effect: "7", Record: call}, {sent: "body", effect: "7"},
			{sent: "older", effect: "7", Record: call}, {sent: "other", effect: "8", Record: call},
		}, claim)
		if a, b := got[0].word, got[2].word; a != b || a.state != c.want {
			t.Errorf("%s: the newest has %+v and the older %+v, want %q in both", name, a, b, c.want)
		}
		if c.want != "" && said[got[0].word.by.path] == "" {
			t.Errorf("%s: %q says so, and it gave nothing back", name, got[0].word.by.path)
		}
		if got[1].word.state != UndoneUnknown || got[3].word.state != UndoneDone {
			t.Errorf("%s: another key has %+v and a body %+v, want each its own", name, got[3].word, got[1].word)
		}
	}
}
