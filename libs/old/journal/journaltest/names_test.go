package journaltest

import "testing"

func TestAPlanNamesACallByItsWholeName(t *testing.T) {
	for _, c := range []struct {
		line, words string
		want        bool
	}{
		{"card#0 of attempt 1", "card#0 of attempt 1", true},
		{"child shelf#0: card#0 was done in attempt 1 and refused", "card#0", true},
		{"g2/card#0 of attempt 1", "card#0", true},
		{"other-card#0, then card#0", "card#0", true},
		{"a call with another input leaves it", " leaves ", true},
		{"card#0 of attempt 12", "card#0 of attempt 1", false},
		{"other-card#0 of attempt 1", "card#0", false},
		{"card#01", "card#0", false},
		{"", "card#0", false},
	} {
		if got := holdsName(c.line, c.words); got != c.want {
			t.Errorf("%q in %q: %v, want %v", c.words, c.line, got, c.want)
		}
	}
}
