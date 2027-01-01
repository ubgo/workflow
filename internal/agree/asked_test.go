package agree

import (
	"slices"
	"testing"

	"github.com/ubgo/workflow/journal"
)

// Each thing that the question of a reset names is read, with its own words.
func TestAllThatAQuestionNamesIsRead(t *testing.T) {
	const back = ", and it may have been given back"
	one, two := "child pay#0 (r1) made g2/charge#0 in attempt 2", "child post#0/ab12#0 (r2) made ship#1 in attempt 1"
	body := "the body of child job#0 (r3) ran in attempt 1 and saved no call"
	got := askedIn(journal.ErrMisuse.Error() + ": " + one + back + ", and " + two + ", and " + body +
		", which stands or may, and nothing says it was given back: check the provider")
	want := []asked{{"r1", "g2/charge#0", "2", one + back}, {"r2", "ship#1", "1", two}, {"r3", "", "1", body}}
	if !slices.Equal(got, want) {
		t.Errorf("read %q, want %q", got, want)
	}
	if got := askedIn("workflow: misuse: child pay#0 (r1) may still act"); got != nil {
		t.Errorf("nothing that stands is asked about, and %q was read", got)
	}
}
