package lives

import (
	"regexp"
	"strings"
	"testing"

	"github.com/ubgo/workflow/journal"
)

var firstOffer = regexp.MustCompile(`reset (?:run \S+ )?from (\S+) with (?:NextKey\(([^)]*)\))?(?: and )?(KeepDone)?(?: and )?(DropSignals)?`)

// wayOn is the first whole request a refusal writes out, for an operator who does
// what it says and thinks no further.
func wayOn(t testing.TB, refusal error) journal.ResetRequest {
	t.Helper()
	m := firstOffer.FindStringSubmatch(refusal.Error())
	if m == nil {
		t.Fatalf("a refusal with no way on: %v", refusal)
	}
	names := func(list string) (out []string) {
		for _, q := range strings.Split(list, ", ") {
			if q != "" {
				out = append(out, strings.Trim(q, `"`))
			}
		}
		return out
	}
	return journal.ResetRequest{From: m[1], NextKey: names(m[2]), KeepDone: m[3] != "", DropSignals: m[4] != ""}
}
