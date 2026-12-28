package admin

import (
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
)

// runIDsIn finds a run id wherever it stands, after "x_" or inside a word,
// but not inside a longer hex run.
func TestRunIDsIn(t *testing.T) {
	id := "r_" + strings.Repeat("0123456789abcdef", 2)
	for msg, want := range map[string][]workflow.RunID{
		"boom " + id:                   {workflow.RunID(id)},
		"x_" + id:                      {workflow.RunID(id)},
		"run" + id + "_failed":         {workflow.RunID(id)},
		"(" + id + ")," + id:           {workflow.RunID(id), workflow.RunID(id)},
		"r_r_" + id[2:]:                {workflow.RunID(id)},
		id + "0":                       nil,
		"r_" + strings.Repeat("a", 31): nil,
		strings.ToUpper(id):            nil,
	} {
		if got := runIDsIn(msg); !slices.Equal(got, want) {
			t.Errorf("%q: %v, want %v", msg, got, want)
		}
	}
}
