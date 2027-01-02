package journal

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// A run's page keeps its newest lines and no more than twice maxPage, each under the number that it had from the start.
// A copy of the run that was made before stays as it was.
func TestTheRunPageIsBounded(t *testing.T) {
	st := &RunState{}
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	const over = 5
	for i := range 2 * maxPage {
		st.note(now, fmt.Sprintf("line %d", i))
	}
	before := st.Page
	for i := range over {
		st.note(now, fmt.Sprintf("line %d", 2*maxPage+i))
	}
	if want := maxPage + over - 1; len(st.Page) != want { // the first line after a full page cuts it
		t.Fatalf("%d lines, want %d", len(st.Page), want)
	}
	for i, r := range st.Page {
		n := maxPage + 1 + i
		if r.Key != fmt.Sprintf("~page#%d", n) || r.Seq != int64(n+1) || !strings.Contains(string(r.Output), fmt.Sprintf(`"line %d"`, n)) {
			t.Fatalf("line %d is %s, number %d: %s", i, r.Key, r.Seq, r.Output)
		}
	}
	if len(before) != 2*maxPage || before[0].Key != "~page#0" || before[len(before)-1].Key != fmt.Sprintf("~page#%d", 2*maxPage-1) {
		t.Errorf("the older copy changed: %s to %s", before[0].Key, before[len(before)-1].Key)
	}
}
