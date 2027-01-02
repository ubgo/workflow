package journal

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// A run's page keeps its newest lines, each under the number that it had from the start.
// A copy of the run that was made before stays as it was.
func TestTheRunPageIsBounded(t *testing.T) {
	st := &RunState{}
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	const over = 5
	for i := range maxPage {
		st.note(now, fmt.Sprintf("line %d", i))
	}
	before := st.Page
	for i := range over {
		st.note(now, fmt.Sprintf("line %d", maxPage+i))
	}
	if len(st.Page) != maxPage {
		t.Fatalf("%d lines, want %d", len(st.Page), maxPage)
	}
	for i, r := range st.Page {
		n := over + i
		if r.Key != fmt.Sprintf("~page#%d", n) || r.Seq != int64(n+1) || !strings.Contains(string(r.Output), fmt.Sprintf(`"line %d"`, n)) {
			t.Fatalf("line %d is %s, number %d: %s", i, r.Key, r.Seq, r.Output)
		}
	}
	if len(before) != maxPage || before[0].Key != "~page#0" || before[maxPage-1].Key != fmt.Sprintf("~page#%d", maxPage-1) {
		t.Errorf("the older copy changed: %s to %s", before[0].Key, before[len(before)-1].Key)
	}
}
