package journal

import (
	"fmt"
	"testing"
	"time"
)

// BenchmarkChildEnd measures what a child of 5,000 effects tells its parent at its end:
// the store waits for it, inside the write that ends the child.
func BenchmarkChildEnd(b *testing.B) {
	const effects = 5000
	begun := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, bc := range []struct {
		name            string
		undone, attempt int
	}{
		{"nothing given back", 0, 1},
		{"one given back", 1, 1},
		{"half given back", effects / 2, 1},
		{"all made again after a reset", 0, 2},
	} {
		st := &RunState{}
		st.Parent = &Parent{Run: "p"}
		st.Run, st.Status, st.Instance, st.Generation, st.Attempt = "r", RunDone, "i", 1, bc.attempt
		st.Calls = map[string]*Stored{}
		for i := range effects {
			r := does(fmt.Sprintf("charge#%d", i), fmt.Sprintf("i/charge%d", i), keyed)
			if i >= effects-bc.undone {
				r = does(fmt.Sprintf("refund#%d", i), fmt.Sprintf("i/refund%d", i), keyed, undoes(fmt.Sprintf("charge#%d", i-bc.undone)))
				r.Started = begun
			}
			r.Seq, r.Attempt = int64(i+1), bc.attempt
			st.Calls[r.Key] = &Stored{Rev: r.Seq, Record: r}
		}
		if bc.attempt > 1 {
			past := &PastState{Instance: "i", Generation: 1, Attempt: 1, Called: true, Ended: begun}
			for _, r := range st.Calls {
				first := *r
				first.Record.Attempt = 1
				past.Records = append(past.Records, &first)
			}
			st.Past = []*PastState{past}
		}
		b.Run(bc.name, func(b *testing.B) {
			for b.Loop() {
				_ = st.childEnd()
			}
		})
	}
}
