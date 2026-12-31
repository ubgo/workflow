package sqltest

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A flow, source or call key (a signal's name is in it) that a caller made
// too long, or not UTF-8 text, never keeps the run out: it lands cut and
// clean, two long ones stay apart, and a query for the original finds it.
func TestCallerNamesAreFitted(t *testing.T) {
	long := strings.Repeat("é", sqlrecorder.KeyLimit)
	eachRig(t, func(t *testing.T, s rig) {
		ctx := context.Background()
		for i, name := range []string{long, long + "2", "nul\x00", "bad\xff", strings.Repeat("x", sqlrecorder.KeyLimit+1)} {
			id := workflow.RunID("r" + str(int64(i)))
			for range 2 { // a second write lands on the same rows
				if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: id, Flow: name, Source: name, Status: workflow.StatusDone, At: at, Ended: at}}); err != nil {
					t.Fatal(err)
				}
				if err := s.PutCalls(ctx, id, []recorder.Call{{Instance: "i", Attempt: 1, Key: name, Action: name, At: at},
					{Instance: "i", Attempt: 1, Key: name + "#1", At: at}}); err != nil {
					t.Fatal(err)
				}
			}
			p, err := s.Runs(ctx, recorder.Query{Flow: name, Source: name})
			if err != nil || len(p.Runs) != 1 || p.Runs[0].ID != id {
				t.Fatalf("name %d: found %d runs, %v", i, len(p.Runs), err)
			}
			r, err := s.Run(ctx, id)
			if err != nil || len(r.Calls) != 2 {
				t.Fatalf("name %d: %d calls, %v", i, len(r.Calls), err)
			}
			for _, v := range []string{r.Source, r.Flow, r.Calls[0].Key} {
				if len(v) > sqlrecorder.KeyLimit || !utf8.ValidString(v) || strings.Contains(v, "\x00") {
					t.Fatalf("name %d kept as %q", i, v)
				}
			}
		}
		// a retention that names the flow still finds it, and only it
		ret := dropAfterHour
		ret.PerFlow = map[string]recorder.Rule{long: {}}
		if res, err := s.Prune(ctx, pruneAt, ret); err != nil || res.Deleted != 4 {
			t.Fatalf("prune %+v %v", res, err)
		}
		if _, err := s.Run(ctx, "r0"); err != nil {
			t.Fatalf("the flow's own rule did not keep it: %v", err)
		}
	})
}
