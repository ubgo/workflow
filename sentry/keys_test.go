package sentry_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sentry"
)

// TestCoreTextKeys: the keys the core's own texts name, wherever they stand,
// are taken out before hashing, so the call a reset anchors on, the replay
// stopped at or a change did not reach never splits an issue.
func TestCoreTextKeys(t *testing.T) {
	groups := [][]string{
		{"boom (this error wraps no failed call, so a reset starts from the last one that failed, step#1; wrap a call's error with %w)", "boom (this error wraps no failed call, so a reset starts from the last one that failed, step#3; wrap a call's error with %w)"},
		{"workflow: the replay reached the end of the history at charge#1 (do)", "workflow: the replay reached the end of the history at charge#4 (do)"},
		{"workflow: changed: new call pay#2 waited 1s while no call ran and saved call charge#0 was not reached (bump)", "workflow: changed: new call pay#5 waited 1s while no call ran and saved call charge#3 was not reached (bump)"},
		{"ctx: pay#0: charge#1: declined", "ctx: declined"},
		{"the flow's own (pay#0) and \"charge#2\"", "the flow's own (pay#9) and \"charge#4\""},
	}
	rep, tr := started(t, sentry.WithErrorText())
	n := 0
	for _, g := range groups {
		for _, text := range g {
			rep.Observer()(workflow.Observed{Run: workflow.RunID(rune('a' + n)), Flow: "f", Status: workflow.StatusFailed, Err: errors.New(text)})
			n++
		}
	}
	ev := byRun(flushed(t, rep, tr))
	seen := map[string]int{}
	n = 0
	for i, g := range groups {
		first := ""
		for range g {
			fp := strings.Join(ev[string(rune('a'+n))].Fingerprint, ",")
			n++
			if first == "" {
				first = fp
				if j, ok := seen[fp]; ok {
					t.Errorf("groups %d and %d share a fingerprint", j, i)
				}
				seen[fp] = i
			} else if fp != first {
				t.Errorf("group %d: fingerprints %s / %s", i, first, fp)
			}
		}
	}
}
