package sentry_test

import (
	"context"
	"encoding/json"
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

// TestKindInFingerprint: a run error's kind splits issues, so a flow's own
// timeout and a call's are two; the call's key does not, so two calls, or
// one call at two positions, failing the same way are one.
func TestKindInFingerprint(t *testing.T) {
	rep, tr := started(t)
	for run, call := range map[string]string{"own": "", "pay": "pay#0", "later": "pay#3", "other": "charge-o42#1"} {
		rep.Observer()(workflow.Observed{Run: workflow.RunID(run), Flow: "f", Status: workflow.StatusFailed, Err: errors.New("x"), Call: call, Code: "timeout"})
	}
	ev := byRun(flushed(t, rep, tr))
	fp := func(run string) string { return strings.Join(ev[run].Fingerprint, ",") }
	if fp("own") == fp("pay") {
		t.Errorf("a flow's own timeout and a call's share %s", fp("own"))
	}
	if fp("pay") != fp("later") || fp("pay") != fp("other") {
		t.Errorf("call keys split the issue: %s / %s / %s", fp("pay"), fp("later"), fp("other"))
	}
}

// userKey returns an error of its own that reads as a failed call's, with a
// user's id in a key of the core's form.
var userKey = workflow.Define("userKey", func(ctx workflow.Ctx, in card) (string, error) {
	return "", errors.New("user@tenant42#0: declined")
})

// TestSpoofKeyNoSpace: text the flow wrote in the form of the core's key, with
// a user's id in it, is never sent: a key comes only from a call error the
// core built, never from text, so the run reads as ended by the flow's own
// error.
func TestSpoofKeyNoSpace(t *testing.T) {
	rep, tr := started(t)
	if _, err := workflow.RunInline(context.Background(), userKey, card{Number: secret}, workflow.Observe(rep.Observer())); err == nil {
		t.Fatal("the flow did not fail")
	}
	e := flushed(t, rep, tr)[0]
	b, _ := json.Marshal(e)
	if strings.Contains(string(b), "tenant42") || e.Tags[sentry.TagCall] != "" || lastException(e).Type != sentry.TypeError {
		t.Errorf("the flow's own key is sent: %s", b)
	}
}
