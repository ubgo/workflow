package sentry_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sentry"
)

// pocketing returns a call error it built itself, with the card in its code.
var pocketing = workflow.Define("pocketing", func(ctx workflow.Ctx, in card) (string, error) {
	return "", &workflow.CallError{Call: "charge#0", Message: "declined", Code: "pay/" + in.Number}
})

// TestUnknownSavedCode: a saved code the table does not know is dropped, so
// a code built from the input is never sent; known ones, built-in or
// registered, are kept, on both forms alike.
func TestUnknownSavedCode(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("cards/stolen", errStolen)
	live, rebuilt, _ := bothForms(t, pocketing, codes)
	if live.Tags[sentry.TagCode] != "" || rebuilt.Tags[sentry.TagCode] != "" {
		t.Errorf("code live %q rebuilt %q, want none", live.Tags[sentry.TagCode], rebuilt.Tags[sentry.TagCode])
	}
	rep, tr := started(t, sentry.WithErrors(codes))
	for run, code := range map[string]string{"a": "pay/" + secret + "+permanent", "b": "cards/stolen+" + secret, "c": "abandoned"} {
		rep.Observer()(workflow.Observed{Run: workflow.RunID(run), Flow: "f", Status: workflow.StatusFailed, Err: savedCoded{code: code}})
	}
	rep.Observer()(workflow.Observed{Run: "d", Flow: "f", Status: workflow.StatusFailed, Err: &workflow.CallError{Call: "pay#0", Code: "pay/" + secret}})
	ev := byRun(flushed(t, rep, tr))
	for run, want := range map[string]string{"a": "permanent", "b": "cards/stolen", "c": "abandoned", "d": ""} {
		if got := ev[run].Tags[sentry.TagCode]; got != want {
			t.Errorf("%s: code %q, want %q", run, got, want)
		}
		b, _ := json.Marshal(ev[run])
		if strings.Contains(string(b), secret) {
			t.Errorf("%s: the event carries the code's input: %s", run, b)
		}
	}
	for _, e := range []any{live, rebuilt} {
		b, _ := json.Marshal(e)
		if strings.Contains(string(b), secret) {
			t.Errorf("the event carries the card: %s", b)
		}
	}
}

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

// counting counts the Is calls the table's lookup makes on it.
type counting struct{ n *atomic.Int64 }

func (c counting) Error() string { return "counting" }
func (c counting) Is(error) bool { c.n.Add(1); return false }

// TestSharedLookupOnce: the table asks each distinct error once, so a chain
// that shares one error down 32 levels of Join(e, e), 2^32 paths, is not
// walked once per path.
func TestSharedLookupOnce(t *testing.T) {
	n := &atomic.Int64{}
	var e error = &counting{n: n}
	for range 32 {
		e = errors.Join(e, e)
	}
	rep, tr := started(t, sentry.WithErrors(workflow.NewErrorCodes().MustRegister("cards/stolen", errStolen)))
	done := make(chan struct{})
	go func() {
		defer close(done)
		rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: e})
		_ = rep.Flush(context.Background())
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the lookup walks every path")
	}
	flushed(t, rep, tr)
	if got := n.Load(); got > 100 {
		t.Errorf("Is asked %d times", got)
	}
}

// boxed is a comparable error type that may hold an uncomparable value.
type boxed struct{ v any }

func (boxed) Error() string { return "boxed" }

// TestUncomparableValue: an error of a comparable type holding an
// uncomparable value is read with no panic, so the chain keeps its key and
// codes, even with such a value registered as a sentinel.
func TestUncomparableValue(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("cards/boxed", boxed{v: []int{2}})
	err := errors.Join(boxed{v: []int{1}}, &workflow.CallError{Call: "pay#1", Code: "permanent"}, boxed{v: map[string]int{}})
	rep, tr := started(t, sentry.WithErrors(codes))
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: err})
	e := flushed(t, rep, tr)[0]
	if e.Tags[sentry.TagCall] != "pay" || e.Tags[sentry.TagCode] != "permanent" {
		t.Errorf("call %q code %q", e.Tags[sentry.TagCall], e.Tags[sentry.TagCode])
	}
}
