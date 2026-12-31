package sentry_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sentry"
)

// TestFingerprintSkipsDataIDs: two tries of one action whose ids are built
// from data are one issue.
func TestFingerprintSkipsDataIDs(t *testing.T) {
	rep, tr := started(t, sentry.WithTries())
	for _, id := range []string{"fetch-o1", "fetch-o2"} {
		rep.Observer()(workflow.Observed{Run: "r", Flow: "sync", Record: journal.Record{ID: id, Kind: journal.KindRun,
			Status: journal.StatusFailed, Tries: 1, Err: &journal.SavedError{Msg: "timeout", Code: "timeout"}}})
	}
	ev := flushed(t, rep, tr)
	if len(ev) != 2 {
		t.Fatalf("events: %d", len(ev))
	}
	if a, b := strings.Join(ev[0].Fingerprint, ","), strings.Join(ev[1].Fingerprint, ","); a != b {
		t.Errorf("fingerprints differ: %s vs %s", a, b)
	}
}

// TestCodelessTryFingerprint: tries with no code are grouped by flow, kind
// and action, with no Go type of this package in the fingerprint.
func TestCodelessTryFingerprint(t *testing.T) {
	rep, tr := started(t, sentry.WithTries())
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Record: journal.Record{ID: "a", Kind: journal.KindDo, Action: "mail.send",
		Status: journal.StatusRetry, Tries: 1, Err: &journal.SavedError{Msg: "boom"}}})
	ev := flushed(t, rep, tr)
	if got := strings.Join(ev[0].Fingerprint, ","); got != "ubgo-workflow,try,f,do,,mail.send," {
		t.Errorf("fingerprint %s", got)
	}
}

// TestCodelessRunTry: a Run's try has no action, so with no code it is grouped
// by its saved message, without call keys.
func TestCodelessRunTry(t *testing.T) {
	rep, tr := started(t, sentry.WithTries(), sentry.WithErrorText())
	try := func(run, msg string) {
		rep.Observer()(workflow.Observed{Run: workflow.RunID(run), Flow: "f", Record: journal.Record{ID: "x", Kind: journal.KindRun,
			Status: journal.StatusRetry, Tries: 1, Err: &journal.SavedError{Msg: msg}}})
	}
	try("a", "timeout")
	try("b", "disk full")
	try("c", "inner#4: timeout")
	ev := byRun(flushed(t, rep, tr))
	fp := func(run string) string { return strings.Join(ev[run].Fingerprint, ",") }
	if fp("a") == fp("b") {
		t.Errorf("two failures merged: %s", fp("a"))
	}
	if fp("a") != fp("c") {
		t.Errorf("call keys split one failure: %s / %s", fp("a"), fp("c"))
	}
}

var (
	errA = errors.New("a went wrong")
	errB = errors.New("b went wrong")
)

// TestRunFingerprints: with WithErrorText, run failures with no code are
// grouped by their whole first line, as the journal saves it: unrelated ones
// never merge, the same one always does, and a wrap's own text counts.
func TestRunFingerprints(t *testing.T) {
	rep, tr := started(t, sentry.WithErrorText())
	errs := []error{errA, errB, errA, fmt.Errorf("x: %w", errA), errors.Join(errA, errB)}
	for i, err := range errs {
		rep.Observer()(workflow.Observed{Run: workflow.RunID(fmt.Sprint(i)), Flow: "f", Status: workflow.StatusFailed, Err: err})
	}
	ev := flushed(t, rep, tr)
	if len(ev) != len(errs) {
		t.Fatalf("events: %d", len(ev))
	}
	runs := byRun(ev)
	fp := func(i int) string { return strings.Join(runs[fmt.Sprint(i)].Fingerprint, ",") }
	if fp(0) == fp(1) || fp(0) == fp(3) {
		t.Errorf("unrelated failures merged: %s / %s / %s", fp(0), fp(1), fp(3))
	}
	if fp(0) != fp(2) || fp(0) != fp(4) {
		t.Errorf("one failure split: %s / %s / %s", fp(0), fp(2), fp(4))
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

// TestKeysInsideText: with WithErrorText, call keys inside the flow's own
// wrapping are taken out before hashing, so call order never splits an issue.
func TestKeysInsideText(t *testing.T) {
	rep, tr := started(t, sentry.WithErrorText())
	for run, text := range map[string]string{"a": "ctx: pay#0: declined", "b": "ctx: pay#3: charge#1: declined", "c": "ctx: other"} {
		rep.Observer()(workflow.Observed{Run: workflow.RunID(run), Flow: "f", Status: workflow.StatusFailed, Err: errors.New(text)})
	}
	ev := byRun(flushed(t, rep, tr))
	fp := func(run string) string { return strings.Join(ev[run].Fingerprint, ",") }
	if fp("a") != fp("b") || fp("a") == fp("c") {
		t.Errorf("fingerprints %s / %s / %s", fp("a"), fp("b"), fp("c"))
	}
}

// charger declines its try when At reaches Of.
type charger struct{}

type turn struct{ At, Of int }

func (charger) Name() string { return "card.charge" }
func (charger) Run(_ context.Context, t turn) (string, error) {
	if t.At == t.Of {
		return "", errDeclined
	}
	return "ok", nil
}

// failing fails its n-th call of charge, so the failed call's key, and the
// prefix of the saved message, depend on the input.
var failing = workflow.Define("failing", func(ctx workflow.Ctx, n int) (string, error) {
	for i := 1; i <= n; i++ {
		if _, err := workflow.Do(ctx, "charge", charger{}, turn{At: i, Of: n}, workflow.Retry(workflow.RetryPolicy{Attempts: 1})); err != nil {
			return "", err
		}
	}
	return "done", nil
})

// parent calls failing after n-1 calls that succeed, so its failed call's
// key depends on the input too.
var parent = workflow.Define("parent", func(ctx workflow.Ctx, n int) (string, error) {
	for i := 1; i < n; i++ {
		if _, err := workflow.Call(ctx, "pay", failing, 0); err != nil {
			return "", err
		}
	}
	return workflow.Call(ctx, "pay", failing, n)
})

// TestCallKeysOutOfFingerprint: two runs of one parent failing the same way
// through Call, at different call orders, are one issue, also when the
// fingerprint hashes the text (WithErrorText).
func TestCallKeysOutOfFingerprint(t *testing.T) {
	rep, tr := started(t, sentry.WithErrorText())
	for _, n := range []int{1, 3} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := workflow.RunInline(ctx, parent, n, workflow.Observe(rep.Observer()))
		cancel()
		if err == nil {
			t.Fatal("the flow did not fail")
		}
	}
	var runs []string
	for _, e := range flushed(t, rep, tr) {
		if e.Tags[sentry.TagFlow] == "parent" {
			runs = append(runs, strings.Join(e.Fingerprint, ",")+" ("+e.Exception[len(e.Exception)-1].Value+")")
		}
	}
	if len(runs) != 2 {
		t.Fatalf("parent events: %v", runs)
	}
	a, x, _ := strings.Cut(runs[0], " (")
	b, y, _ := strings.Cut(runs[1], " (")
	if x == y || !strings.Contains(x, "declined") {
		t.Fatalf("the two failures do not differ in their call keys: %s / %s", x, y)
	}
	if a != b {
		t.Errorf("one failure, two fingerprints:\n%s\n%s", runs[0], runs[1])
	}
}

// pointing panics with a fresh pointer in its message.
var pointing = workflow.Define("pointing", func(ctx workflow.Ctx, in card) (string, error) {
	panic(fmt.Sprintf("bad state at %p", new(card)))
})

// TestPanicFingerprint: one panic, run twice with two stacks, is one
// issue, and the fingerprint holds a hash, never the panic's text or stack.
// WithErrorText, since without it a panic is known by its type alone.
func TestPanicFingerprint(t *testing.T) {
	for _, fl := range []workflow.Flow[card, string]{panicky, pointing} {
		rep, tr := started(t, sentry.WithErrorText())
		for _, number := range []string{"1", "22"} { // two stacks
			if _, err := workflow.RunInline(context.Background(), fl, card{Number: number}, workflow.Observe(rep.Observer())); err == nil {
				t.Fatal("the flow did not fail")
			}
		}
		ev := flushed(t, rep, tr)
		if len(ev) != 2 {
			t.Fatalf("%s: events: %d, want 2", fl.Name(), len(ev))
		}
		a, b := strings.Join(ev[0].Fingerprint, ","), strings.Join(ev[1].Fingerprint, ",")
		if a != b {
			t.Errorf("%s: one panic, two fingerprints:\n%s\n%s", fl.Name(), a, b)
		}
		if len(a) > 120 || strings.Contains(a, "panic") || strings.Contains(a, "goroutine") {
			t.Errorf("%s: the fingerprint carries text: %s", fl.Name(), a)
		}
	}
}
