package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// CheckOption is an option of Check.
type CheckOption interface{ checkOpt(*checkSettings) }

type checkSettings struct {
	codes   *workflow.ErrorCodes
	answers map[string][]json.RawMessage
	equal   []string
	saveDir string
	inline  []workflow.InlineOption
	bad     error
}

type checkFunc func(*checkSettings)

func (f checkFunc) checkOpt(s *checkSettings) { f(s) }

// Answers sends these values, one at a time, whenever the flow waits for the
// signal. When they are used up the wait runs into its deadline. A value that
// [workflow.Send] refuses, such as a secret, fails the test.
//
// A Select is given one value, for the first of its cases that has one left. So in this test
// the order of the cases says which signal comes first, while a real run takes the one that
// was kept first. A Select that only looks, with an OnTimeout of 0 or less, does not wait,
// and so gets none.
func Answers[T any](sig workflow.Signal[T], values ...T) CheckOption {
	return checkFunc(func(s *checkSettings) {
		for _, v := range values {
			var sent payloadOnly
			if err := workflow.Send(context.Background(), &sent, workflow.RunRef{ID: "check"}, sig, v); err != nil {
				s.bad = fmt.Errorf("the answer to %s: %w", sig.Name(), err)
				return
			}
			s.answers[sig.Name()] = append(s.answers[sig.Name()], json.RawMessage(sent.payload))
		}
	})
}

// payloadOnly is a host that takes one signal and keeps its payload, as Send encoded it.
type payloadOnly struct {
	workflow.Host
	payload []byte
}

// Deliver implements workflow.Host.
func (h *payloadOnly) Deliver(_ context.Context, _ workflow.RunRef, d workflow.Delivery) error {
	h.payload = d.Payload
	return nil
}

// AllowEqual says that calls with these ids are meant to repeat a request with
// an equal input.
func AllowEqual(ids ...string) CheckOption {
	return checkFunc(func(s *checkSettings) { s.equal = append(s.equal, ids...) })
}

// SaveHistory writes the run's history into dir, for the replay gate. Keep the
// histories of a released version in the repository: they are how the gate
// sees a call added after a flow's last wait.
//
// A file is named by the flow, its version, the input the run was started with and the path
// it took: its calls and how each ended. A later generation is named so too, with its number
// and not with its own input, which may hold what differs in each run. What has a file writes none, so a test
// with a fixed input may run again and again, and new code never replaces what
// the released code saved. A run that Check finds a fault in is not saved.
// Delete the file of a version you did not release yet to save it anew.
func SaveHistory(dir string) CheckOption {
	return checkFunc(func(s *checkSettings) { s.saveDir = dir })
}

// With passes options on to workflow.RunInline: a Hook, an Observer. When your
// actions read the time, give both one clock, a clock.Fake, with
// With(workflow.Clock(c)): Check moves it over every sleep. A workflow.Answers given here
// is asked in place of the values of [Answers].
//
// The run and its store are Check's own, so it refuses Store, RunIDOf, DryRun, ResetFrom and
// NextKey. It refuses WithErrors too: give the error codes with [Errors].
func With(opts ...workflow.InlineOption) CheckOption {
	return checkFunc(func(s *checkSettings) {
		for _, o := range opts {
			if no, ok := o.(interface{ NotInCheck() string }); ok {
				s.bad = fmt.Errorf("%w: With of %s", workflow.ErrMisuse, no.NotInCheck())
				return
			}
			s.inline = append(s.inline, o)
		}
	})
}

// replays is how often Check runs the body again over its own history.
const replays = 10

// Check runs a flow to its end in memory, with a clock that jumps over every sleep, and
// returns what it returned. Then it runs the body ten more times over the saved results,
// with nothing allowed to execute and the Go branches forced to run one at a time, first
// to last and last to first. The body of a plain job, which makes no saved call, is not
// run again: its work is in it. It fails the test when
//
//   - a later pass makes other calls, those it makes after a failure to give
//     things back included, or the output depends on the order of the branches;
//   - a call's result, or the input a Do gives its action, is not the same
//     after it was saved and read back: a field outside the JSON is lost. A type
//     with an Equal method decides for itself, such as a time.Time, and so does
//     one that writes its own JSON and has a Cmp, such as a big.Int. Give your
//     own type an Equal when it keeps something inside that nobody needs back;
//   - a call was made from a goroutine the flow did not start, before Check
//     returned;
//   - two calls of an action that sends its CallKey have one id and an equal
//     input, unless AllowEqual names the id: two different items then share
//     an identity, and the item's id belongs in the input;
//   - the flow ended done and cancelled children nobody waited for: a
//     fire-and-forget Spawn needs Detach.
//
// It is a help, not a proof: a decision that changes over days, such as a
// feature flag, does not change within a test.
//
// A panic in a Go branch, or a misuse of the library, stops the branches beside it
// wherever they are. Check may then also say that the run made no call of such a
// branch: repair the panic or the misuse first.
func Check[In, Out any](t TB, fl workflow.Flow[In, Out], in In, opts ...CheckOption) (Out, error) {
	t.Helper()
	counter := &faultCounter{TB: t}
	t = counter
	set := checkSettings{answers: map[string][]json.RawMessage{}}
	for _, o := range opts {
		if o != nil {
			o.checkOpt(&set)
		}
	}
	var zero Out
	if set.bad != nil {
		t.Fatalf("workflowtest: %v", set.bad)
		return zero, set.bad
	}
	var mu sync.Mutex
	var lossy, unknown []string
	var wrong atomic.Bool
	lose := func(field, what string) {
		mu.Lock()
		defer mu.Unlock()
		if field != "" {
			what = "field " + field + " of " + what
		}
		if !slices.Contains(lossy, what) { // an input is decoded on every try
			lossy = append(lossy, what)
		}
	}
	ctx := seal.WithProbe(context.Background(), &seal.Probe{Lossy: func(key, field string, live, saved any) {
		lose(field, fmt.Sprintf("the result of %s changes when it is saved: the call returned %+v, the flow gets %+v", key, live, saved))
	}, LossyInput: func(id, field string, live, decoded any) {
		lose(field, fmt.Sprintf("the input of %s changes when it is saved: the flow gave %+v, the action gets %+v", id, live, decoded))
	}, Unregistered: func(key, target string) {
		mu.Lock()
		defer mu.Unlock()
		s := fmt.Sprintf("the flow asks the failure of %s for %s, which has no error code, so the answer is always no: "+
			"register it, and pass the table with Errors", key, target)
		if !slices.Contains(unknown, s) {
			unknown = append(unknown, s)
		}
	}, Goroutine: func() { wrong.Store(true) }})
	id := workflow.RunID("check")
	store := &generations{InlineStore: journal.NewMemoryJournal(), run: id}
	defer func() { // whichever way Check ends: the run fails with ErrMisuse at most, which a test may not look at
		if wrong.Load() {
			t.Errorf("workflowtest: a saved call was made from a goroutine the flow did not start, or inside another call: " +
				"use workflow.Go and the Ctx it gives, and make no saved call inside a call")
		}
	}()
	run := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf(id), workflow.WithErrors(set.codes), workflow.Answers(set.answer),
		workflow.Clock(clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)))}
	out, err := workflow.RunInline(ctx, fl, in, append(run, set.inline...)...)
	for _, l := range lossy {
		t.Errorf("workflowtest: %s", l)
	}
	for _, u := range unknown {
		t.Logf("workflowtest: %s", u)
	}
	if errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("workflowtest: the flow waits and the test has no answer: %v (use Answers)", err)
		return out, err
	}
	h, verr := store.View(context.Background(), id)
	if verr != nil {
		t.Fatalf("workflowtest: %v", verr)
		return out, err
	}
	if h.Status == journal.RunChanged {
		t.Errorf("workflowtest: the flow does not repeat its own calls: %v", err)
		return out, err
	}
	again := seal.WithProbe(context.Background(), &seal.Probe{Lossy: func(string, string, any, any) {}, LossyInput: func(string, string, any, any) {},
		Unregistered: func(string, string) {}, Goroutine: func() { wrong.Store(true) }})
	all := append(store.ended, h)
	for _, g := range all {
		set.checkGeneration(again, t, fl, g, store)
	}
	if counter.faults == 0 && !wrong.Load() {
		set.save(t, all)
	}
	return out, err
}

// save writes each generation of a run in which Check found no fault, when SaveHistory asks for it.
func (s *checkSettings) save(t TB, generations []History) {
	t.Helper()
	if s.saveDir == "" {
		return
	}
	for _, g := range generations {
		if err := savePath(s.saveDir, g); err != nil {
			t.Errorf("workflowtest: %v", err)
		}
	}
}

// faultCounter is a test that counts what Check reported to it.
type faultCounter struct {
	TB
	faults int
}

func (c *faultCounter) Errorf(format string, args ...any) {
	c.Helper()
	c.faults++
	c.TB.Errorf(format, args...)
}

// checkGeneration replays and reviews one generation of a run, whose children are in store.
func (s *checkSettings) checkGeneration(ctx context.Context, t TB, fl workflow.Definition, h History, store journal.InlineStore) {
	t.Helper()
	for i := range replays {
		order := journal.BranchesForward
		if i%2 == 1 {
			order = journal.BranchesReverse
		}
		var notes []string
		ds := Replay(ctx, []workflow.Definition{fl}, []History{h}, Errors(s.codes), orderOption(order), sameCode{},
			noteOption(func(s string) { notes = append(notes, s) }))
		for _, d := range ds {
			t.Errorf("workflowtest: the flow does not repeat its own calls: %s", d.Reason)
		}
		for _, n := range notes {
			t.Errorf("workflowtest: the flow decides on something outside its calls (the time, a random number, a variable its branches share): %s", n)
		}
		if len(ds)+len(notes) > 0 {
			break
		}
	}
	s.review(ctx, t, h, store)
}

// generations is the store of a Check, which keeps each generation of the run
// as it was when a ContinueAsNew ended it: status continued, and the next
// one's input as its output.
type generations struct {
	journal.InlineStore
	run   journal.RunID
	ended []History
}

func (g *generations) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	if set.Run != g.run || set.Continue == nil {
		return g.InlineStore.Settle(ctx, l, set)
	}
	h, err := g.View(ctx, set.Run)
	if err != nil {
		return nil, err
	}
	changes, err := g.InlineStore.Settle(ctx, l, set)
	if err != nil {
		return nil, err
	}
	after, err := g.View(ctx, set.Run)
	if err != nil {
		return nil, err
	}
	told := int64(0)
	if n := len(h.Page); n > 0 {
		told = h.Page[n-1].Seq
	}
	h.Page = slices.DeleteFunc(after.Page, func(r journal.Record) bool { return r.Seq <= told }) // what its end did
	h.Status, h.Output, h.OutputCodec = journal.RunContinued, set.Continue.Input, set.Continue.Codec
	g.ended = append(g.ended, h)
	return changes, nil
}

type orderOption journal.BranchOrder

func (o orderOption) replayOpt(s *replaySettings) { s.order = journal.BranchOrder(o) }

// sameCode sets replaySettings.sameCode.
type sameCode struct{}

func (sameCode) replayOpt(s *replaySettings) { s.sameCode = true }

func (s *checkSettings) answer(_ context.Context, w workflow.Waiting) ([]byte, error) {
	left := s.answers[w.Signal]
	if len(left) == 0 {
		return nil, workflow.ErrWaiting
	}
	s.answers[w.Signal] = left[1:]
	return left[0], nil
}

// review reads the finished history for mistakes that run fine and cost later.
func (s *checkSettings) review(ctx context.Context, t TB, h History, store journal.InlineStore) {
	t.Helper()
	first := map[string]string{}
	for _, r := range h.Records {
		if r.InputFP != "" && r.Kind == journal.KindDo && !slices.Contains(s.equal, r.ID) {
			who := r.ID + " " + r.InputFP
			prev := first[who]
			switch {
			case prev == "":
				first[who] = r.Key
			case r.Keyed:
				t.Errorf("workflowtest: %s and %s are equal requests: when they are two different items, "+
					"put the item's id in the input; when the repeat is meant, AllowEqual(%q)", prev, r.Key, r.ID)
			default:
				t.Logf("workflowtest: %s and %s are equal requests", prev, r.Key)
			}
		}
		if r.Kind == journal.KindCall && r.InputFP != "" && !slices.Contains(s.equal, r.ID) {
			if who := r.ID + " " + r.InputFP; first[who] != "" {
				t.Logf("workflowtest: %s and %s are equal requests: two children do the same work; AllowEqual(%q) when it is meant", first[who], r.Key, r.ID)
			} else {
				first[who] = r.Key
			}
		}
		if r.Kind == journal.KindSpawn && !slices.Contains(s.equal, r.ID) {
			if n := equalItems(h, r.Key); n > 0 {
				t.Logf("workflowtest: %s has %d item(s) equal to an earlier one: put the item's id in the input, or AllowEqual(%q) when it is meant", r.Key, n, r.ID)
			}
		}
		if r.Kind == journal.KindDo && !r.Keyed && !r.ReadOnly && !r.NoEffect {
			t.Logf("workflowtest: %s (%s) does not say it sends its CallKey (Keyed), only reads (ReadOnly) or has no effect (NoEffect): "+
				"a crash or a reset may repeat its effect", r.Key, r.Action)
		}
		if (r.Kind == journal.KindDo || r.Kind == journal.KindRun) && r.Status == journal.StatusFailed && r.Tries == 1 && !r.Definite {
			t.Logf("workflowtest: %s failed at its only try: Retry gives a call more", r.Key)
		}
		if r.Kind == journal.KindSpawn && (h.Status == journal.RunDone || h.Status == journal.RunContinued) &&
			!r.Detached && !readGroup(h, r) && closedLive(h) && lostChild(ctx, h, r, store) {
			t.Errorf("workflowtest: the flow ended and cancelled the children of %s, whose group it never waited on: add Detach to a fire-and-forget Spawn", r.Key)
		}
	}
}

// equalItems counts the children of a Spawn whose item came before: their
// identity ends in an occurrence above 0.
func equalItems(h History, spawn string) int {
	n := 0
	for _, c := range h.Children {
		if c.Record == spawn && !strings.HasSuffix(c.Identity, "#0") {
			n++
		}
	}
	return n
}

// readGroup reports whether the body waited on a Spawn's group.
func readGroup(h History, spawn journal.Record) bool {
	at := journal.Address{Instance: h.Instance, Attempt: spawn.Attempt, Key: spawn.Key}
	return slices.ContainsFunc(h.Records, func(r journal.Record) bool {
		return (r.Kind == journal.KindWait || r.Kind == journal.KindSelect) && (names(r.Action, at.GroupSignal()) || names(r.Action, at.EndedSignal()))
	})
}

// names reports whether a wait's identity holds a signal, and not only one
// whose number starts the same.
func names(action, signal string) bool {
	for {
		_, after, found := strings.Cut(action, signal)
		if !found || after == "" || after[0] < '0' || after[0] > '9' {
			return found
		}
		action = after
	}
}

// closedLive reports whether the end of the run, or of its generation,
// cancelled a live child.
func closedLive(h History) bool {
	why := journal.LineCancelledWithParent
	if h.Status == journal.RunContinued {
		why = journal.LineCancelledWithGeneration
	}
	return slices.ContainsFunc(h.Page, func(r journal.Record) bool {
		var line journal.EventLine
		return json.Unmarshal(r.Output, &line) == nil && line.Code == why
	})
}

// lostChild reports whether a child of the Spawn was asked to stop. closedLive says that the end
// of the run did that, and not of which Spawn. A child that cannot be read counts as one.
func lostChild(ctx context.Context, h History, spawn journal.Record, store journal.InlineStore) bool {
	return slices.ContainsFunc(h.Children, func(l journal.ChildLink) bool {
		if l.Record != spawn.Key {
			return false
		}
		child, err := store.View(ctx, l.Run)
		return err != nil || child.CancelAsked || child.Status == journal.RunCancelled
	})
}
