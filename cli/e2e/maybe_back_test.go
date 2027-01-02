package e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/cli"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// past is one thing that may have happened to a payment before somebody reads about it.
type past struct {
	place  string // who paid: the order, or a child of it
	refund string // what came of the refund that the flow linked to the payment
	undone string // what came of undo.Run
	later  string // what happened to the run beside the undo
	last   bool   // the undo came after that, not before it
}

func (p past) String() string {
	when := "then"
	if p.last {
		when = "after"
	}
	return fmt.Sprintf("paid by %s, refund %s, undo %s, %s %s", p.place, p.refund, p.undone, when, p.later)
}

// Each of these is a column: no text may leave it out.
var (
	places = []string{"the order", "a child that failed", "a child that is done", "an item that failed",
		"a child of an older generation", "a done child of an older generation"}
	refunds = []string{"none", "done", "refused", "in doubt", "twice perhaps", "by the order", "by the order in doubt"}
	undos   = []string{"none", "done", "refused", "in doubt", "cancelled"}
	laters  = []string{"nothing", "asked again", "a new key", "another generation", "a cancel", "the child alone", "a prune"}
)

// till takes payments and gives them back, and knows what it did and what it told.
type till struct {
	refund, undo string // what comes of the next request to give back
	sure, maybe  map[string]bool
	paid         map[string]bool
	asked        int
}

type pays struct{ *till }

func (pays) Name() string  { return "charge" }
func (pays) Keyed() bool   { return true }
func (pays) CanUndo() bool { return true }
func (p pays) Run(ctx context.Context, _ string) (string, error) {
	key, _ := workflow.CallKey(ctx)
	p.paid[key] = true
	return key, nil
}
func (p pays) Undo(ctx context.Context, _, key string) error {
	_, _ = workflow.CallKey(ctx)
	return p.back(key, p.undo)
}

type givesBack struct{ *till }

func (givesBack) Name() string  { return "refund" }
func (g givesBack) Keyed() bool { return g.refund != "twice perhaps" }
func (g givesBack) Run(ctx context.Context, key string) (string, error) {
	_, _ = workflow.CallKey(ctx)
	return "back", g.back(key, g.refund)
}

func (t *till) back(key, answer string) error {
	t.asked++
	switch {
	case strings.HasPrefix(answer, "refused"):
		return workflow.Permanent(errors.New("the bank says no"))
	case strings.HasSuffix(answer, "in doubt"), answer == "cancelled", answer == "twice perhaps" && t.asked == 1:
		t.maybe[key] = true
		return errors.New("no answer")
	}
	t.sure[key] = true
	return nil
}

// month lets the second generation of an order go on, which a prune has to meet while it waits.
var month = workflow.NewSignal[string]("month")

// isLate waits for the prune, when there is one.
func (p past) isLate(ctx workflow.Ctx) error {
	if p.later != "a prune" {
		return nil
	}
	_, err := workflow.Wait(ctx, "month", month)
	return err
}

// flows are the order and its child as this past needs them.
func (p past) flows(t *till) (order, pay workflow.Flow[string, string]) {
	giveBack := func(ctx workflow.Ctx, key string) error {
		c, ok := workflow.LastCall(ctx)
		if !ok {
			return errors.New("no last call")
		}
		tries := 1
		if p.refund == "twice perhaps" {
			tries = 2
		}
		_, err := workflow.Do(workflow.Compensating(ctx, c), "refund", givesBack{t}, key,
			workflow.Retry(workflow.RetryPolicy{Attempts: tries, Initial: time.Millisecond}))
		return err
	}
	byOrder := strings.HasPrefix(p.refund, "by the order")
	payer := func(name string, fails bool) workflow.Flow[string, string] {
		return workflow.Define(name, func(ctx workflow.Ctx, in string) (string, error) {
			if in == "second" {
				return "", errors.Join(p.isLate(ctx), errors.New("no courier this month"))
			}
			key, err := workflow.Do(ctx, "charge", pays{t}, in)
			if err != nil {
				return "", err
			}
			if p.refund != "none" && !byOrder {
				_ = giveBack(ctx, key)
			}
			if p.later == "another generation" || p.later == "a prune" && p.place == "the order" {
				return "", workflow.Ref[string, string](name).ContinueAsNew(ctx, "second")
			}
			if fails {
				return "", errors.New("no courier")
			}
			return key, nil
		}, workflow.Accepts(month))
	}
	if p.place == "the order" {
		return payer("order", true), payer("pay", true)
	}
	pay = payer("pay", !strings.Contains(p.place, "done"))
	return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if strings.HasSuffix(p.place, "older generation") { // the order does not wait for what becomes of it
			if in == "second" {
				_, err := workflow.Run(ctx, "look", func(context.Context) (int, error) { return 1, nil }, workflow.ReadOnly())
				return "", errors.Join(err, p.isLate(ctx), errors.New("no van this month"))
			}
			_, _ = workflow.Call(ctx, "pay", pay, in, workflow.Detach())
			return "", workflow.Ref[string, string]("order").ContinueAsNew(ctx, "second")
		}
		if p.place == "an item that failed" {
			g, err := workflow.Spawn(ctx, "pay", pay, []string{in})
			if err != nil {
				return "", err
			}
			_, err = workflow.Wait(ctx, "paid", g.Done())
			return "", errors.Join(err, errors.New("no van"))
		}
		var opts []workflow.ChildOption
		if p.place == "a child that is done" {
			opts = append(opts, workflow.Detach()) // so that a prune takes it before the order
		}
		key, err := workflow.Call(ctx, "pay", pay, in, opts...)
		if err != nil {
			return "", err
		}
		if byOrder {
			_ = giveBack(ctx, key)
		}
		return "", errors.New("no van")
	}, workflow.Accepts(month)), pay
}

// office is where a person reads about the order with the id.
type office struct {
	id    workflow.RunID
	be    *memory.Backend
	eng   *engine.Engine
	till  *till
	order workflow.Flow[string, string]
	pay   workflow.Flow[string, string]
	acts  []undo.Action
}

// errNone: this past cannot be, since the library refuses a step of it, or nothing comes of one.
var errNone = errors.New("no such past")

// play makes the past of the order with the id.
func (p past) play(ctx context.Context, be *memory.Backend, id workflow.RunID) (*office, error) {
	o := &office{id: id, be: be, till: &till{refund: p.refund, undo: p.undone, sure: map[string]bool{}, maybe: map[string]bool{}, paid: map[string]bool{}}}
	o.eng = engine.New(o.be)
	o.order, o.pay = p.flows(o.till)
	act, ok := undo.Undoable[string, string](pays{o.till})
	if !ok {
		return nil, errors.New("the charge has no undo")
	}
	o.acts = []undo.Action{act}
	if err := o.run(ctx, o.order, o.id); err == nil {
		return nil, errors.New("the order did not fail")
	}
	if p.later == "a prune" {
		if err := o.prune(ctx); err != nil {
			return nil, err
		}
	}
	steps := []func(context.Context, past) error{o.undo, o.later}
	if p.last {
		slices.Reverse(steps)
	}
	for _, step := range steps {
		if err := step(ctx, p); err != nil {
			return nil, err
		}
	}
	return o, nil
}

func (o *office) run(ctx context.Context, fl workflow.Flow[string, string], id workflow.RunID, more ...workflow.InlineOption) error {
	_, err := workflow.RunInline(ctx, fl, "first", append(more, workflow.Store(o.be.Inline()), workflow.RunIDOf(id))...)
	return err
}

func (o *office) undo(ctx context.Context, p past) error {
	if p.undone == "none" {
		return nil
	}
	before := o.till.asked
	_, err := undo.Run(ctx, o.be.Inline(), o.id, o.acts)
	if o.till.asked == before {
		return fmt.Errorf("%w: undo asked for nothing: %w", errNone, err)
	}
	if p.undone != "cancelled" {
		return nil
	}
	plan, err := undo.Plan(ctx, o.be.Inline(), o.id, o.acts)
	if err != nil {
		return err
	}
	for _, e := range plan.Effects {
		if e.Began {
			if err := o.eng.Cancel(ctx, e.Undo); err != nil {
				return err
			}
		}
	}
	return nil
}

func (o *office) later(ctx context.Context, p past) error {
	from := "pay#0"
	if p.place == "the order" {
		from = "charge#0"
	}
	attempt := func(id workflow.RunID) int {
		v, err := o.be.Inline().View(ctx, id)
		if err != nil {
			return -1
		}
		return v.Attempt
	}
	reset := func(fl workflow.Flow[string, string], id workflow.RunID, opts ...workflow.InlineOption) error {
		was := attempt(id)
		if err := o.run(ctx, fl, id, opts...); attempt(id) != was+1 {
			return fmt.Errorf("%w: %w", errNone, err)
		}
		return nil
	}
	switch p.later {
	case "asked again":
		return reset(o.order, o.id, workflow.ResetFrom(from))
	case "a new key":
		if p.place == "an item that failed" {
			return errNone // the items of a Spawn take new keys by their own names
		}
		return reset(o.order, o.id, workflow.ResetFrom(from), workflow.NextKey(from))
	case "a cancel":
		return o.eng.Cancel(ctx, workflow.RunRef{Flow: "order", ID: o.id})
	case "the child alone":
		kid, err := o.child(ctx)
		if err != nil {
			return err
		}
		return reset(o.pay, kid, workflow.ResetFrom("charge#0"))
	}
	return nil
}

// prune deletes the first generation of the order while the second one waits, and lets that go on.
func (o *office) prune(ctx context.Context) error {
	v, err := o.be.Inline().View(ctx, o.id)
	if err != nil {
		return err
	}
	if v.Status != journal.RunWaiting {
		return errNone // it has one generation
	}
	if _, err := o.eng.Prune(ctx, time.Now().Add(time.Hour), 1000); err != nil {
		return err
	}
	if v, err = o.be.Inline().View(ctx, o.id); err != nil {
		return err
	}
	if len(v.Past) != 1 || v.Past[0].Pruned == nil {
		return errNone
	}
	if err := workflow.Send(ctx, o.eng, workflow.RunRef{Flow: "order", ID: o.id}, month, "june"); err != nil {
		return err
	}
	if err := o.run(ctx, o.order, o.id); err == nil {
		return errors.New("the order did not fail after the prune")
	}
	return nil
}

func (o *office) child(ctx context.Context) (workflow.RunID, error) {
	v, err := o.be.Inline().View(ctx, o.id)
	if err != nil {
		return "", err
	}
	links := slices.Clone(v.Children)
	for _, s := range slices.Backward(v.Past) {
		links = append(links, s.Children...)
	}
	if len(links) == 0 {
		return "", errNone
	}
	return links[0].Run, nil
}

// text is what one reader tells of one run.
type text struct{ who, says string }

var hashes = regexp.MustCompile(`\border-\d+\b|\b[0-9a-f]{8,}\b|\d{4}-\d\d-\d\dT?[ \d:.]*Z?`)

// texts are all that a person can read about the order and its child.
func (o *office) texts(ctx context.Context, url string) (out []text, err error) {
	command := func(args ...string) string {
		var b bytes.Buffer
		env := map[string]string{cli.EnvURL: url, cli.EnvToken: token}
		cli.Run(ctx, args, cli.Options{Stdout: &b, Stderr: &b, Getenv: func(k string) string { return env[k] }})
		return b.String()
	}
	runs := []workflow.RunID{o.id}
	if kid, err := o.child(ctx); err == nil {
		runs = append(runs, kid)
	}
	for i, id := range runs {
		v, err := o.be.Inline().View(ctx, id)
		if errors.Is(err, journal.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		of := []string{"the order", "the child"}[i]
		if v.Err != nil {
			out = append(out, text{"the error of " + of, v.Err.Msg})
		}
		out = append(out, text{"inspect " + of, command("inspect", string(id))},
			text{"the reset points of " + of, command("reset", string(id))},
			text{"a reset from the start of " + of, command("reset", string(id), "--from", journal.FromStart, "--preview")})
		d, err := admin.New(o.eng).Run(ctx, id)
		if err != nil {
			return nil, err
		}
		if d.Advice != nil {
			says := d.Advice.Summary
			for _, s := range d.Advice.Steps {
				says += "\n" + s.Title + ". " + s.Detail
			}
			out = append(out, text{"the advice for " + of, says})
		}
	}
	return out, nil
}

// asks are the words that send a person to money, or say that some stands.
var asks = regexp.MustCompile(`by hand|[Gg]ive (it )?back|still stand|stands|new run|look at the provider|charge#0`)

// names are the words that say that it may be back, or who knows: the error and the pages do
// not read all that came after, so there it is enough to send the reader to undo.Plan. That one
// is held to saysBack.
var names = regexp.MustCompile(`refund#0|undo of|undo\.Plan|undo\.Run|given back|gave (it |something |this one )?back|may be back|undo of it began`)

// saysBack are the words of undo.Plan for a payment that is back, or may be.
var saysBack = regexp.MustCompile(`an undo of (it|this run) began|undo gave this one back already|may have given it back|something was given back in it or below it, or may have been`)

// Money went back, or may have, in each way that there is, and a person reads each text that
// the library has for that order. What may have given the payment back is named, and what is
// surely back is never asked for. Who reads a text that leaves it out pays by hand, and the
// money goes back twice.
func TestEachTextNamesWhatMayHaveGivenThePaymentBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	var eng *engine.Engine
	auth := admin.Auth[string]{
		Identify:  func(*http.Request) (string, error) { return "ops", nil },
		Authorize: func(context.Context, admin.Request[string]) error { return nil },
		Name:      func(p string) string { return p },
	}
	mux := http.NewServeMux()
	mux.Handle("/admin/", http.StripPrefix("/admin", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hd, err := admin.NewHandler(admin.New(eng), auth, admin.WithCursorKey([]byte("e2e cursor key, 32 bytes or more.")))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		hd.ServeHTTP(w, r)
	})))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	said, cells, seen := map[text]bool{}, 0, map[string]bool{}
	be := memory.New() // one for all: to make the tables of one on a server takes longer than a past
	for i, p := range pasts() {
		o, err := p.play(ctx, be, workflow.RunID(fmt.Sprintf("order-%d", i)))
		if errors.Is(err, errNone) {
			continue
		}
		if err != nil {
			t.Errorf("setting, %v: %v", p, err)
			continue
		}
		cells++
		for _, column := range []string{p.place, "refund " + p.refund, "undo " + p.undone, p.later} {
			seen[column] = true
		}
		eng = o.eng
		out, err := o.texts(ctx, srv.URL+"/admin")
		if err != nil {
			t.Errorf("%v: %v", p, err)
			continue
		}
		maybe, sure := o.back()
		for _, s := range out {
			if (maybe || sure) && asks.MatchString(s.says) && !names.MatchString(s.says) {
				t.Errorf("%v: %s does not say that the payment is back, or may be:\n%s", p, s.who, s.says)
			}
			s.says = hashes.ReplaceAllString(s.says, "*")
			if !said[s] {
				said[s] = true
				t.Logf("READ %v: %s:\n%s", p, s.who, s.says)
			}
		}
		for _, acts := range [][]undo.Action{o.acts, nil} {
			o.holdPlan(ctx, t, p, acts, said)
		}
	}
	t.Logf("%d pasts", cells)
	for _, column := range slices.Concat(places, laters) {
		if !seen[column] {
			t.Errorf("no past has %q, so nothing was proven about it", column)
		}
	}
	for _, r := range refunds {
		if !seen["refund "+r] {
			t.Errorf("no past has a refund %q", r)
		}
	}
	for _, u := range undos {
		if !seen["undo "+u] {
			t.Errorf("no past has an undo %q", u)
		}
	}
}

func pasts() (out []past) {
	for _, place := range places {
		for _, refund := range refunds {
			if strings.HasPrefix(refund, "by the order") && place != "a child that is done" {
				continue // the order has no result of a child to give back
			}
			for _, undone := range undos {
				for _, later := range laters {
					out = append(out, past{place, refund, undone, later, false})
					if undone != "none" && later != "nothing" && later != "another generation" && later != "a prune" {
						out = append(out, past{place, refund, undone, later, true})
					}
				}
			}
		}
	}
	return out
}

// back says whether a payment may be back and nobody knows, and whether one is surely back.
func (o *office) back() (maybe, sure bool) {
	for key := range o.till.paid {
		sure = sure || o.till.sure[key]
		maybe = maybe || o.till.maybe[key] && !o.till.sure[key]
	}
	return maybe, sure
}

// holdPlan holds undo.Plan to what the till knows, with the undo action and without it.
func (o *office) holdPlan(ctx context.Context, t *testing.T, p past, acts []undo.Action, said map[text]bool) {
	t.Helper()
	plan, err := undo.Plan(ctx, o.be.Inline(), o.id, acts)
	if err != nil && len(plan.NotCovered) == 0 {
		t.Errorf("%v: no plan: %v", p, err)
		return
	}
	who := fmt.Sprintf("undo.Plan with %d actions", len(acts))
	var open, told []string
	for _, e := range plan.Effects {
		switch {
		case e.Began, e.Stuck != "":
			told = append(told, e.Key+" "+e.Stuck)
		case !e.Undone:
			open = append(open, e.Key)
		}
	}
	for _, n := range plan.NotCovered {
		if strings.HasSuffix(n.Key, "~body") {
			continue // of a generation that paid nothing
		}
		if saysBack.MatchString(n.Why) {
			told = append(told, n.Key+": "+n.Why)
		} else {
			open = append(open, n.Key+": "+n.Why)
		}
	}
	standing := 0
	maybe, _ := o.back()
	for key := range o.till.paid {
		if !o.till.sure[key] && !o.till.maybe[key] {
			standing++
		}
	}
	all := fmt.Sprintf("open %q, told %q, given back %+v", open, told, plan.GivenBack)
	if len(open) > standing {
		t.Errorf("%v: %s shows %d payments as if nobody had given them back, and %d are so: %s", p, who, len(open), standing, all)
	}
	if maybe && len(told) == 0 {
		t.Errorf("%v: %s says of no payment that it may be back: %s", p, who, all)
	}
	// Of a pruned generation nothing says that a refund which is done may have been sent twice.
	if p.refund == "twice perhaps" && p.later != "a prune" && o.till.asked > 1 && !slices.ContainsFunc(plan.GivenBack, func(g undo.GivenBack) bool { return g.Doubt != "" }) && len(told) == 0 {
		t.Errorf("%v: %s does not say that the payment may be back twice: %s", p, who, all)
	}
	s := text{who, hashes.ReplaceAllString(all, "*")}
	if !said[s] {
		said[s] = true
		t.Logf("READ %v: %s:\n%s", p, who, s.says)
	}
}
