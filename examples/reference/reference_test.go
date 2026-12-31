package reference_test

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/examples/reference"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
	"github.com/ubgo/workflow/workflowtest"
)

const histories = "testdata/histories"

var update = flag.Bool("update", false, "save the histories that are missing in "+histories)

// path is one way through a flow: what goes in, what is answered, and what
// must come out, on every host.
type path struct {
	flow  string
	name  string
	check func(t *testing.T, save ...workflowtest.CheckOption)
	run   func(t *testing.T, open func([]workflow.Definition, ...workflow.ScheduleDef) host)
}

// want is what must come of a path: the output, or the error, and what the
// world outside did, in order.
type want struct {
	out   string
	err   error
	did   []string
	sorts bool          // branches work side by side: any order
	takes time.Duration // on a worker, from its start to its end; 0: not looked at
}

func (w want) verify(t *testing.T, s *reference.Shop, out any, err error) {
	t.Helper()
	if !errors.Is(err, w.err) {
		t.Fatalf("ended with %v, want %v", err, w.err)
	}
	if err == nil && fmt.Sprint(out) != w.out {
		t.Fatalf("returned %v, want %s", out, w.out)
	}
	did := slices.Clone(s.Done)
	if w.sorts {
		slices.Sort(did)
	}
	if !slices.Equal(did, w.did) {
		t.Fatalf("the world did\n\t%s\nwant\n\t%s", strings.Join(did, "\n\t"), strings.Join(w.did, "\n\t"))
	}
}

// walk makes a path. build makes the flow anew for each run, with the flows
// it starts, over a shop of its own.
func walk[In, Out any](name string, build func(s *reference.Shop) (workflow.Flow[In, Out], []workflow.Definition), in In, answers []answer, w want) path {
	fl, _ := build(reference.NewShop())
	return path{fl.Name(), name,
		func(t *testing.T, opts ...workflowtest.CheckOption) {
			s := reference.NewShop()
			fl, _ := build(s)
			for _, a := range answers {
				opts = append(opts, a.check)
			}
			out, err := workflowtest.Check(t, fl, in, append(opts, workflowtest.Errors(reference.Errors))...)
			w.verify(t, s, out, err)
		},
		func(t *testing.T, open func([]workflow.Definition, ...workflow.ScheduleDef) host) {
			s := reference.NewShop()
			fl, others := build(s)
			defs := append([]workflow.Definition{fl}, others...)
			h := open(defs)
			run, err := fl.Start(t.Context(), h.eng, in)
			if err != nil {
				t.Fatal(err)
			}
			h.finish(t, run.Ref(), answers)
			out, err := run.Result(t.Context())
			w.verify(t, s, out, err)
			info, err := run.Info(t.Context())
			if took := info.Ended.Sub(info.Created).Round(time.Minute); err != nil || w.takes > 0 && took != w.takes {
				t.Fatalf("it took %v, want %v; %v", took, w.takes, err)
			}
			h.replays(t, run.Ref(), defs)
		}}
}

// alone is a build of a flow that starts no other.
func alone[In, Out any](fl func(s *reference.Shop) workflow.Flow[In, Out]) func(*reference.Shop) (workflow.Flow[In, Out], []workflow.Definition) {
	return func(s *reference.Shop) (workflow.Flow[In, Out], []workflow.Definition) { return fl(s), nil }
}

// errRefused stands for any error with no code of its own.
var errRefused = errors.New("refused")

func paths() []path {
	var all []path
	add := func(p path) { all = append(all, p) }

	order := reference.Order{ID: "42", Cents: 500}
	add(walk("sent", alone(reference.PlaceOrder), order, nil,
		want{out: "{ch_42_1 label_3}", did: []string{"payments.charge {42 500}", "stock.reserve {42}", "courier.book {42}"}}))
	noCourier := func(s *reference.Shop) workflow.Flow[reference.Order, reference.Receipt] {
		s.Refuse["courier.book"] = workflow.Permanent(reference.ErrNoCourier)
		return reference.PlaceOrder(s)
	}
	add(walk("no courier", alone(noCourier), order, nil,
		want{err: reference.ErrNoCourier, did: []string{"payments.charge {42 500}", "stock.reserve {42}", "stock.release {42}", "payments.refund {42 ch_42_1}"}}))

	report := reference.Report{ID: "7", Manager: "ann", Director: "bo", Cents: 100}
	asked := []string{"budget.hold {7 ann bo 100}", "mail.send {ann approve}"}
	add(walk("approved", alone(reference.Expense), report, answers(reference.Approval, reference.Decision{Approved: true, By: "ann"}),
		want{out: "paid, approved by ann", did: append(slices.Clone(asked), "payroll.reimburse {7 hold-7}")}))
	add(walk("refused", alone(reference.Expense), report, answers(reference.Approval, reference.Decision{By: "ann"}),
		want{out: "rejected by ann", did: append(slices.Clone(asked), "budget.release {7 hold-7}")}))
	add(walk("no answer in 72 hours", alone(reference.Expense), report, nil,
		want{out: "expired", takes: 72 * time.Hour, did: append(slices.Clone(asked), "mail.send {bo approve}", "budget.release {7 hold-7}")}))

	for _, paid := range []bool{true, false} {
		did := []string{"mail.send {a@example.com welcome}"}
		if !paid {
			did = append(did, "mail.send {a@example.com trial-ended}")
		}
		trial := func(s *reference.Shop) workflow.Flow[reference.Signup, bool] {
			return reference.Trial(s, func(context.Context, string) (bool, error) { return paid, nil })
		}
		add(walk(fmt.Sprintf("paid %v", paid), alone(trial), reference.Signup{Email: "a@example.com"}, nil, want{out: fmt.Sprint(!paid), did: did, takes: 30 * 24 * time.Hour}))
	}

	feature := func(*reference.Shop) workflow.Flow[string, string] { return reference.BuildFeature(agent{}) }
	add(walk("two questions", alone(feature), "a button", answers(reference.Reply, "yes", "yes"), want{out: "s1"}))

	ticket := func(s *reference.Shop) workflow.Flow[reference.TicketState, reference.TicketState] {
		return reference.Ticket(s, 3)
	}
	events := func(names ...string) []answer {
		var evs []reference.TicketEvent
		for _, n := range names {
			evs = append(evs, reference.TicketEvent{Name: n, By: "ann"})
		}
		return answers(reference.TicketEvents, evs...)
	}
	add(walk("the customer is silent", alone(ticket), reference.TicketState{ID: "9", State: "open"}, events("assign", "reply", "nonsense", "customer-reply", "reply"),
		want{out: "{9 closed 5}", takes: 7 * 24 * time.Hour, did: []string{
			"tickets.enter {9 0 assigned ann}",
			"tickets.enter {9 1 waiting-customer ann}", "tickets.notify {9 1 we-replied}",
			"tickets.enter {9 2 assigned ann}",
			"tickets.enter {9 3 waiting-customer ann}", "tickets.notify {9 3 we-replied}",
			"tickets.enter {9 4 closed }"}}))
	add(walk("opened again", alone(ticket), reference.TicketState{ID: "9", State: "assigned", Moves: 1}, events("resolve", "customer-reply", "resolve"),
		want{out: "{9 closed 5}", takes: 14 * 24 * time.Hour, did: []string{
			"tickets.enter {9 1 resolved ann}", "tickets.notify {9 1 is-it-solved}",
			"tickets.enter {9 2 assigned ann}",
			"tickets.enter {9 3 resolved ann}", "tickets.notify {9 3 is-it-solved}",
			"tickets.enter {9 4 closed }"}}))

	resize := func(s *reference.Shop) workflow.Flow[reference.Photo, string] {
		flaky := times(1)
		return reference.Resize(func(_ context.Context, p reference.Photo) (string, error) {
			if p.URL == "broken" || p.URL == "flaky" && flaky() {
				return "", errRefused
			}
			return p.URL + ".thumb", nil
		})
	}
	album := func(s *reference.Shop) (workflow.Flow[string, reference.Summary], []workflow.Definition) {
		one := resize(s)
		return reference.ResizeAlbum(one, func(_ context.Context, a string) ([]reference.Photo, error) {
			return []reference.Photo{{Album: a, URL: "one"}, {Album: a, URL: "flaky"}, {Album: a, URL: "broken"}}, nil
		}), []workflow.Definition{one}
	}
	add(walk("one photo", alone(resize), reference.Photo{Album: "summer", URL: "flaky"}, nil, want{out: "flaky.thumb"}))
	add(walk("three photos", album, "summer", nil, want{out: "{2 1 [broken]}"}))

	nightly := func(s *reference.Shop) workflow.Flow[reference.Range, string] { return reference.Nightly(s, time.UTC) }
	add(walk("a day by hand", alone(nightly), reference.Range{Day: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)}, nil,
		want{out: "report-2026-03-01", did: []string{"reports.upload 2026-03-01"}}))

	account := func(*reference.Shop) workflow.Flow[reference.Account, int] {
		down := times(2)
		return reference.SyncAccount(func(_ context.Context, a reference.Account) (int, error) {
			if a.ID == "gone" || a.ID == "slow" && down() {
				return 0, errRefused
			}
			return 10, nil
		})
	}
	night := func(s *reference.Shop) (workflow.Flow[reference.Day, reference.SyncSummary], []workflow.Definition) {
		one := account(s)
		return reference.NightlySync(s, time.UTC, one, func(context.Context) ([]reference.Account, error) {
			return []reference.Account{{ID: "acme"}, {ID: "slow"}, {ID: "gone"}}, nil
		}), []workflow.Definition{one}
	}
	add(walk("one account", alone(account), reference.Account{ID: "slow"}, nil, want{out: "10"}))
	add(walk("three accounts", night, reference.Day{Date: "2026-03-01"}, nil,
		want{out: "{2026-03-01 2 1 [gone]}", did: []string{"reports.summary {2026-03-01 2 1 [gone]}"}}))

	event := reference.Delivery{EventID: "ev-1", Endpoint: "https://example.com/hook", Body: "{}"}
	endpoint := func(said ...reference.Answer) func(*reference.Shop) workflow.Flow[reference.Delivery, int] {
		return func(s *reference.Shop) workflow.Flow[reference.Delivery, int] {
			return reference.Deliver(replies(s, said...))
		}
	}
	add(walk("after an outage", alone(endpoint(reference.Answer{}, reference.Answer{Status: 503}, reference.Answer{Status: 429, RetryAfter: time.Minute}, reference.Answer{Status: 204})), event, nil,
		want{out: "204", did: []string{"POST 0", "POST 503", "POST 429", "POST 204"}}))

	add(walk("two images and a switch", alone(func(s *reference.Shop) workflow.Flow[reference.Release, string] {
		return reference.Deploy(s, new([]string))
	}),
		release, answers(reference.Approval, reference.Decision{Approved: true, By: "ann"}), want{out: "shop-new", did: deployed, sorts: true}))
	add(walk("no", alone(func(s *reference.Shop) workflow.Flow[reference.Release, string] {
		return reference.Deploy(s, new([]string))
	}),
		release, answers(reference.Approval, reference.Decision{By: "ann"}), want{out: "stopped", did: slices.DeleteFunc(slices.Clone(deployed), func(d string) bool {
			return strings.HasPrefix(d, "proxy") || strings.HasPrefix(d, "docker.stop")
		}), sorts: true}))
	return all
}

var (
	release  = reference.Release{App: "shop", Version: "v7"}
	deployed = []string{"docker.build {shop-api v7-3f9a}", "docker.build {shop-web v7-3f9a}", "docker.healthy shop-new",
		"docker.start {shop shop-web:v7-3f9a shop-api:v7-3f9a}", "docker.stop-old shop-new", "git.commit {shop v7}", "proxy.route shop-new"}
)

// times is true n times, and false from then on.
func times(n int) func() bool {
	var mu sync.Mutex
	return func() bool {
		mu.Lock()
		defer mu.Unlock()
		n--
		return n >= 0
	}
}

// replies is an endpoint that says these things one after another; a status 0
// is a broken line. A delivery whose key changes between two tries is an
// error of its own.
func replies(s *reference.Shop, said ...reference.Answer) func(context.Context, reference.Delivery, string) (reference.Answer, error) {
	first := ""
	return func(_ context.Context, _ reference.Delivery, key string) (reference.Answer, error) {
		if first == "" {
			first = key
		}
		if key == "" || key != first {
			return reference.Answer{}, workflow.Permanent(fmt.Errorf("the key was %q and is now %q", first, key))
		}
		a := said[0]
		said = said[1:]
		s.Done = append(s.Done, fmt.Sprintf("POST %d", a.Status))
		if a.Status == 0 {
			return a, errRefused
		}
		return a, nil
	}
}

type agent struct{}

func (agent) Name() string { return "agent" }
func (agent) Keyed() bool  { return true }
func (agent) Run(_ context.Context, p reference.Prompt) (reference.Turn, error) {
	if p.Turn < 2 {
		return reference.Turn{Session: "s1", Question: fmt.Sprintf("question %d?", p.Turn+1)}, nil
	}
	return reference.Turn{Session: "s1"}, nil
}

// TestFlows walks every path under workflowtest.Check, which runs the body ten
// more times over its own history. With -update it saves the histories that
// are missing.
func TestFlows(t *testing.T) {
	var save []workflowtest.CheckOption
	if *update {
		save = append(save, workflowtest.SaveHistory(histories))
	}
	for _, p := range paths() {
		t.Run(p.flow+"/"+p.name, func(t *testing.T) { p.check(t, save...) })
	}
}

// TestFlowsOnAWorker walks the same paths on an engine, on each backend, and
// holds the history the engine saved to the code.
func TestFlowsOnAWorker(t *testing.T) {
	for _, p := range paths() {
		t.Run(p.flow+"/"+p.name, func(t *testing.T) { onHosts(t, p.run) })
	}
}

// flows is every flow of the package, as a worker would register them.
func flows() []workflow.Definition {
	s := reference.NewShop()
	resize, account := reference.Resize(nil), reference.SyncAccount(nil)
	return []workflow.Definition{
		reference.PlaceOrder(s), reference.Expense(s), reference.Trial(s, nil), reference.BuildFeature(agent{}), reference.Ticket(s, 3),
		resize, reference.ResizeAlbum(resize, nil), reference.Nightly(s, time.UTC), account, reference.NightlySync(s, time.UTC, account, nil),
		reference.Deliver(nil), reference.Deploy(s, new([]string)),
	}
}

// TestReplayGate replays the saved histories: a change to the calls of a
// released flow fails here, before the deploy.
func TestReplayGate(t *testing.T) {
	workflowtest.ReplayDir(t, histories, flows(), workflowtest.Errors(reference.Errors))
	saved, err := workflowtest.LoadHistories(histories)
	if err != nil {
		t.Fatal(err)
	}
	for _, fl := range flows() {
		if !slices.ContainsFunc(saved, func(h workflowtest.History) bool { return h.Flow == fl.Name() }) {
			t.Errorf("no saved history of %s", fl.Name())
		}
		if !slices.ContainsFunc(paths(), func(p path) bool { return p.flow == fl.Name() }) {
			t.Errorf("no path walks %s", fl.Name())
		}
	}
}

// Nobody knows whether the courier was booked, so nothing is given back: the parcel may
// be on its way.
func TestNoUndoAfterAnUnknownFailure(t *testing.T) {
	s := reference.NewShop()
	s.Refuse["courier.book"] = errors.New("the connection broke")
	_, err := workflow.RunInline(t.Context(), reference.PlaceOrder(s), reference.Order{ID: "42", Cents: 500}, workflow.Clock(clock.NewFake(time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC))))
	if err == nil || !slices.Equal(s.Done, []string{"payments.charge {42 500}", "stock.reserve {42}"}) {
		t.Fatalf("the shop did %q, and the run says %v; want the charge and the stock kept", s.Done, err)
	}
}

// The courier refuses, the stock service is down for the release: the customer
// must still get the money back.
func TestAFailedReleaseStillRefunds(t *testing.T) {
	s := reference.NewShop()
	s.Refuse["courier.book"] = workflow.Permanent(reference.ErrNoCourier)
	s.Refuse["stock.release"] = errors.New("stock service is down")
	_, err := workflowtest.Check(t, reference.PlaceOrder(s), reference.Order{ID: "42", Cents: 500}, workflowtest.Errors(reference.Errors))
	if !slices.Contains(s.Done, "payments.refund {42 ch_42_1}") {
		t.Fatalf("the shop did %q and never refunded; the run says %v", s.Done, err)
	}
}

// Both nights start by themselves at two in Tokyo, where it is Tuesday while
// it is still Monday in UTC.
func TestTheNightsOnAWorker(t *testing.T) {
	zone := tokyo(t)
	onHosts(t, func(t *testing.T, open func([]workflow.Definition, ...workflow.ScheduleDef) host) {
		s := reference.NewShop()
		report := reference.Nightly(s, zone)
		account := reference.SyncAccount(func(context.Context, reference.Account) (int, error) { return 1, nil })
		sync := reference.NightlySync(s, zone, account, func(context.Context) ([]reference.Account, error) { return []reference.Account{{ID: "acme"}}, nil })
		plans := []workflow.ScheduleDef{reference.NightlySchedule(report, zone), reference.SyncSchedule(sync, zone)}
		h := open([]workflow.Definition{report, account, sync}, plans...)
		workflowtest.Requires(t, h.eng.Features(), report, account, sync, plans[0], plans[1])
		for range 2 {
			if err := h.eng.Idle(t.Context()); err != nil {
				t.Fatal(err)
			}
			h.clk.Advance(5*time.Hour + time.Minute) // to 17:01 in UTC, 02:01 in Tokyo, and past it
		}
		if err := h.eng.Idle(t.Context()); err != nil {
			t.Fatal(err)
		}
		did := slices.Sorted(slices.Values(s.Done))
		if want := []string{"reports.summary {2026-03-03 1 0 []}", "reports.upload 2026-03-02"}; !slices.Equal(did, want) {
			t.Fatalf("the night did %q, want %q", did, want)
		}
	})
}

// crowd counts who is inside at once. The first ones stay until limit of them
// are there, and a moment more, so that one too many would show itself.
type crowd struct {
	limit int
	full  chan struct{}

	mu    sync.Mutex
	now   map[string]int
	most  int
	twice bool // somebody was inside twice at once
}

func newCrowd(limit int) *crowd {
	return &crowd{limit: limit, full: make(chan struct{}), now: map[string]int{}}
}

func (c *crowd) visit(who string) {
	c.mu.Lock()
	c.now[who]++
	total := 0
	for _, n := range c.now {
		total += n
		c.twice = c.twice || n > 1
	}
	if total == c.limit && c.most < c.limit {
		time.AfterFunc(100*time.Millisecond, func() { close(c.full) })
	}
	c.most = max(c.most, total)
	c.mu.Unlock()
	select {
	case <-c.full:
	case <-time.After(30 * time.Second): // fewer than the limit: the test then says how many
	}
	c.mu.Lock()
	c.now[who]--
	c.mu.Unlock()
}

// Forty accounts, each listed twice: twenty are synced at a time, and never one
// account twice at once.
func TestTheSyncKeepsItsLimits(t *testing.T) {
	onHosts(t, func(t *testing.T, open func([]workflow.Definition, ...workflow.ScheduleDef) host) {
		c := newCrowd(20)
		account := reference.SyncAccount(func(_ context.Context, a reference.Account) (int, error) {
			c.visit(a.ID)
			return 1, nil
		})
		night := reference.NightlySync(reference.NewShop(), time.UTC, account, func(context.Context) ([]reference.Account, error) {
			var all []reference.Account
			for i := range 40 {
				a := reference.Account{ID: fmt.Sprint("a", i)}
				all = append(all, a, a)
			}
			return all, nil
		})
		h := open([]workflow.Definition{account, night})
		run, err := night.Start(t.Context(), h.eng, reference.Day{Date: "2026-03-01"})
		if err != nil {
			t.Fatal(err)
		}
		h.finish(t, run.Ref(), nil)
		out, err := run.Result(t.Context())
		if err != nil || out.Synced != 80 || out.Failed != 0 || out.FailedIDs != nil || c.most != 20 || c.twice {
			t.Fatalf("%+v, %v; %d at a time, one account twice at once: %v", out, err, c.most, c.twice)
		}
	})
}

// Ten events for one endpoint go out four at a time.
func TestAnEndpointGetsFourAtATime(t *testing.T) {
	onHosts(t, func(t *testing.T, open func([]workflow.Definition, ...workflow.ScheduleDef) host) {
		c := newCrowd(4)
		fl := reference.Deliver(func(_ context.Context, d reference.Delivery, _ string) (reference.Answer, error) {
			c.visit(d.EventID)
			return reference.Answer{Status: 200}, nil
		})
		h := open([]workflow.Definition{fl})
		var runs []workflow.Handle[int]
		for i := range 10 {
			run, err := reference.StartDelivery(t.Context(), h.eng, fl, reference.Delivery{EventID: fmt.Sprint("ev-", i), Endpoint: "https://example.com/hook?shop=7&v=2"})
			if err != nil {
				t.Fatal(err)
			}
			runs = append(runs, run)
		}
		for _, run := range runs {
			h.finish(t, run.Ref(), nil)
			if out, err := run.Result(t.Context()); err != nil || out != 200 {
				t.Fatal(out, err)
			}
		}
		if c.most != 4 {
			t.Fatalf("%d at a time", c.most)
		}
	})
}

// Four events the endpoint cannot take wait for their next tries: a good one
// that comes after them goes out at once.
func TestABadEventHoldsUpNoOther(t *testing.T) {
	onHosts(t, func(t *testing.T, open func([]workflow.Definition, ...workflow.ScheduleDef) host) {
		fl := reference.Deliver(func(_ context.Context, d reference.Delivery, _ string) (reference.Answer, error) {
			if d.Body == "bad" {
				return reference.Answer{Status: 500}, nil
			}
			return reference.Answer{Status: 200}, nil
		})
		h := open([]workflow.Definition{fl})
		var last workflow.Handle[int]
		for i, body := range []string{"bad", "bad", "bad", "bad", "good"} {
			if err := h.eng.Idle(t.Context()); err != nil {
				t.Fatal(err)
			}
			run, err := reference.StartDelivery(t.Context(), h.eng, fl, reference.Delivery{EventID: fmt.Sprint("ev-", i), Endpoint: "https://example.com/hook", Body: body})
			if err != nil {
				t.Fatal(err)
			}
			last = run
		}
		if err := h.eng.Idle(t.Context()); err != nil {
			t.Fatal(err)
		}
		if info, err := last.Info(t.Context()); err != nil || info.Status != workflow.StatusDone {
			t.Fatalf("the good event is %s, %v", info.Status, err)
		}
	})
}

// A run that gave something back is never reset to where it still has it: the
// goods would go out, or the report be paid, with money that is gone.
func TestWhatWasGivenBackIsNotUsedAgain(t *testing.T) {
	onHosts(t, func(t *testing.T, open func([]workflow.Definition, ...workflow.ScheduleDef) host) {
		s := reference.NewShop()
		s.Refuse["courier.book"] = workflow.Permanent(reference.ErrNoCourier)
		order, expense := reference.PlaceOrder(s), reference.Expense(s)
		h := open([]workflow.Definition{order, expense})
		sold, err := order.Start(t.Context(), h.eng, reference.Order{ID: "42", Cents: 500})
		if err != nil {
			t.Fatal(err)
		}
		h.finish(t, sold.Ref(), nil)
		asked, err := expense.Start(t.Context(), h.eng, reference.Report{ID: "7", Manager: "ann", Director: "bo", Cents: 100})
		if err != nil {
			t.Fatal(err)
		}
		h.finish(t, asked.Ref(), answers(reference.Approval, reference.Decision{By: "ann"}))
		did := len(s.Done)
		for _, c := range []struct {
			ref  workflow.RunRef
			from string
		}{{sold.Ref(), "courier#0"}, {asked.Ref(), "approval#0"}} {
			before, err := h.eng.Info(t.Context(), c.ref)
			if err != nil {
				t.Fatal(err)
			}
			err = h.eng.Reset(t.Context(), c.ref, journal.ResetRequest{From: c.from, DropSignals: true})
			if err == nil || !strings.Contains(err.Error(), "given back") && !strings.Contains(err.Error(), "gave back") {
				t.Errorf("reset of %s from %s: %v, want a refusal that names what was given back", c.ref.Flow, c.from, err)
			}
			after, err := h.eng.Info(t.Context(), c.ref)
			if err != nil || after.Status != before.Status || after.Attempt != before.Attempt {
				t.Errorf("the refused reset moved the run from %+v to %+v, %v", before, after, err)
			}
		}
		if len(s.Done) != did {
			t.Errorf("the refused resets did %q", s.Done[did:])
		}
	})
}

// A report started by hand without a day is refused, and not made for the year
// zero.
func TestANightByHandNeedsItsDay(t *testing.T) {
	s := reference.NewShop()
	_, err := workflowtest.Check(t, reference.Nightly(s, time.UTC), reference.Range{})
	account := reference.SyncAccount(nil)
	_, err2 := workflowtest.Check(t, reference.NightlySync(s, time.UTC, account, nil), reference.Day{})
	for _, err := range []error{err, err2} {
		if err == nil || !strings.Contains(err.Error(), "no day given") {
			t.Error(err)
		}
	}
	if len(s.Done) != 0 {
		t.Errorf("did %q", s.Done)
	}
}

// A no from the endpoint ends the delivery at once, an endpoint that stays
// down ends it after eight tries, and one that stays busy ends it after the
// hundredth time it asked to come back.
func TestADeliveryThatFails(t *testing.T) {
	d := reference.Delivery{EventID: "ev-1", Endpoint: "https://example.com/hook"}
	many := func(n int, a reference.Answer) []reference.Answer { return slices.Repeat([]reference.Answer{a}, n) }
	for name, c := range map[string]struct {
		said  []reference.Answer
		tries int
		says  string
	}{
		"gone":          {many(1, reference.Answer{Status: 410}), 1, "refused the event: 410"},
		"still at it":   {append(many(2, reference.Answer{Status: 409}), reference.Answer{Status: 200}), 3, ""},
		"moved":         {many(8, reference.Answer{Status: 301}), 8, "answered 301"},
		"stays down":    {many(8, reference.Answer{Status: 500}), 8, "answered 500"},
		"busy, no":      {append(many(20, reference.Answer{Status: 429}), reference.Answer{Status: 400}), 21, "refused the event: 400"},
		"busy, taken":   {append(many(100, reference.Answer{Status: 429}), reference.Answer{Status: 200}), 101, ""},
		"busy for ever": {many(101, reference.Answer{Status: 429, RetryAfter: time.Second}), 101, "snoozed 100 times"},
	} {
		t.Run(name, func(t *testing.T) {
			onHosts(t, func(t *testing.T, open func([]workflow.Definition, ...workflow.ScheduleDef) host) {
				s := reference.NewShop()
				fl := reference.Deliver(replies(s, c.said...))
				h := open([]workflow.Definition{fl})
				run, err := reference.StartDelivery(t.Context(), h.eng, fl, d)
				if err != nil {
					t.Fatal(err)
				}
				h.finish(t, run.Ref(), nil)
				_, err = run.Result(t.Context())
				if (err == nil) != (c.says == "") || err != nil && !strings.Contains(err.Error(), c.says) || len(s.Done) != c.tries {
					t.Fatalf("%d tries, then %v; want %d and %q", len(s.Done), err, c.tries, c.says)
				}
			})
		})
	}
}

// An event that is published again a week later is not delivered again.
func TestAnEventIsDeliveredOnce(t *testing.T) {
	d := reference.Delivery{EventID: "ev-1", Endpoint: "https://example.com/hook"}
	onHosts(t, func(t *testing.T, open func([]workflow.Definition, ...workflow.ScheduleDef) host) {
		s := reference.NewShop()
		fl := reference.Deliver(replies(s, reference.Answer{Status: 200}))
		h := open([]workflow.Definition{fl})
		first, err := reference.StartDelivery(t.Context(), h.eng, fl, d)
		if err != nil {
			t.Fatal(err)
		}
		h.finish(t, first.Ref(), nil)
		h.clk.Advance(7 * 24 * time.Hour)
		again, err := reference.StartDelivery(t.Context(), h.eng, fl, d)
		if !errors.Is(err, workflow.ErrExists) || again.Ref() != first.Ref() || len(s.Done) != 1 {
			t.Fatal(err, again.Ref(), first.Ref(), s.Done)
		}
	})
}

// laptop runs a deploy with RunInline and a file store, as a command would.
type laptop struct {
	shop *reference.Shop
	plan []string
	dir  string
}

func (l *laptop) run(ctx context.Context, opts ...workflow.InlineOption) (string, error) {
	opts = append(opts, workflow.Clock(ticking{clock.NewFake(monday)}))
	return workflow.RunInline(ctx, reference.Deploy(l.shop, &l.plan), release, opts...)
}

// ticking is a clock on which every wait is over at once.
type ticking struct{ *clock.Fake }

func (c ticking) NewTimer(d time.Duration) clock.Timer {
	c.Advance(d)
	return c.Fake.NewTimer(0)
}

func says(d string) workflow.InlineOption {
	return workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(d), nil })
}

// The deploy is rehearsed, then run on a laptop's file store, stopped at the
// question, finished by a later process, and taken back.
func TestDeployOnALaptop(t *testing.T) {
	ctx, l := t.Context(), &laptop{shop: reference.NewShop(), dir: t.TempDir()}
	if _, err := l.run(ctx, workflow.DryRun(), says(`{"approved":true}`)); err != nil {
		t.Fatal(err)
	}
	var plan []string
	for _, d := range deployed {
		plan = append(plan, "would "+d)
	}
	slices.Sort(l.plan)
	if !slices.Equal(l.plan, plan) || len(l.shop.Done) != 0 {
		t.Fatalf("rehearsed %q, did %q", l.plan, l.shop.Done)
	}

	store, id := filestore.Dir(l.dir), workflow.RunIDOf("shop-7")
	asked := ""
	if _, err := l.run(ctx, workflow.Store(store), id, workflow.Answers(func(_ context.Context, w workflow.Waiting) ([]byte, error) {
		asked = w.Event
		return nil, workflow.ErrWaiting
	})); !errors.Is(err, workflow.ErrWaiting) || asked != "switch shop to v7?" {
		t.Fatal(err, asked)
	}
	out, err := l.run(ctx, workflow.Store(filestore.Dir(l.dir)), id, says(`{"approved":true}`))
	want{out: "shop-new", did: deployed, sorts: true}.verify(t, l.shop, out, err)

	l.shop.Done = nil
	if _, err := undo.Run(ctx, store, "shop-7", reference.DeployUndo(l.shop)); !errors.Is(err, undo.ErrNotCovered) || len(l.shop.Done) != 0 {
		t.Fatalf("undo took back a deploy that stopped the old version: %v, %q", err, l.shop.Done)
	}
	for range 2 { // the second time finds nothing left to do
		if _, err := undo.Run(ctx, store, "shop-7", reference.DeployUndo(l.shop), undo.Skip("stop-old#0")); err != nil {
			t.Fatal(err)
		}
	}
	if len(l.shop.Done) != 4 || l.shop.Done[0] != "undo proxy.route shop-new" || !strings.HasPrefix(l.shop.Done[1], "undo docker.start") {
		t.Fatalf("undone: %q", l.shop.Done)
	}
}

// A version that does not get healthy never gets traffic, and what was built
// for it can be taken back with nothing to name by hand.
func TestADeployThatIsNotHealthy(t *testing.T) {
	ctx, l := t.Context(), &laptop{shop: reference.NewShop(), dir: t.TempDir()}
	tries := 0
	l.shop.Refuse["docker.healthy"] = errors.New("connection refused")
	store := filestore.Dir(l.dir)
	_, err := l.run(ctx, workflow.Store(store), workflow.RunIDOf("shop-7"), says(`{"approved":true}`),
		workflow.Hook(workflow.Hooks{Before: func(ctx context.Context, c workflow.CallInfo) context.Context {
			if c.Key == "healthy#0" {
				tries++
			}
			return ctx
		}}))
	if err == nil || tries != 10 || slices.ContainsFunc(l.shop.Done, func(d string) bool { return strings.HasPrefix(d, "proxy") || strings.HasPrefix(d, "docker.stop") }) {
		t.Fatalf("%v after %d tries: %q", err, tries, l.shop.Done)
	}
	l.shop.Done = nil
	if _, err := undo.Run(ctx, store, "shop-7", reference.DeployUndo(l.shop)); err != nil || len(l.shop.Done) != 3 {
		t.Fatalf("undone: %q, %v", l.shop.Done, err)
	}
}
