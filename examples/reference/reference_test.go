package reference_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/examples/reference"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/workflowtest"
)

func check[In, Out any](t *testing.T, fl workflow.Flow[In, Out], in In, want string, opts ...workflowtest.CheckOption) {
	t.Helper()
	out, err := workflowtest.Check(t, fl, in, append(opts, workflowtest.Errors(reference.Errors))...)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(out); got != want {
		t.Fatalf("returned %s, want %s", got, want)
	}
}

func did(t *testing.T, s *reference.Shop, want ...string) {
	t.Helper()
	if !slices.Equal(s.Done, want) {
		t.Fatalf("the shop did %q, want %q", s.Done, want)
	}
}

func TestPlaceOrder(t *testing.T) {
	s, o := reference.NewShop(), reference.Order{ID: "42", Cents: 500}
	check(t, reference.PlaceOrder(s), o, "{ch_42_1 label_3}")

	s = reference.NewShop()
	s.Refuse["courier.book"] = workflow.Permanent(reference.ErrNoCourier)
	if _, err := workflowtest.Check(t, reference.PlaceOrder(s), o, workflowtest.Errors(reference.Errors)); !errors.Is(err, reference.ErrNoCourier) {
		t.Fatalf("the caller cannot tell why: %v", err)
	}
	did(t, s, "payments.charge {42 500}", "stock.reserve {42}", "stock.release {42}", "payments.refund {42 ch_42_1}")
}

func TestExpense(t *testing.T) {
	r := reference.Report{ID: "7", Manager: "ann", Director: "bo", Cents: 100}
	check(t, reference.Expense(reference.NewShop()), r, "paid, approved by ann", workflowtest.Answers(reference.Approval, reference.Decision{Approved: true, By: "ann"}))
	check(t, reference.Expense(reference.NewShop()), r, "rejected by ann", workflowtest.Answers(reference.Approval, reference.Decision{By: "ann"}))
	s := reference.NewShop()
	check(t, reference.Expense(s), r, "expired")
	did(t, s, "mail.send {ann approve}", "mail.send {bo approve}")
}

func TestTrial(t *testing.T) {
	for _, paid := range []bool{true, false} {
		s := reference.NewShop()
		check(t, reference.Trial(s, func(context.Context, string) (bool, error) { return paid, nil }), reference.Signup{Email: "a@example.com"}, fmt.Sprint(!paid))
		if n := map[bool]int{true: 1, false: 2}[paid]; len(s.Done) != n {
			t.Fatalf("paid %v: %q", paid, s.Done)
		}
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

func TestBuildFeature(t *testing.T) {
	check(t, reference.BuildFeature(agent{}), "a button", "s1", workflowtest.Answers(reference.Reply, "yes", "yes"))
}

func TestTicket(t *testing.T) {
	s := reference.NewShop()
	ev := func(name string) reference.TicketEvent { return reference.TicketEvent{Name: name, By: "ann"} }
	check(t, reference.Ticket(s, 3), reference.TicketState{ID: "9", State: "open"}, "{9 closed 5}",
		workflowtest.Answers(reference.TicketEvents, ev("assign"), ev("reply"), ev("nonsense"), ev("customer-reply"), ev("reply")))
	did(t, s, "tickets.enter {9 0 assigned ann}", "tickets.enter {9 1 waiting-customer ann}", "tickets.enter {9 2 assigned ann}", "tickets.enter {9 3 waiting-customer ann}", "tickets.enter {9 4 closed }")
}

func TestResizeAlbum(t *testing.T) {
	tries := map[string]int{}
	resize := reference.Resize(func(_ context.Context, p reference.Photo) (string, error) {
		if tries[p.URL]++; p.URL == "broken" || p.URL == "flaky" && tries[p.URL] == 1 {
			return "", errors.New("no picture")
		}
		return p.URL + ".thumb", nil
	})
	album := reference.ResizeAlbum(resize, func(_ context.Context, a string) ([]reference.Photo, error) {
		return []reference.Photo{{Album: a, URL: "one"}, {Album: a, URL: "flaky"}, {Album: a, URL: "broken"}}, nil
	})
	check(t, album, "summer", "{2 1}")
	if tries["one"] != 1 || tries["flaky"] != 2 || tries["broken"] != 3 {
		t.Fatal(tries)
	}
}

func TestNightly(t *testing.T) {
	s := reference.NewShop()
	fl := reference.Nightly(s)
	check(t, fl, reference.Range{Day: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)}, "report-2026-03-01")
	d, err := reference.NightlySchedule(fl, "Europe/Berlin")
	if err != nil {
		t.Skip(err)
	}
	workflowtest.Requires(t, workflowtest.Features{workflowtest.Schedules, workflowtest.ScheduleZones}, fl, d)
}

// The deploy is rehearsed, then run on a laptop's file store, stopped at the
// question, and finished by a later process.
func TestDeploy(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	s, r := reference.NewShop(), reference.Release{App: "shop", Version: "7"}
	var plan []string
	fl := reference.Deploy(s, &plan)
	yes := workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`{"approved":true}`), nil })
	if _, err := workflow.RunInline(ctx, fl, r, workflow.DryRun(), yes, workflow.Clock(clock.NewFake(time.Unix(0, 0)))); err != nil {
		t.Fatal(err)
	}
	if len(plan) != 3 || len(s.Done) != 0 {
		t.Fatalf("rehearsed %q, did %q", plan, s.Done)
	}
	run := func(opts ...workflow.InlineOption) (string, error) {
		return workflow.RunInline(ctx, fl, r, append(opts, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("shop-7"))...)
	}
	asked := ""
	if _, err := run(workflow.Answers(func(_ context.Context, w workflow.Waiting) ([]byte, error) {
		asked = w.Event
		return nil, workflow.ErrWaiting
	})); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	out, err := run(yes)
	if err != nil || out != "shop:7" || asked != "switch shop to 7?" || len(s.Done) != 3 {
		t.Fatal(out, err, asked, s.Done)
	}
}

// The courier refuses, the stock service is down for the release: the customer must still get the money back.
func TestAFailedReleaseStillRefunds(t *testing.T) {
	s := reference.NewShop()
	s.Refuse["courier.book"] = workflow.Permanent(reference.ErrNoCourier)
	s.Refuse["stock.release"] = errors.New("stock service is down")
	_, err := workflowtest.Check(t, reference.PlaceOrder(s), reference.Order{ID: "42", Cents: 500}, workflowtest.Errors(reference.Errors))
	if !slices.Contains(s.Done, "payments.refund {42 ch_42_1}") {
		t.Fatalf("the shop did %q and never refunded; the run says %v", s.Done, err)
	}
}
