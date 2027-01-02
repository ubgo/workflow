package engine_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// An engine starts runs and a worker runs them. The runs are kept in memory
// here; with the backend of a sqlstore.Store the same code keeps them in a
// database.
func Example() {
	greet := workflow.Define("greet", func(_ workflow.Ctx, name string) (string, error) {
		return "hello, " + name, nil
	})

	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(greet); err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()

	run, err := greet.Start(ctx, eng, "alice")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(run.Result(ctx)) // waits for the run

	// At the end of the program: take no new run, and finish those under way.
	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("worker stopped:", <-ended)
	// Output:
	// hello, alice <nil>
	// worker stopped: <nil>
}

// A flow runs every day at nine. The engine and its backend share a fake clock,
// so the test moves the time by hand and waits for the worker with Idle.
func ExampleWorker_Schedule() {
	report := workflow.Define("report", func(ctx workflow.Ctx, team string) (string, error) {
		planned := workflow.Info(ctx).Tick // never the clock: a late run is still the run of its day
		fmt.Println("report for", team, "of", planned.Format("2006-01-02 15:04"))
		return "", nil
	})

	clk := clock.NewFake(time.Date(2030, 1, 1, 8, 0, 0, 0, time.UTC))
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk))
	worker := eng.Worker()
	if err := worker.Register(report); err != nil {
		log.Fatal(err)
	}
	if err := worker.Schedule(workflow.Schedule(report, "daily", cron.Spec{Expr: "0 9 * * *"}, "sales")); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()

	idle := func() {
		if err := worker.Idle(ctx); err != nil {
			log.Fatal(err)
		}
	}
	idle() // the schedule is written
	fmt.Println("it is eight")
	clk.Advance(time.Hour)
	idle() // the run of nine o'clock has ended

	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	<-ended
	// Output:
	// it is eight
	// report for sales of 2030-01-01 09:00
}

// The number of the order is the key of the run. So an order that comes in twice
// starts one run, and whoever knows the number can read the result: there is no
// id of a run to keep. Start of a flow calls Engine.Start.
func ExampleEngine_Start() {
	confirm := workflow.Define("confirm", func(_ workflow.Ctx, order string) (string, error) {
		return order + " is confirmed", nil
	})

	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(confirm); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	for range 2 { // the shop sends the order twice
		_, err := confirm.Start(ctx, eng, "order-42", workflow.Key("order-42"), workflow.KeepKey())
		switch {
		case err == nil:
			fmt.Println("started")
		case errors.Is(err, workflow.ErrExists):
			fmt.Println("started already")
		default:
			log.Fatal(err)
		}
	}

	// Elsewhere in the program, with only the number of the order.
	fmt.Println(confirm.Attach(eng, confirm.Key("order-42")).Result(ctx))
	// Output:
	// started
	// started already
	// order-42 is confirmed <nil>
}

// A run waits for a person, and Info says so. The answer comes from a web
// handler that knows the run by its ref. Send calls Engine.Deliver.
func ExampleEngine_Deliver() {
	approved := workflow.NewSignal[string]("approved")
	trip := workflow.Define("trip", func(ctx workflow.Ctx, city string) (string, error) {
		by, err := workflow.Wait(ctx, "manager", approved)
		if err != nil {
			return "", err
		}
		return "trip to " + city + ", approved by " + by, nil
	}, workflow.Accepts(approved))

	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(trip); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	run, err := trip.Start(ctx, eng, "Lisbon")
	if err != nil {
		log.Fatal(err)
	}
	if err := worker.Idle(ctx); err != nil { // until the run waits; Send does not need it
		log.Fatal(err)
	}
	info, err := run.Info(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(info.Status, "for", info.WaitingFor)

	if err := workflow.Send(ctx, eng, run.Ref(), approved, "alice"); err != nil {
		log.Fatal(err)
	}
	fmt.Println(run.Result(ctx))
	// Output:
	// waiting for signal approved
	// trip to Lisbon, approved by alice <nil>
}

// An operator types the answer as JSON. Without the amount it is refused, and the run
// goes on waiting.
func ExampleEngine_Deliver_typedByHand() {
	type Payment struct {
		Cents int64  `json:"cents" workflow:"required"`
		By    string `json:"by"`
	}
	paid := workflow.NewSignal[Payment]("paid")
	bill := workflow.Define("bill", func(ctx workflow.Ctx, number string) (string, error) {
		p, err := workflow.Wait(ctx, "payment", paid)
		return fmt.Sprintf("%s: %d cents by %s", number, p.Cents, p.By), err
	}, workflow.Accepts(paid))

	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(bill); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	run, err := bill.Start(ctx, eng, "bill-7")
	if err != nil {
		log.Fatal(err)
	}
	for _, typed := range []string{`{"by": "alice"}`, `{ "by": "alice", "cents": 1200 }`} {
		err := eng.Deliver(ctx, run.Ref(), workflow.Delivery{Signal: "paid", Payload: []byte(typed)})
		fmt.Println("refused:", errors.Is(err, workflow.ErrDecode))
	}
	fmt.Println(run.Result(ctx))
	// Output:
	// refused: true
	// refused: false
	// bill-7: 1200 cents by alice <nil>
}

// The invoice is paid, so the reminder that would go out in a week is not needed
// any more. A run that waits ends at once.
func ExampleEngine_Cancel() {
	remind := workflow.Define("remind", func(ctx workflow.Ctx, invoice string) (string, error) {
		if err := workflow.Sleep(ctx, "a-week", 7*24*time.Hour); err != nil {
			return "", err
		}
		return "reminded of " + invoice, nil
	})

	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(remind); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	run, err := remind.Start(ctx, eng, "invoice-7")
	if err != nil {
		log.Fatal(err)
	}
	if err := worker.Idle(ctx); err != nil { // until the run sleeps
		log.Fatal(err)
	}

	if err := eng.Cancel(ctx, run.Ref()); err != nil {
		log.Fatal(err)
	}
	_, err = run.Result(ctx)
	fmt.Println("cancelled:", errors.Is(err, workflow.ErrCancelled))

	err = eng.Cancel(ctx, run.Ref())
	fmt.Println("it had ended before:", errors.Is(err, workflow.ErrRunEnded))
	// Output:
	// cancelled: true
	// it had ended before: true
}

// The last call of a run failed for good. PlanReset shows what a reset from that
// call keeps and what it makes again. Then Reset does it.
func ExampleEngine_Reset() {
	var mailWorks atomic.Bool
	report := workflow.Define("report", func(ctx workflow.Ctx, team string) (string, error) {
		sales, err := workflow.Run(ctx, "count", func(context.Context) (int, error) { return 12, nil })
		if err != nil {
			return "", err
		}
		return workflow.Run(ctx, "mail", func(context.Context) (string, error) {
			if !mailWorks.Load() {
				return "", errors.New("the mail server is down")
			}
			return fmt.Sprintf("%d sales, mailed to %s", sales, team), nil
		})
	})
	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(report); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	run, err := report.Start(ctx, eng, "north")
	if err != nil {
		log.Fatal(err)
	}
	_, err = run.Result(ctx)
	fmt.Println("failed:", err)
	from := journal.ResetRequest{From: "mail#0"} // a program reads this key from RunError.Call
	plan, err := eng.PlanReset(ctx, run.Ref(), from)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("keeps", plan.Kept, "and makes again", plan.Again[0].Key)
	mailWorks.Store(true) // somebody repaired it
	if err := eng.Reset(ctx, run.Ref(), from); err != nil {
		log.Fatal(err)
	}
	fmt.Println(run.Result(ctx))
	// Output:
	// failed: mail#0: the mail server is down
	// keeps [count#0] and makes again mail#0
	// 12 sales, mailed to north <nil>
}

// A trip failed since a child of its Spawn failed, and it has a failed call too: the first
// card was refused, and the flow took another one. That answer may stay, so the reset
// begins at the Spawn. ResetPoints offers the refused card last, as a guess: from there both
// cards would be asked again.
func ExampleEngine_Reset_failedChild() {
	var airlineWorks atomic.Bool
	book := workflow.Define("book", func(ctx workflow.Ctx, part string) (string, error) {
		return workflow.Run(ctx, "ask", func(context.Context) (string, error) {
			if part == "flight" && !airlineWorks.Load() {
				return "", errors.New("the airline is down")
			}
			return part + " booked", nil
		})
	})
	pay := func(ctx workflow.Ctx, card string) error {
		_, err := workflow.Run(ctx, "pay-"+card, func(context.Context) (string, error) {
			if card == "old" {
				return "", workflow.Permanent(errors.New("the card is refused"))
			}
			return "paid", nil
		})
		return err
	}
	trip := workflow.Define("trip", func(ctx workflow.Ctx, _ string) (string, error) {
		if err := pay(ctx, "old"); err != nil {
			if err := pay(ctx, "new"); err != nil {
				return "", err
			}
		}
		parts, err := workflow.Spawn(ctx, "parts", book, []string{"flight", "hotel"})
		if err != nil {
			return "", err
		}
		all, err := workflow.Wait(ctx, "all", parts.Done())
		if err != nil {
			return "", err
		}
		if all.Failed > 0 {
			return "", fmt.Errorf("%d of the parts failed", all.Failed)
		}
		return all.Children[0].Out + ", " + all.Children[1].Out, nil
	})
	be := memory.New()
	eng := engine.New(be)
	worker := eng.Worker()
	if err := worker.Register(trip, book); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	run, err := trip.Start(ctx, eng, "to Rome")
	if err != nil {
		log.Fatal(err)
	}
	_, err = run.Result(ctx)
	fmt.Println("failed:", err != nil)

	points, err := history.ResetPoints(ctx, be, run.Ref())
	if err != nil {
		log.Fatal(err)
	}
	for _, p := range points {
		plan, err := eng.PlanReset(ctx, run.Ref(), journal.ResetRequest{From: p.From, KeepDone: p.KeepDone})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("from", p.From, "a guess:", p.IsGuess, "it keeps", plan.Kept)
	}
	airlineWorks.Store(true)
	if err := eng.Reset(ctx, run.Ref(), journal.ResetRequest{From: points[0].From, KeepDone: points[0].KeepDone}); err != nil {
		log.Fatal(err)
	}
	fmt.Println(run.Result(ctx))
	// Output:
	// failed: true
	// from parts#0 a guess: false it keeps [pay-old#0 pay-new#0]
	// from pay-old#0 a guess: true it keeps []
	// flight booked, hotel booked <nil>
}

// There is one video encoder, so one run at a time may use it, and the others are
// queued. When a second encoder is there, SetLimit lets one more in, with no
// deploy.
func ExampleEngine_SetLimit() {
	encoded := workflow.NewSignal[string]("encoded")
	encode := workflow.Define("encode", func(ctx workflow.Ctx, video string) (string, error) {
		return workflow.Wait(ctx, "encoder", encoded) // the encoder says when it is ready
	}, workflow.Accepts(encoded)).LimitBy(1, func(string) string { return "encoder" })

	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(encode); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	for _, video := range []string{"cats", "dogs", "birds"} {
		if _, err := encode.Start(ctx, eng, video); err != nil {
			log.Fatal(err)
		}
	}
	show := func() {
		if err := worker.Idle(ctx); err != nil { // the worker has let in all it can
			log.Fatal(err)
		}
		for _, status := range []workflow.RunStatus{workflow.StatusWaiting, workflow.StatusQueued} {
			page, err := eng.Query(ctx, backend.RunQuery{Flow: "encode", Statuses: []workflow.RunStatus{status}})
			if err != nil {
				log.Fatal(err)
			}
			fmt.Println(status, len(page.Runs))
		}
	}
	show()
	if err := eng.SetLimit(ctx, "encoder", backend.MaxRuns(2)); err != nil {
		log.Fatal(err)
	}
	show()
	// Output:
	// waiting 1
	// queued 2
	// waiting 2
	// queued 1
}

// Nobody wants the report of a holiday. The schedule is paused for a day, and
// with Skip the time it missed is not made up when it goes on.
func ExampleEngine_PauseSchedule() {
	report := workflow.Define("report", func(ctx workflow.Ctx, team string) (string, error) {
		fmt.Println("report for", team, "of", workflow.Info(ctx).Tick.Format("Monday 15:04"))
		return "", nil
	})

	clk := clock.NewFake(time.Date(2030, 1, 7, 8, 0, 0, 0, time.UTC)) // a Monday
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk))
	worker := eng.Worker()
	if err := worker.Register(report); err != nil {
		log.Fatal(err)
	}
	daily := workflow.Schedule(report, "daily", cron.Spec{Expr: "0 9 * * *"}, "sales", workflow.Misfire(workflow.Skip, 0))
	if err := worker.Schedule(daily); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	idle := func() { // the worker has done what is due
		if err := worker.Idle(ctx); err != nil {
			log.Fatal(err)
		}
	}
	idle()
	if err := eng.PauseSchedule(ctx, "report", "daily"); err != nil {
		log.Fatal(err)
	}
	clk.Advance(24 * time.Hour)
	idle()
	fmt.Println("it is", clk.Now().Format("Monday 15:04"))

	if err := eng.ResumeSchedule(ctx, "report", "daily"); err != nil {
		log.Fatal(err)
	}
	idle()
	clk.Advance(time.Hour)
	idle()
	// Output:
	// it is Tuesday 08:00
	// report for sales of Tuesday 09:00
}

// Every start has to name a customer, and gets a source that says where it came
// from. A child run and the tick of a schedule pass: no caller made those, the
// library did.
func ExampleInterceptStart() {
	type next = func(context.Context, workflow.StartRequest) (workflow.RunRef, error)
	named := func(ctx context.Context, req workflow.StartRequest, start next) (workflow.RunRef, error) {
		if workflow.StartOrigin(ctx).FromLibrary() {
			return start(ctx, req)
		}
		if req.Labels["customer"] == "" {
			return workflow.RunRef{}, errors.New("a start needs the label customer")
		}
		req.Source = "web"
		return start(ctx, req)
	}
	invoice := workflow.Define("invoice", func(_ workflow.Ctx, order string) (string, error) { return order, nil })
	eng := engine.New(memory.New(), engine.InterceptStart(named))

	ctx := context.Background()
	_, err := invoice.Start(ctx, eng, "order-7")
	fmt.Println("refused:", err)

	run, err := invoice.Start(ctx, eng, "order-7", workflow.Labels(map[string]string{"customer": "alice"}))
	if err != nil {
		log.Fatal(err)
	}
	row, err := eng.Get(ctx, run.Ref())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(row.Status, "from", row.Source)
	// Output:
	// refused: a start needs the label customer
	// queued from web
}

// An observer hears of each change of a run and of each saved call, after it was
// saved. Count them for metrics, or write them to a log.
func ExampleObserve() {
	ship := workflow.Define("ship", func(ctx workflow.Ctx, order string) (string, error) {
		return workflow.Run(ctx, "label", func(context.Context) (string, error) { return "label for " + order, nil })
	})
	watch := func(o workflow.Observed) {
		switch {
		case o.Status != "": // of the run
			fmt.Println(o.Flow, "is", o.Status)
		case o.Record.Finished(): // a call has its result
			fmt.Println("call", o.Record.Key, "is", o.Record.Status)
		}
	}

	eng := engine.New(memory.New(), engine.Observe(watch))
	worker := eng.Worker()
	if err := worker.Register(ship); err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	run, err := ship.Start(ctx, eng, "order-7") // before the worker, so that the lines come in one order
	if err != nil {
		log.Fatal(err)
	}
	go func() { _ = worker.Start(ctx) }()
	if _, err := run.Result(ctx); err != nil {
		log.Fatal(err)
	}
	if err := worker.Drain(ctx); err != nil { // the observer has heard of the end too
		log.Fatal(err)
	}
	// Output:
	// ship is created
	// ship is running
	// call label#0 is done
	// ship is done
}

// supplier stands for the API of one supplier, which allows two requests at a time.
type supplier struct {
	mu         sync.Mutex
	busy, most int
	cancelled  map[string]bool // by the key of the request: a second one is the same
}

func (s *supplier) begin() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.busy++
	s.most = max(s.most, s.busy)
}

func (s *supplier) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.busy--
}

type orderPart struct{ *supplier }

func (orderPart) Name() string { return "supplier.order" }
func (orderPart) Keyed() bool  { return true }
func (a orderPart) Run(ctx context.Context, part string) (string, error) {
	a.begin()
	defer a.end()
	if _, ok := workflow.CallKey(ctx); !ok { // a real request sends the key along
		return "", errors.New("supplier.order: called outside a flow")
	}
	return "order-" + part, nil
}

type cancelPart struct{ *supplier }

func (cancelPart) Name() string { return "supplier.cancel" }
func (a cancelPart) Run(_ context.Context, order string) (string, error) {
	a.begin()
	defer a.end()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cancelled["cancel-"+order] = true // the key is made from the order, whoever cancels it
	return order, nil
}

// Four parts are ordered side by side and all of them cancelled again, and the supplier
// never gets more than two requests at a time, over all workers. A limit counts runs, so
// each request is a small flow, and both flows have the same limit key.
func Example_limitedAndGivenBack() {
	api := &supplier{cancelled: map[string]bool{}}
	bySupplier := func(string) string { return "supplier" }
	order := workflow.Define("part.order", func(ctx workflow.Ctx, part string) (string, error) {
		return workflow.Do(ctx, "order", orderPart{api}, part)
	}).LimitBy(2, bySupplier)
	cancel := workflow.Define("part.cancel", func(ctx workflow.Ctx, id string) (string, error) {
		return workflow.Do(ctx, "cancel", cancelPart{api}, id)
	}).LimitBy(2, bySupplier)

	repair := workflow.Define("repair", func(ctx workflow.Ctx, parts []string) (string, error) {
		orders, err := workflow.Spawn(ctx, "order", order, parts)
		if err != nil {
			return "", err
		}
		placed, err := workflow.Wait(ctx, "ordered", orders.Done())
		if err != nil {
			return "", err
		}
		// the customer does not want the repair, so all that was ordered goes back
		var ids []string
		for _, c := range placed.Children {
			if c.Status == workflow.StatusDone {
				ids = append(ids, c.Out)
			}
		}
		back, err := workflow.Spawn(ctx, "cancel", cancel, ids)
		if err != nil {
			return "", err
		}
		ended, err := workflow.Wait(ctx, "cancelled", back.Done())
		if err != nil {
			return "", err
		}
		if n := placed.Failed + ended.Failed; n > 0 {
			return "", fmt.Errorf("%d parts need a person", n)
		}
		return fmt.Sprint(placed.Succeeded, " ordered, ", ended.Succeeded, " cancelled"), nil
	})

	eng := engine.New(memory.New())
	worker := eng.Worker()
	if err := worker.Register(order, cancel, repair); err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = worker.Start(ctx) }()

	run, err := repair.Start(ctx, eng, []string{"brake", "chain", "saddle", "wheel"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(run.Result(ctx))
	fmt.Println("cancelled at the supplier:", len(api.cancelled), "- never more than two at a time:", api.most <= 2)
	// Output:
	// 4 ordered, 4 cancelled <nil>
	// cancelled at the supplier: 4 - never more than two at a time: true
}
