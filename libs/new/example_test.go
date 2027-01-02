package workflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

type Order struct {
	ID    string
	Cents int
}

// Charge takes the money for an order.
type Charge struct{}

func (Charge) Name() string { return "payments.charge" }
func (Charge) Keyed() bool  { return true } // Run sends its CallKey

// Run may be called again, after a crash or a failed try. The key is the same
// each time, so the payment provider sees that it has done this already.
func (Charge) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	return pay(key, o.Cents)
}

// pay stands for the provider's API, which takes the money once for each key.
func pay(_ string, cents int) (string, error) {
	return fmt.Sprintf("paid %d cents", cents), nil
}

// A flow is a Go function with a name. What changes something outside, such as
// a charge or a mail, is an action called with Do. What only reads can be a Run.
// RunInline runs the flow here and now, with no database and no worker: that is
// enough for a test, a script or a command.
func Example() {
	buy := workflow.Define("order.buy", func(ctx workflow.Ctx, o Order) (string, error) {
		payment, err := workflow.Do(ctx, "charge", Charge{}, o)
		if err != nil {
			return "", err
		}
		day, err := workflow.Run(ctx, "delivery", func(context.Context) (string, error) {
			return "friday", nil // look into the courier's timetable here
		})
		return payment + ", comes on " + day, err
	})

	result, err := workflow.RunInline(context.Background(), buy, Order{ID: "order-42", Cents: 1999})
	fmt.Println(result, err)
	// Output: paid 1999 cents, comes on friday <nil>
}

// Card is the action of a payment provider. A flow calls it with Do.
type Card struct{}

func (Card) Name() string { return "card.charge" } // it is saved: never change it
func (Card) Keyed() bool  { return true }          // it sends its CallKey

// Run sends one request. It tells apart what a retry may change and what not.
func (Card) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx) // the same at every try of this call
	if !ok {
		return "", errors.New("card.charge: called outside a flow, so there is no key")
	}
	switch answer := post(key, o); answer {
	case 200:
		return "ch_1", nil
	case 402:
		return "", workflow.Permanent(errors.New("the card is declined")) // no retry
	default:
		return "", fmt.Errorf("the provider answered %d", answer) // tried again, as the call's Retry says
	}
}

// post stands for the request, with key in the header Idempotency-Key.
func post(_ string, o Order) int {
	if o.Cents > 100_000 {
		return 402
	}
	return 200
}

// An action with a key and an error that no retry changes. The flow sees
// which of the two it was.
func ExampleDo() {
	pay := workflow.Define("order.pay", func(ctx workflow.Ctx, o Order) (string, error) {
		tries := workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second}) // without it there is one try
		charge, err := workflow.Do(ctx, "charge", Card{}, o, tries)
		if workflow.IsPermanent(err) {
			return "ask for another card", nil
		}
		return charge, err
	})

	for _, cents := range []int{1999, 250_000} {
		result, err := workflow.RunInline(context.Background(), pay, Order{ID: "order-42", Cents: cents})
		fmt.Println(result, err)
	}
	// Output:
	// ch_1 <nil>
	// ask for another card <nil>
}

// A flow starts a job and goes on without it: Spawn of one input, with Detach.
// The job is a run of its own and may end long after the flow. RunInline has no
// worker beside it, so here the job is done first.
func ExampleDetach() {
	mail := workflow.Define("mail.receipt", func(_ workflow.Ctx, order string) (string, error) {
		fmt.Println("a receipt for", order)
		return "", nil
	})
	sell := workflow.Define("order.sell", func(ctx workflow.Ctx, order string) (string, error) {
		if _, err := workflow.Spawn(ctx, "receipt", mail, []string{order}, workflow.Detach()); err != nil {
			return "", err
		}
		return order + " is sold", nil
	})

	result, err := workflow.RunInline(context.Background(), sell, "order-42")
	fmt.Println(result, err)
	// Output:
	// a receipt for order-42
	// order-42 is sold <nil>
}

// A flow stops until a person decides. On an engine the answer comes from Send,
// days later if need be; here the option Answers gives it.
func ExampleWait() {
	type Decision struct {
		By string
		OK bool
	}
	decided := workflow.NewSignal[Decision]("decided")
	refund := workflow.Define("refund.decide", func(ctx workflow.Ctx, cents int) (string, error) {
		d, err := workflow.Wait(ctx, "manager", decided, workflow.Timeout(72*time.Hour))
		switch {
		case errors.Is(err, workflow.ErrTimeout):
			return "refused: nobody answered in three days", nil
		case err != nil:
			return "", err
		case !d.OK:
			return "refused by " + d.By, nil
		}
		return fmt.Sprintf("a refund of %d cents, approved by %s", cents, d.By), nil
	}, workflow.Accepts(decided))

	answer := func(_ context.Context, w workflow.Waiting) ([]byte, error) {
		fmt.Println("waits for:", w.Signal)
		return []byte(`{"By": "alice", "OK": true}`), nil
	}
	result, err := workflow.RunInline(context.Background(), refund, 500, workflow.Answers(answer))
	fmt.Println(result, err)
	// Output:
	// waits for: decided
	// a refund of 500 cents, approved by alice <nil>
}

// Verdict is what a person says about one bill.
type Verdict struct {
	Bill string // the one the page showed
	OK   bool
}

// Two lists of parts are ordered, each by a Spawn of its own. The loop waits with one case
// for each list that is still out, and the case remembers which list it is of.
func ExampleSelect_oneCaseForEach() {
	order := workflow.Define("order-part", func(_ workflow.Ctx, part string) (string, error) {
		return part + " is here", nil
	})
	repair := workflow.Define("repair", func(ctx workflow.Ctx, lists [][]string) ([]int, error) {
		out := make([]*workflow.Group[string], len(lists)) // nil once all of the list is here
		for i, parts := range lists {
			g, err := workflow.Spawn(ctx, "parts", order, parts)
			if err != nil {
				return nil, err
			}
			out[i] = &g
		}
		arrived := make([]int, len(lists))
		for range lists {
			var cases []workflow.Case[int]
			for i, g := range out {
				if g == nil {
					continue
				}
				cases = append(cases, workflow.On(g.Done(), func(_ workflow.Ctx, r workflow.GroupResult[string]) (int, error) {
					arrived[i] = r.Succeeded
					return i, nil
				}))
			}
			i, err := workflow.Select(ctx, "next", cases...)
			if err != nil {
				return nil, err
			}
			out[i] = nil
		}
		return arrived, nil
	})

	arrived, err := workflow.RunInline(context.Background(), repair, [][]string{{"plank", "mast"}, {"sail"}})
	fmt.Println(arrived, err)
	// Output: [2 1] <nil>
}

// verdict carries it to the run that asked.
var verdict = workflow.NewSignal[Verdict]("verdict")

// payBills asks about each bill in turn, always with the same signal. A verdict on
// another bill came too late for its own question, so the flow waits on.
var payBills = workflow.Define("bills.pay", func(ctx workflow.Ctx, bills []string) (string, error) {
	paid := "paid:"
	for _, bill := range bills {
		if err := workflow.Event(ctx, "ask", "pay the "+bill+"?"); err != nil {
			return "", err
		}
		var v Verdict
		for v.Bill != bill {
			var err error
			if v, err = workflow.Wait(ctx, "verdict", verdict); err != nil {
				return "", err
			}
		}
		if v.OK {
			paid += " " + bill // call the action that pays here
		}
	}
	return paid, nil
}, workflow.Accepts(verdict))

// The page of an app asks a person about one bill. While the person thinks, somebody else
// may answer, and the run asks about the next bill. So the form says which bill it
// showed, and the flow payBills compares it. The next example shows such a late answer.
func ExampleSend() {
	var host workflow.Host // the engine of your program
	http.HandleFunc("POST /bills/{run}", func(w http.ResponseWriter, r *http.Request) {
		run := workflow.RunRef{ID: workflow.RunID(r.PathValue("run"))}
		v := Verdict{Bill: r.FormValue("bill"), OK: r.FormValue("ok") == "yes"} // bill is a hidden field of the form
		if err := workflow.Send(r.Context(), host, run, verdict, v); err != nil {
			http.Error(w, "your answer was not saved, please look at the bills again", http.StatusConflict)
		}
	})
}

// Two people have the page about the rent open, and both say yes. The second yes comes
// when the run asks about the yacht, and the yacht is not paid. Here Answers plays the
// page, and gives one verdict after the other.
func ExampleSend_lateAnswer() {
	verdicts := []Verdict{{"rent", true}, {"rent", true}, {"yacht", false}}
	page := func(_ context.Context, w workflow.Waiting) ([]byte, error) {
		v := verdicts[0]
		verdicts = verdicts[1:]
		fmt.Printf("%s: %v for the %s\n", w.Event, v.OK, v.Bill)
		return json.Marshal(v)
	}
	fmt.Println(workflow.RunInline(context.Background(), payBills, []string{"rent", "yacht"}, workflow.Answers(page)))
	// Output:
	// pay the rent?: true for the rent
	// pay the yacht?: true for the rent
	// pay the yacht?: false for the yacht
	// paid: rent <nil>
}

// car counts the rentals of one car, for years. After every second one it goes on as a
// new generation, so its history stays short. A real one goes on after some hundred.
var car = workflow.Define("car", func(ctx workflow.Ctx, rentals int) (string, error) {
	for range 2 {
		km, err := workflow.Wait(ctx, "returned", returned)
		if err != nil {
			return "", err
		}
		if km < 0 { // the car is sold
			return fmt.Sprintf("%d rentals, sold in generation %d", rentals, workflow.Info(ctx).Generation), nil
		}
		rentals++
	}
	// The body cannot name the variable car, so it uses a Ref of the flow.
	return "", workflow.Ref[int, string]("car").ContinueAsNew(ctx, rentals)
}, workflow.Accepts(returned))

// returned says how far a car was driven.
var returned = workflow.NewSignal[int]("returned")

// A flow that lives for years starts afresh now and then. The next generation knows what
// is in its input, and nothing else.
func ExampleFlow_ContinueAsNew() {
	drives := []string{"120", "80", "300", "-1"}
	next := func(context.Context, workflow.Waiting) ([]byte, error) {
		d := drives[0]
		drives = drives[1:]
		return []byte(d), nil
	}
	fmt.Println(workflow.RunInline(context.Background(), car, 0, workflow.Answers(next)))
	// Output: 3 rentals, sold in generation 2 <nil>
}

// till is how long it is until end, for Sleep, Timeout and OnTimeout alike. It is never 0,
// which means "for ever" in a Timeout: when the date is over it is below 0, and each of the
// three then goes on at once. The id is another one at each use.
func till(ctx workflow.Ctx, id string, now func() time.Time, end time.Time) (time.Duration, error) {
	at, err := workflow.Run(ctx, id, func(context.Context) (time.Time, error) { return now(), nil }, workflow.ReadOnly())
	if d := end.Sub(at); d != 0 {
		return d, err
	}
	return -1, err
}

// An offer ends on a date. The flow reads the time in a saved call and waits for the rest.
func ExampleTimeout_untilADate() {
	clk := clock.NewFake(time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC))
	accepted := workflow.NewSignal[string]("accepted")
	offer := workflow.Define("offer", func(ctx workflow.Ctx, end time.Time) (string, error) {
		for round := range 2 { // the second time the date is over
			d, err := till(ctx, fmt.Sprint("now-", round), clk.Now, end)
			if err != nil {
				return "", err
			}
			_, err = workflow.Wait(ctx, "answer", accepted, workflow.Timeout(d))
			if !errors.Is(err, workflow.ErrTimeout) {
				return "accepted", err
			}
		}
		return "the offer is over", nil
	}, workflow.Accepts(accepted))

	end := time.Date(2030, 1, 4, 0, 0, 0, 0, time.UTC)
	result, err := workflow.RunInline(context.Background(), offer, end, workflow.Clock(clk))
	fmt.Println(result, err)
	fmt.Println(clk.Now().Format(time.DateTime))
	// Output:
	// the offer is over <nil>
	// 2030-01-04 00:00:00
}

// A call that fails is tried again, each time after a longer pause. The fake
// clock jumps over the pauses, so a test does not wait for them.
func ExampleRetry() {
	tries := 0
	price := workflow.Define("price", func(ctx workflow.Ctx, item string) (int, error) {
		return workflow.Run(ctx, "ask", func(context.Context) (int, error) {
			if tries++; tries < 3 {
				return 0, errors.New("the shop does not answer")
			}
			return 1999, nil
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second, Max: time.Minute}))
	})

	start := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	clk := clock.NewFake(start)
	cents, err := workflow.RunInline(context.Background(), price, "lamp", workflow.Clock(clk))
	fmt.Println(cents, err)
	fmt.Println(tries, "tries in", clk.Now().Sub(start))
	// Output:
	// 1999 <nil>
	// 3 tries in 3s
}

// refundDesk pays back. The bank of one part of the trip answers again only later.
type refundDesk struct {
	clk   clock.Clock
	start time.Time
	later map[string]time.Duration

	mu    sync.Mutex // branches ask side by side
	after map[string]time.Duration
}

func (*refundDesk) Name() string { return "refund" }
func (*refundDesk) Keyed() bool  { return true } // a real one sends its CallKey

func (d *refundDesk) Run(_ context.Context, part string) (string, error) {
	now := d.clk.Now().Sub(d.start)
	if now < d.later[part] {
		return "", errors.New("the bank does not answer")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.after[part] = now
	return "back", nil
}

// Several payments go back, and one bank is down for two days. Each refund has a branch of its
// own, so nobody else waits for that bank. In a loop, the refunds after it would wait too, for
// as long as it is tried again.
func ExampleCompensating() {
	patient := workflow.Retry(workflow.RetryPolicy{Initial: time.Hour, Max: 6 * time.Hour, Until: 30 * 24 * time.Hour})
	start := time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)
	clk := clock.NewFake(start)
	desk := &refundDesk{clk: clk, start: start, later: map[string]time.Duration{"ferry": 48 * time.Hour}, after: map[string]time.Duration{}}

	trip := workflow.Define("trip", func(ctx workflow.Ctx, parts []string) (string, error) {
		paid := make([]workflow.CallRef, len(parts))
		for i, part := range parts {
			if _, err := workflow.Do(ctx, "charge-"+part, Charge{}, Order{ID: part, Cents: 1000}); err != nil {
				return "", err
			}
			paid[i], _ = workflow.LastCall(ctx)
		}
		// A storm comes, and all of it has to go back.
		var refunds []*workflow.Future[string]
		for i, part := range parts {
			refunds = append(refunds, workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
				return workflow.Do(workflow.Compensating(ctx, paid[i]), "refund-"+part, desk, part, patient, // a real one sends the receipt of the charge
					workflow.Timeout(time.Minute)) // a desk that hangs holds up the next try of the others
			}))
		}
		var failed error
		for _, r := range refunds {
			_, err := r.Get(ctx)
			failed = errors.Join(failed, err)
		}
		return "called off", failed
	})

	parts := []string{"ferry", "cabin", "hotel"}
	out, err := workflow.RunInline(context.Background(), trip, parts, workflow.Clock(clk))
	fmt.Println(out, err)
	for _, part := range parts {
		fmt.Println(part, "is paid back after", desk.after[part])
	}
	// Output:
	// called off <nil>
	// ferry is paid back after 49h0m0s
	// cabin is paid back after 0s
	// hotel is paid back after 0s
}
