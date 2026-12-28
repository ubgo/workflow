package update_test

import (
	"context"
	"errors"
	"testing"
	"time"

	workflow "github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/update"
)

// host is a test double: deliveries go to a RunInline that answers its waits
// from them, and Export reads its store.
type host struct {
	store *journal.MemoryJournal
	ch    chan []byte
	// moved makes Deliver return only once the run has left its generation,
	// so Ask meets a run that continued as new.
	moved bool
}

func (*host) Sealed(seal.Token) {}
func (*host) Start(context.Context, workflow.StartRequest) (workflow.RunRef, error) {
	return workflow.RunRef{}, workflow.ErrUnsupported
}
func (h *host) Deliver(ctx context.Context, ref workflow.RunRef, d workflow.Delivery) error {
	var gen int
	if h.moved {
		v, err := h.store.View(ctx, ref.ID)
		if err != nil {
			return err
		}
		gen = v.Generation
	}
	select {
	case h.ch <- d.Payload:
	case <-ctx.Done():
		return ctx.Err()
	}
	for h.moved {
		v, err := h.store.View(ctx, ref.ID)
		if err != nil {
			return err
		}
		if v.Generation > gen {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return nil
}
func (*host) Wait(context.Context, workflow.RunRef) (workflow.Outcome, error) {
	return workflow.Outcome{}, workflow.ErrUnsupported
}
func (h *host) Info(ctx context.Context, ref workflow.RunRef) (workflow.RunInfo, error) {
	v, err := h.store.View(ctx, ref.ID)
	return workflow.RunInfo{Ref: ref, Generation: v.Generation, Status: v.Status}, err
}
func (*host) Cancel(context.Context, workflow.RunRef) error { return workflow.ErrUnsupported }
func (h *host) Export(ctx context.Context, ref workflow.RunRef) (journal.View, error) {
	return h.store.View(ctx, ref.ID)
}

// answers gives each wait the next delivery.
func (h *host) answers(ctx context.Context, _ workflow.Waiting) ([]byte, error) {
	select {
	case b := <-h.ch:
		return b, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// allHost also reads the generations a run ended, newest first.
type allHost struct{ *host }

func (h allHost) ExportAll(ctx context.Context, ref workflow.RunRef) ([]journal.View, error) {
	v, err := h.store.View(ctx, ref.ID)
	if err != nil {
		return nil, err
	}
	out := []journal.View{v}
	for g := v.Generation - 1; g >= 1; g-- {
		gen := journal.View{Run: v.Run, Generation: g, Status: journal.RunContinued}
		last := 0
		for _, s := range v.Past {
			if s.Generation == g && s.Attempt >= last {
				last, gen.Records = s.Attempt, s.Records
			}
		}
		out = append(out, gen)
	}
	return out, nil
}

var add = workflow.NewSignal[update.Request[int]]("add")

// cart answers n adds with the running total, then checks out.
var cart = workflow.Define("cart", func(ctx workflow.Ctx, n int) (int, error) {
	total := 0
	for i := range n {
		req, err := workflow.Wait(ctx, "add-"+string(rune('a'+i)), add)
		if err != nil {
			return 0, err
		}
		if total, err = update.Reply(ctx, req, func(_ context.Context, q int) (int, error) { return total + q, nil }); err != nil {
			return 0, err
		}
	}
	return total, nil
}, workflow.Accepts(add))

// ticket answers one add per generation, then continues as new.
var ticket workflow.Flow[int, int]

func init() {
	ticket = workflow.Define("ticket", func(ctx workflow.Ctx, n int) (int, error) {
		req, err := workflow.Wait(ctx, "add", add)
		if err != nil {
			return 0, err
		}
		if _, err := update.Reply(ctx, req, func(_ context.Context, q int) (int, error) { return q * 10, nil }); err != nil {
			return 0, err
		}
		if n > 1 {
			return 0, ticket.ContinueAsNew(ctx, n-1)
		}
		return n, nil
	}, workflow.Accepts(add))
}

func start[In any](t *testing.T, h *host, fl workflow.Flow[In, int], in In, id workflow.RunID) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := workflow.RunInline(context.Background(), fl, in, workflow.Store(h.store), workflow.RunIDOf(id), workflow.Answers(h.answers))
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := h.store.View(context.Background(), id); err == nil {
			return done
		}
		if time.Now().After(deadline) {
			t.Fatal("the run never started")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestAskGetsTheReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := &host{store: journal.NewMemoryJournal(), ch: make(chan []byte)}
	done := start(t, h, cart, 2, "cart-1")
	ref := workflow.RunRef{Flow: "cart", ID: "cart-1"}
	for _, c := range []struct{ add, want int }{{3, 3}, {4, 7}} {
		got, err := update.Ask[int, int](ctx, h, ref, add, c.add, update.Poll(time.Millisecond))
		if err != nil || got != c.want {
			t.Fatalf("add %d: %d %v, want %d", c.add, got, err, c.want)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// The run has ended: a new question gets no reply.
	go func() { <-h.ch }()
	if _, err := update.Ask[int, int](ctx, h, ref, add, 1); !errors.Is(err, update.ErrNoReply) {
		t.Fatalf("ask of an ended run: %v", err)
	}
}

// A body that replies and then continues as new in the same pass still gets
// its reply to the caller, through ExportAll.
func TestAskFollowsContinueAsNew(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := &host{store: journal.NewMemoryJournal(), ch: make(chan []byte), moved: true}
	done := start(t, h, ticket, 2, "ticket-1")
	ref := workflow.RunRef{Flow: "ticket", ID: "ticket-1"}
	got, err := update.Ask[int, int](ctx, allHost{h}, ref, add, 5, update.Poll(time.Millisecond))
	if err != nil || got != 50 {
		t.Fatalf("first: %d %v", got, err)
	}
	h.moved = false // the last generation ends the run
	got, err = update.Ask[int, int](ctx, allHost{h}, ref, add, 6, update.Poll(time.Millisecond))
	if err != nil || got != 60 {
		t.Fatalf("second: %d %v", got, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A host that cannot read ended generations makes Ask stop, never poll on.
func TestAskStopsWhereItCannotFollow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := &host{store: journal.NewMemoryJournal(), ch: make(chan []byte), moved: true}
	done := start(t, h, ticket, 2, "ticket-2")
	ref := workflow.RunRef{Flow: "ticket", ID: "ticket-2"}
	if _, err := update.Ask[int, int](ctx, h, ref, add, 5, update.Poll(time.Millisecond)); !errors.Is(err, update.ErrNoReply) {
		t.Fatalf("got %v, want ErrNoReply", err)
	}
	if ctx.Err() != nil {
		t.Fatal("Ask polled until its ctx ended")
	}
	h.ch <- []byte(`{"id":"x","body":1}`)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// grumpy fails its reply to a negative add, and fails without a reply on 0.
var grumpy = workflow.Define("grumpy", func(ctx workflow.Ctx, _ int) (int, error) {
	req, err := workflow.Wait(ctx, "add", add)
	if err != nil {
		return 0, err
	}
	if req.Body == 0 {
		return 0, errors.New("no reply for zero")
	}
	return update.Reply(ctx, req, func(_ context.Context, q int) (int, error) {
		if q < 0 {
			return 0, errors.New("negative add")
		}
		return q, nil
	})
}, workflow.Accepts(add))

func TestAskReportsAFailedReplyAndAStoppedRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h := &host{store: journal.NewMemoryJournal(), ch: make(chan []byte)}
	done := start(t, h, grumpy, 0, "grumpy-1")
	_, err := update.Ask[int, int](ctx, h, workflow.RunRef{Flow: "grumpy", ID: "grumpy-1"}, add, -1, update.Poll(time.Millisecond))
	if !errors.Is(err, update.ErrReplyFailed) {
		t.Fatalf("a failed reply: %v", err)
	}
	<-done

	done = start(t, h, grumpy, 0, "grumpy-2")
	_, err = update.Ask[int, int](ctx, h, workflow.RunRef{Flow: "grumpy", ID: "grumpy-2"}, add, 0, update.Poll(time.Millisecond))
	if !errors.Is(err, update.ErrNoReply) || ctx.Err() != nil {
		t.Fatalf("a run that failed without a reply: %v (ctx %v)", err, ctx.Err())
	}
	<-done

	// The run has stopped: a new ask sends nothing a later reset would act on.
	before, err := h.store.View(ctx, "grumpy-2")
	if err != nil {
		t.Fatal(err)
	}
	_, err = update.Ask[int, int](ctx, h, workflow.RunRef{Flow: "grumpy", ID: "grumpy-2"}, add, 1, update.Poll(time.Millisecond))
	after, verr := h.store.View(ctx, "grumpy-2")
	if !errors.Is(err, update.ErrNoReply) || verr != nil || len(after.Records) != len(before.Records) {
		t.Fatalf("an ask to a stopped run: %v; records %d then %d (%v)", err, len(before.Records), len(after.Records), verr)
	}
}

// resettingHost resets the run from its start once it has replied and ended,
// before Ask reads it: the reply then sits in an attempt the reset ended.
type resettingHost struct {
	*host
	reads *int
}

func (h resettingHost) Export(ctx context.Context, ref workflow.RunRef) (journal.View, error) {
	v, err := h.store.View(ctx, ref.ID)
	if *h.reads++; *h.reads == 1 || err != nil { // the look before the send
		return v, err
	}
	// Every later read waits for the run to end, so Ask never sees the
	// reply before the reset.
	for v.Status != journal.RunDone {
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case <-time.After(time.Millisecond):
		}
		if v, err = h.store.View(ctx, ref.ID); err != nil {
			return v, err
		}
	}
	b, err := h.store.Begin(ctx, journal.BeginRequest{Run: ref.ID, Operator: true, Now: time.Now()})
	if err != nil {
		return v, err
	}
	if err := h.store.Reset(ctx, ref.ID, b.Lease, journal.ResetRequest{From: journal.FromStart, Now: time.Now()}); err != nil {
		return v, err
	}
	return h.store.View(ctx, ref.ID)
}

// A reply that a reset sent to history ends the wait: the new attempt may
// never take the request again.
func TestAskStopsAtAReplyAResetEnded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h := &host{store: journal.NewMemoryJournal(), ch: make(chan []byte)}
	done := start(t, h, cart, 1, "cart-1")
	rh := resettingHost{h, new(int)}
	_, err := update.Ask[int, int](ctx, rh, workflow.RunRef{Flow: "cart", ID: "cart-1"}, add, 3, update.Poll(time.Millisecond))
	if !errors.Is(err, update.ErrNoReply) {
		t.Fatalf("a reply in an ended attempt: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// askTwice is an action that asks the same request twice, as a try that runs
// again would.
type askTwice struct {
	h   *host
	ref workflow.RunRef
}

func (askTwice) Name() string { return "ask" }
func (a askTwice) Run(ctx context.Context, q int) ([]int, error) {
	var got []int
	for i := range 2 {
		if i == 1 { // the run has replied; let it end before the second try
			for {
				v, err := a.h.store.View(ctx, a.ref.ID)
				if err != nil {
					return nil, err
				}
				if v.Status.Stopped() {
					break
				}
				time.Sleep(time.Millisecond)
			}
		}
		r, err := update.Ask[int, int](ctx, a.h, a.ref, add, q, update.Poll(time.Millisecond))
		if err != nil {
			return nil, err
		}
		got = append(got, r)
	}
	return got, nil
}

// Inside a call, asking again (a try that runs again) reaches the same
// request and its reply, even once the run has ended: the flow acts on it
// once and the second try is not told there is no reply.
func TestAskInACallAsksOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := &host{store: journal.NewMemoryJournal(), ch: make(chan []byte)}
	done := start(t, h, cart, 1, "cart-1")
	ref := workflow.RunRef{Flow: "cart", ID: "cart-1"}
	caller := workflow.Define("caller", func(ctx workflow.Ctx, q int) ([]int, error) {
		return workflow.Do(ctx, "ask", askTwice{h, ref}, q)
	})
	got, err := workflow.RunInline(ctx, caller, 3, workflow.Store(journal.NewMemoryJournal()), workflow.RunIDOf("caller-1"))
	if err != nil || len(got) != 2 || got[0] != 3 || got[1] != 3 {
		t.Fatalf("asked twice in one call: %v %v, want [3 3]", got, err)
	}
	if err := <-done; err != nil {
		t.Fatalf("the cart: %v", err)
	}
}
