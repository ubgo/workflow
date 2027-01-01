package update_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/update"
)

// host is a test double: deliveries go to a RunInline that answers its waits
// from them, and Export reads its store.
type host struct {
	store testStore
	ch    chan []byte
	saved chan struct{} // holds a token when the run saved something since it was read
	// moved makes Deliver return only once the run has left its generation,
	// so Ask meets a run that continued as new.
	moved bool
}

func newHost() *host {
	return &host{store: newStore(), ch: make(chan []byte), saved: make(chan struct{}, 1)}
}

func movingHost() *host { h := newHost(); h.moved = true; return h }

func (h *host) observe(workflow.Observed) {
	select {
	case h.saved <- struct{}{}:
	default:
	}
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
		case <-h.saved:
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

// start runs fl until it waits for its first request, and returns what tells its
// end.
func start[In any](t *testing.T, h *host, fl workflow.Flow[In, int], in In, id workflow.RunID) <-chan error {
	t.Helper()
	done, waits := make(chan error, 1), make(chan struct{})
	var once sync.Once
	answers := func(ctx context.Context, w workflow.Waiting) ([]byte, error) {
		once.Do(func() { close(waits) })
		return h.answers(ctx, w)
	}
	go func() {
		_, err := workflow.RunInline(context.Background(), fl, in, workflow.Store(h.store), workflow.RunIDOf(id), workflow.Answers(answers), workflow.Observe(h.observe))
		done <- err
	}()
	select {
	case <-waits:
	case err := <-done:
		t.Fatalf("the run ended before it waited for a request: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the run never came to its first wait")
	}
	return done
}

func TestAskGetsTheReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := newHost()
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
	h := movingHost()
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

// muteHost takes a request that its run never gets, and then the caller gives up.
type muteHost struct {
	*host
	giveUp func()
}

func (h muteHost) Deliver(context.Context, workflow.RunRef, workflow.Delivery) error {
	h.giveUp()
	return nil
}

// cutHost reads as a database does: once ctx has ended, a read fails with an error of its
// driver, which does not say why.
type cutHost struct{ muteHost }

var errDriver = errors.New("driver: the query was cancelled")

func (h cutHost) Export(ctx context.Context, ref workflow.RunRef) (journal.View, error) {
	if ctx.Err() != nil {
		return journal.View{}, errDriver
	}
	return h.muteHost.Export(ctx, ref)
}

func TestAskSaysWhyItsCtxEnded(t *testing.T) {
	h, closing := newHost(), errors.New("the shop closes")
	done := start(t, h, cart, 1, "cart-1")
	ref := workflow.RunRef{Flow: "cart", ID: "cart-1"}
	for name, host := range map[string]func(muteHost) update.Asker{
		"between two reads": func(m muteHost) update.Asker { return m },
		"in a read":         func(m muteHost) update.Asker { return cutHost{m} },
	} {
		ctx, stop := context.WithCancelCause(context.Background())
		_, err := update.Ask[int, int](ctx, host(muteHost{h, func() { stop(closing) }}), ref, add, 3)
		if !errors.Is(err, closing) || name == "in a read" && !errors.Is(err, errDriver) {
			t.Errorf("%s: Ask says %v, want why its ctx ended", name, err)
		}
	}
	h.ch <- []byte(`{"id":"x","body":1}`)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// The request was sent, and then nobody waits for the reply any more, for a reason that is
// marked permanent. The run may act on the request all the same.
func TestAskThatIsGivenUpIsNoNo(t *testing.T) {
	h, closing := newHost(), errors.New("the shop closes")
	done := start(t, h, cart, 1, "cart-2")
	ctx, stop := context.WithCancelCause(context.Background())
	_, err := update.Ask[int, int](ctx, muteHost{h, func() { stop(workflow.Permanent(closing)) }}, workflow.RunRef{Flow: "cart", ID: "cart-2"}, add, 3)
	if !errors.Is(err, closing) || workflow.IsPermanent(err) {
		t.Errorf("%v, permanent: %v; want why the ctx ended, and no no", err, workflow.IsPermanent(err))
	}
	h.ch <- []byte(`{"id":"x","body":1}`)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A host that cannot read ended generations makes Ask stop, never poll on.
func TestAskStopsWhereItCannotFollow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := movingHost()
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
	h := newHost()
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
		case <-h.saved:
		}
		if v, err = h.store.View(ctx, ref.ID); err != nil {
			return v, err
		}
	}
	b, err := h.store.Begin(ctx, journal.BeginRequest{Run: ref.ID, Operator: true, Now: time.Now()})
	if err != nil {
		return v, err
	}
	if _, err := h.store.Reset(ctx, ref.ID, b.Lease, journal.ResetRequest{From: journal.FromStart, Now: time.Now()}); err != nil {
		return v, err
	}
	return h.store.View(ctx, ref.ID)
}

// A reply that a reset sent to history ends the wait: the new attempt may
// never take the request again.
func TestAskStopsAtAReplyAResetEnded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h := newHost()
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

// earlyResetHost shows, in the first read after the send, a reset that ended the reply
// while it was still to be tried again, and then the run as it went on and answered.
type earlyResetHost struct {
	*host
	reads *int
}

func (h earlyResetHost) Export(ctx context.Context, ref workflow.RunRef) (journal.View, error) {
	v, err := h.store.View(ctx, ref.ID)
	if *h.reads++; *h.reads == 1 {
		return v, err
	}
	for err == nil && v.Status != journal.RunDone {
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case <-h.saved:
		}
		v, err = h.store.View(ctx, ref.ID)
	}
	i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return strings.HasPrefix(r.ID, "reply-") })
	if *h.reads > 2 || err != nil || i < 0 {
		return v, err
	}
	reply := v.Records[i]
	reply.Status, reply.Output = journal.StatusRetry, nil
	v.Status, v.Records = journal.RunRunning, slices.Delete(slices.Clone(v.Records), i, i+1)
	v.Past = []journal.Stretch{{Instance: v.Instance, Generation: v.Generation, Attempt: v.Attempt, Records: []journal.Record{reply}}}
	return v, nil
}

// A reply that was still in its retries when a reset ended it gave no answer: Ask waits
// for the one that the new attempt gives.
func TestAskWaitsWhenAResetEndedAReplyThatHadNotAnswered(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, reads := newHost(), 0
	done := start(t, h, cart, 1, "cart-1")
	got, err := update.Ask[int, int](ctx, earlyResetHost{h, &reads}, workflow.RunRef{Flow: "cart", ID: "cart-1"}, add, 3, update.Poll(time.Millisecond))
	if err != nil || got != 3 || reads != 3 {
		t.Errorf("answer %d, %v after %d reads, want 3 after 3", got, err, reads)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// askTwice is an action that asks the same request twice, as a try that runs
// again would.
type askTwice struct {
	h     *host
	ref   workflow.RunRef
	ended func() error // waits for the run's end
}

func (askTwice) Name() string { return "ask" }
func (a askTwice) Run(ctx context.Context, q int) ([]int, error) {
	var got []int
	for i := range 2 {
		if i == 1 { // the run has replied; let it end before the second try
			if err := a.ended(); err != nil {
				return nil, fmt.Errorf("the asked run: %w", err)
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
	h := newHost()
	done := start(t, h, cart, 1, "cart-1")
	ended := func() error { return <-done } // asked for once, between the two tries
	ref := workflow.RunRef{Flow: "cart", ID: "cart-1"}
	caller := workflow.Define("caller", func(ctx workflow.Ctx, q int) ([]int, error) {
		return workflow.Do(ctx, "ask", askTwice{h, ref, ended}, q)
	})
	got, err := workflow.RunInline(ctx, caller, 3, workflow.Store(newStore()), workflow.RunIDOf("caller-1"))
	if err != nil || len(got) != 2 || got[0] != 3 || got[1] != 3 {
		t.Fatalf("asked twice in one call: %v %v, want [3 3]", got, err)
	}
}

// onceHost drops a delivery whose id it has seen, as a run does while the
// generation that took it is kept.
type onceHost struct {
	allHost
	seen map[string]bool
}

func (h *onceHost) Deliver(ctx context.Context, ref workflow.RunRef, d workflow.Delivery) error {
	if d.ID != "" {
		if h.seen[d.ID] {
			return nil
		}
		h.seen[d.ID] = true
	}
	return h.allHost.Deliver(ctx, ref, d)
}

// askAgain asks once, then asks the same request again (a try that runs
// again) after the run continued as new.
type askAgain struct {
	h   update.Asker
	ref workflow.RunRef
}

func (askAgain) Name() string { return "ask" }
func (a askAgain) Run(ctx context.Context, q int) ([]int, error) {
	var got []int
	for range 2 {
		c, cancel := context.WithTimeout(ctx, 2*time.Second)
		r, err := update.Ask[int, int](c, a.h, a.ref, add, q, update.Poll(time.Millisecond))
		cancel()
		if err != nil {
			return got, err
		}
		got = append(got, r)
	}
	return got, nil
}

// A try that runs again after the run answered and continued as new finds
// the reply in the ended generation: the request is not sent again (its
// delivery id would be dropped) and Ask does not wait for a reply that never
// comes.
func TestAskInACallFindsAReplyInAnEndedGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := movingHost()
	done := start(t, h, ticket, 3, "ticket-3")
	ref := workflow.RunRef{Flow: "ticket", ID: "ticket-3"}
	caller := workflow.Define("caller", func(ctx workflow.Ctx, q int) ([]int, error) {
		return workflow.Do(ctx, "ask", askAgain{&onceHost{allHost{h}, map[string]bool{}}, ref}, q, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	})
	got, err := workflow.RunInline(ctx, caller, 5, workflow.Store(newStore()), workflow.RunIDOf("caller-3"))
	if err != nil || len(got) != 2 || got[0] != 50 || got[1] != 50 {
		t.Fatalf("asked again after a continue: %v %v, want [50 50]", got, err)
	}
	h.moved = false
	h.ch <- []byte(`{"id":"x","body":1}`)
	h.ch <- []byte(`{"id":"y","body":1}`)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Inside a call, a host that cannot read ended generations gets ErrNoReply
// for a run past its first generation, and no request is sent.
func TestAskInACallStopsWhereItCannotSeeEndedGenerations(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := movingHost()
	done := start(t, h, ticket, 2, "ticket-4")
	ref := workflow.RunRef{Flow: "ticket", ID: "ticket-4"}
	if got, err := update.Ask[int, int](ctx, allHost{h}, ref, add, 5, update.Poll(time.Millisecond)); err != nil || got != 50 {
		t.Fatalf("first: %d %v", got, err)
	}
	h.moved = false
	caller := workflow.Define("caller", func(ctx workflow.Ctx, q int) (int, error) {
		return workflow.Do(ctx, "ask", askOnce{h, ref}, q, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	})
	// The call saves Ask's error as text, so its message is what is checked.
	if _, err := workflow.RunInline(ctx, caller, 6, workflow.Store(newStore()), workflow.RunIDOf("caller-4")); err == nil || !strings.Contains(err.Error(), update.ErrNoReply.Error()) {
		t.Fatalf("got %v, want ErrNoReply", err)
	}
	// Nothing was sent: the run still waits for its next request.
	select {
	case h.ch <- []byte(`{"id":"x","body":1}`):
	case <-time.After(2 * time.Second):
		t.Fatal("the run took a request Ask should not have sent")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// askOnce asks once through a host without ExportAll.
type askOnce struct {
	h   *host
	ref workflow.RunRef
}

func (askOnce) Name() string { return "ask" }
func (a askOnce) Run(ctx context.Context, q int) (int, error) {
	c, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return update.Ask[int, int](c, a.h, a.ref, add, q, update.Poll(time.Millisecond))
}

// askNoted asks once and keeps the key of its call.
type askNoted struct {
	h   update.Asker
	ref workflow.RunRef
	key *string
}

func (askNoted) Name() string { return "ask" }
func (a askNoted) Run(ctx context.Context, q int) (int, error) {
	*a.key, _ = workflow.CallKey(ctx)
	return update.Ask[int, int](ctx, a.h, a.ref, add, q, update.Poll(time.Millisecond))
}

// A try may run again on a later release: it finds the reply only when the
// request inside a call has the same id there.
func TestARequestInACallKeepsItsID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := newHost()
	done := start(t, h, cart, 1, "cart-1")
	seen, key := map[string]bool{}, ""
	ask := askNoted{&onceHost{allHost{h}, seen}, workflow.RunRef{Flow: "cart", ID: "cart-1"}, &key}
	caller := workflow.Define("caller", func(ctx workflow.Ctx, q int) (int, error) { return workflow.Do(ctx, "ask", ask, q) })
	if _, err := workflow.RunInline(ctx, caller, 3, workflow.Store(newStore()), workflow.RunIDOf("caller-1")); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(key + "\x00\x00cart-1\x00\x00add\x003"))
	id := hex.EncodeToString(sum[:16]) // no flow in it: the id alone names the run
	if len(seen) != 1 || !seen["update-"+id] {
		t.Errorf("delivered as %v, want update-%s", seen, id)
	}
	v, err := h.store.View(ctx, "cart-1")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Kind == journal.KindRun && r.ID == "reply-"+id }) {
		t.Errorf("no reply-%s in %+v", id, v.Records)
	}
}

// noting is endsMeanwhile that keeps the delivery ids it was given.
type noting struct {
	endsMeanwhile
	ids *[]string
}

func (n noting) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	*n.ids = append(*n.ids, d.ID)
	return n.endsMeanwhile.Deliver(ctx, to, d)
}

// Equal questions of one call to two runs are two requests, also when the runs are named
// by their keys. A ref with an id names one run, whatever its key and its flow say.
func TestRequestsInACallToTwoRunsHaveTwoIDs(t *testing.T) {
	refs := []workflow.RunRef{{Flow: "cart", Key: "a"}, {Flow: "cart", Key: "b"}, {Flow: "cart", ID: "a"}, {Flow: "cart", Key: "a"}, {Flow: "cart", ID: "a", Key: "b"}, {ID: "a"}}
	var ids []string
	caller := workflow.Define("caller", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "ask", func(ctx context.Context) (int, error) {
			for _, to := range refs {
				if _, err := update.Ask[int, int](ctx, noting{ids: &ids}, to, add, 3); !errors.Is(err, update.ErrNoReply) {
					return 0, err
				}
			}
			return len(refs), nil
		})
	})
	if n, err := workflow.RunInline(t.Context(), caller, 1, workflow.Store(newStore()), workflow.RunIDOf("caller-1")); err != nil || n != len(refs) {
		t.Fatal(n, err)
	}
	if len(ids) != 6 || ids[0] == ids[1] || ids[0] == ids[2] || ids[1] == ids[2] || ids[3] != ids[0] || ids[4] != ids[2] || ids[5] != ids[2] {
		t.Errorf("the requests to %v have the ids %v", refs, ids)
	}
}

// endsMeanwhile is a host whose run ends between the look of Ask and its send.
type endsMeanwhile struct{ update.Asker }

func (endsMeanwhile) Export(context.Context, workflow.RunRef) (journal.View, error) {
	return journal.View{Run: "r", Status: journal.RunWaiting, Generation: 1}, nil
}

func (endsMeanwhile) Deliver(context.Context, workflow.RunRef, workflow.Delivery) error {
	return fmt.Errorf("%w: run r", workflow.ErrRunEnded)
}

// A run that ends just before the request reaches it gives no reply, like one that
// ended a moment earlier or later.
func TestAskOfARunThatEndsBeforeTheSend(t *testing.T) {
	sig := workflow.NewSignal[update.Request[int]]("add")
	_, err := update.Ask[int, int](t.Context(), endsMeanwhile{}, workflow.RunRef{ID: "r"}, sig, 1)
	if !errors.Is(err, update.ErrNoReply) || !errors.Is(err, workflow.ErrRunEnded) {
		t.Fatalf("%v, want ErrNoReply", err)
	}
}

// A reply that an older version of the flow gave lacks a field that its reader now marks
// as required: Ask says so, and gives no zero in its place.
func TestAskRefusesAReplyWithoutARequiredField(t *testing.T) {
	type before struct {
		ID string `json:"id"`
	}
	type now struct {
		ID    string `json:"id"`
		Cents int    `json:"cents" workflow:"required"`
	}
	price := workflow.Define("price", func(ctx workflow.Ctx, _ int) (int, error) {
		req, err := workflow.Wait(ctx, "ask", add)
		if err != nil {
			return 0, err
		}
		_, err = update.Reply(ctx, req, func(context.Context, int) (before, error) { return before{ID: "p"}, nil })
		return 0, err
	}, workflow.Accepts(add))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := newHost()
	done := start(t, h, price, 1, "price-1")
	got, err := update.Ask[int, now](ctx, h, workflow.RunRef{Flow: "price", ID: "price-1"}, add, 1, update.Poll(time.Millisecond))
	if !errors.Is(err, workflow.ErrDecode) || !strings.Contains(err.Error(), "required field cents is missing") {
		t.Fatalf("ask: %+v, %v", got, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// pastHost shows a run in its first generation until a request came, and then in its
// third. The first was reset after it had replied, and its next attempt replied anew.
type pastHost struct {
	*host
	reply string // the id of the reply, once the request came
}

func (h *pastHost) Deliver(_ context.Context, _ workflow.RunRef, d workflow.Delivery) error {
	var q update.Request[int]
	err := json.Unmarshal(d.Payload, &q)
	h.reply = "reply-" + q.ID
	return err
}

func (h *pastHost) Export(ctx context.Context, ref workflow.RunRef) (journal.View, error) {
	vs, err := h.ExportAll(ctx, ref)
	return vs[0], err
}

func (h *pastHost) ExportAll(_ context.Context, ref workflow.RunRef) ([]journal.View, error) {
	if h.reply == "" {
		return []journal.View{{Run: ref.ID, Generation: 1, Attempt: 1, Status: journal.RunWaiting}}, nil
	}
	said := func(answer string) []journal.Record {
		return []journal.Record{{Key: h.reply + "#0", ID: h.reply, Kind: journal.KindRun, Status: journal.StatusDone, Output: []byte(answer)}}
	}
	reset := journal.Stretch{Generation: 1, Attempt: 1, Records: said("1")}
	last := journal.Stretch{Generation: 1, Attempt: 2, Records: said("2"), Continued: true}
	return []journal.View{
		{Run: ref.ID, Generation: 3, Attempt: 1, Status: journal.RunWaiting, Past: []journal.Stretch{reset, last, {Generation: 2, Attempt: 1, Continued: true}}},
		{Run: ref.ID, Generation: 2, Attempt: 1, Status: journal.RunContinued},
		{Run: ref.ID, Generation: 1, Attempt: 2, Status: journal.RunContinued, Records: last.Records, Past: []journal.Stretch{reset}},
	}, nil
}

// A reply that a reset ended does not hide the one that the next attempt gave, when the run
// has gone on to later generations since.
func TestAskFindsTheReplyAfterTheResetOfAnEndedGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := update.Ask[int, int](ctx, &pastHost{host: newHost()}, workflow.RunRef{Flow: "cart", ID: "r"}, add, 3, update.Poll(time.Millisecond))
	if err != nil || got != 2 {
		t.Fatalf("%d, %v; want 2, the answer of the attempt that stands", got, err)
	}
}
