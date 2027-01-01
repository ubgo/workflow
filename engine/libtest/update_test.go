package libtest_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	workflow "github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/update"
)

// add, cart and ticket are the update package's own test flows, copied here
// so these tests run the same flows on the engine.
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

// engineRig is the real engine on the memory backend, both on one fake clock,
// with a worker for cart and ticket running until the test ends. moved gets one
// for each generation a run left.
func engineRig(t *testing.T, opts ...engine.Option) (ctx context.Context, eng *engine.Engine, moved <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	fk := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
	next := make(chan struct{}, 9)
	watch := engine.Observe(func(o journal.Observed) {
		if o.Status == journal.RunContinued {
			next <- struct{}{}
		}
	})
	opts = append([]engine.Option{engine.Clock(fk), engine.Poll(10 * time.Millisecond), watch}, opts...)
	eng = engine.New(memory.New(memory.WithClock(fk)), opts...)
	w := eng.Worker()
	if err := w.Register(cart, ticket); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	})
	return ctx, eng, next
}

// movedEngine is the engine as an Asker whose Deliver returns only once the
// run has left its generation, so Ask meets a run that continued as new (the
// timing the test host's moved gives) without racing the worker.
type movedEngine struct {
	history.Host
	moved <-chan struct{} // the run continued as new
}

func (e movedEngine) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	if err := e.Host.Deliver(ctx, to, d); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-e.moved:
		return nil
	}
}

// TestAskOnTheEngine: on the real engine, a flow that replies and ends gives
// Ask its reply.
func TestAskOnTheEngine(t *testing.T) {
	ctx, eng, _ := engineRig(t)
	h, err := cart.Start(ctx, eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	got, err := update.Ask[int, int](ctx, history.Of(eng), h.Ref(), add, 4, update.Poll(time.Millisecond))
	if err != nil || got != 4 {
		t.Fatalf("ask: %d %v, want 4", got, err)
	}
	if out, err := h.Result(ctx); err != nil || out != 4 {
		t.Fatalf("the run: %d %v, want 4", out, err)
	}
}

// TestAskOnTheEngineAfterContinueAsNew: on the real engine, a flow that
// replies and then continues as new in the same pass leaves its reply in the
// generation it ended, and Ask reads it there through history.All.
func TestAskOnTheEngineAfterContinueAsNew(t *testing.T) {
	ctx, eng, moved := engineRig(t)
	h, err := ticket.Start(ctx, eng, 2)
	if err != nil {
		t.Fatal(err)
	}
	got, err := update.Ask[int, int](ctx, movedEngine{history.Of(eng), moved}, h.Ref(), add, 4, update.Poll(time.Millisecond))
	if err != nil || got != 40 {
		t.Fatalf("ask: %d %v, want 40", got, err)
	}
	// Only the ended generation holds a reply: the run waits in its next one.
	now, err := history.Read(ctx, eng.Backend(), h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if now.Generation != 2 || slices.ContainsFunc(now.Records, func(r journal.Record) bool { return r.Kind == journal.KindRun }) {
		t.Fatalf("the run is in generation %d with records %+v, want generation 2 and no reply", now.Generation, now.Records)
	}
}

// sealing is a codec that encrypts, with key as its one key.
func sealing(t *testing.T, id string, key byte) workflow.Codec {
	t.Helper()
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{
		Seal: []codec.Key{{ID: id, Secret: bytes.Repeat([]byte{key}, 32)}},
		Hash: []codec.Key{{ID: "h", Secret: bytes.Repeat([]byte{key + 1}, 32)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// On an engine that encrypts its payloads Ask gets its reply too, from the run's
// generation and from one that ended.
func TestAskOnAnEngineThatEncrypts(t *testing.T) {
	ctx, eng, moved := engineRig(t, engine.Codec(sealing(t, "k1", 1)))
	h, err := cart.Start(ctx, eng, 1, workflow.Key("alice"), workflow.Labels(map[string]string{"shop": "north"}))
	if err != nil {
		t.Fatal(err)
	}
	got, err := update.Ask[int, int](ctx, history.Of(eng), h.Ref(), add, 4, update.Poll(time.Millisecond))
	if err != nil || got != 4 {
		t.Fatalf("ask: %d %v, want 4", got, err)
	}
	long, err := ticket.Start(ctx, eng, 2, workflow.Key("bob"))
	if err != nil {
		t.Fatal(err)
	}
	got, err = update.Ask[int, int](ctx, movedEngine{history.Of(eng), moved}, long.Ref(), add, 4, update.Poll(time.Millisecond))
	if err != nil || got != 40 {
		t.Fatalf("ask of a run that went on in a new generation: %d %v, want 40", got, err)
	}
}

// countsSends is an engine that counts what is sent through it.
type countsSends struct {
	history.Host
	sent int
}

func (c *countsSends) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	c.sent++
	return c.Host.Deliver(ctx, to, d)
}

// A program that cannot read the replies of an encrypted run is told before it sends
// anything: the run would act on the request, and nobody would know the answer.
func TestAskSendsNothingWhenTheReplyCouldNotBeRead(t *testing.T) {
	ctx, eng, _ := engineRig(t, engine.Codec(sealing(t, "k1", 1)))
	h, err := cart.Start(ctx, eng, 1, workflow.Key("alice"))
	if err != nil {
		t.Fatal(err)
	}
	hostOf := func(c ...engine.Option) *countsSends {
		return &countsSends{Host: history.Of(engine.New(eng.Backend(), c...))}
	}
	whole := func(h *countsSends) update.Asker { return h }
	bare := func(h *countsSends) update.Asker { return struct{ update.Asker }{h} }
	for name, c := range map[string]struct {
		host  *countsSends
		wrap  func(*countsSends) update.Asker
		wants error
	}{
		"no codec":                  {hostOf(), whole, workflow.ErrDecode},
		"another key":               {hostOf(engine.Codec(sealing(t, "k2", 7))), whole, workflow.ErrDecode},
		"a host that opens nothing": {&countsSends{Host: history.Of(eng)}, bare, workflow.ErrUnsupported},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := update.Ask[int, int](ctx, c.wrap(c.host), h.Ref(), add, 4)
			if !errors.Is(err, c.wants) || !strings.Contains(err.Error(), "nothing was sent") {
				t.Errorf("%v, want %v and that nothing was sent", err, c.wants)
			}
			if c.host.sent != 0 {
				t.Errorf("%d requests were sent", c.host.sent)
			}
		})
	}
}

// A run that began before encryption was turned on has a plain input. What it saved
// since tells that its replies are encrypted.
func TestAskSeesThatEncryptionWasTurnedOn(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	be := memory.New()
	plain := engine.New(be)
	h, err := cart.Start(ctx, plain, 2)
	if err != nil {
		t.Fatal(err)
	}
	sealed := engine.New(be, engine.Codec(sealing(t, "k1", 1))) // the deploy
	w := sealed.Worker()
	if err := w.Register(cart); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	defer func() { cancel(); <-done }()
	if got, err := update.Ask[int, int](ctx, history.Of(sealed), h.Ref(), add, 4, update.Poll(time.Millisecond)); err != nil || got != 4 {
		t.Fatalf("ask: %d %v, want 4", got, err)
	}
	page := &countsSends{Host: history.Of(plain)}
	_, err = update.Ask[int, int](ctx, page, h.Ref(), add, 5)
	if !errors.Is(err, workflow.ErrDecode) || page.sent != 0 {
		t.Fatalf("%v with %d requests sent, want ErrDecode and none", err, page.sent)
	}
}

// awayKeys is a codec whose key service does not answer the first times it is asked
// to open the reply of a run.
type awayKeys struct {
	workflow.Codec
	away atomic.Int32
}

func (c *awayKeys) Unmarshal(ctx context.Context, info workflow.CodecInfo, b []byte, v any) error {
	if info.Payload == journal.PayloadOutput && strings.HasPrefix(info.Key, "reply-") && c.away.Add(-1) >= 0 {
		return fmt.Errorf("the key service: %w", context.DeadlineExceeded)
	}
	return c.Codec.Unmarshal(ctx, info, b, v)
}

// heardBy is an engine of another process, over a store that tells the workers of eng what was
// sent. Memory tells nobody, and with a clock that stands still no poll finds it.
type heardBy struct {
	history.Host
	eng *engine.Engine
}

func (h heardBy) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	defer h.eng.Wake()
	return h.Host.Deliver(ctx, to, d)
}

// While the key service does not answer Ask looks again, since the reply is there.
func TestAskWaitsForTheKeyService(t *testing.T) {
	sealed := sealing(t, "k1", 1)
	ctx, eng, _ := engineRig(t, engine.Codec(sealed))
	h, err := cart.Start(ctx, eng, 1, workflow.Key("alice"))
	if err != nil {
		t.Fatal(err)
	}
	keys := &awayKeys{Codec: sealed}
	keys.away.Store(3)
	page := heardBy{history.Of(engine.New(eng.Backend(), engine.Codec(keys))), eng}
	if err := eng.Idle(ctx); err != nil { // the worker rests when the request comes
		t.Fatal(err)
	}
	got, err := update.Ask[int, int](ctx, page, h.Ref(), add, 4, update.Poll(time.Millisecond))
	if err != nil || got != 4 {
		t.Fatalf("ask: %d %v, want 4", got, err)
	}
	if left := keys.away.Load(); left >= 0 {
		t.Fatalf("the key service was away for %d more times: the test proves nothing", left+1)
	}
}

var closing = workflow.NewSignal[bool]("closing")

// A flow that answers each request it takes, and ends at some moment while many ask: an
// Ask that says ErrNoReply about the run that is done was never acted on, and each reply
// was worked out once.
func TestNoReplyOfADoneRunWasNeverActedOn(t *testing.T) {
	ctx, eng, _ := engineRig(t)
	const askers = 5
	var acted [askers + 2][askers]atomic.Int32
	desk := workflow.Define("desk", func(ctx workflow.Ctx, round int) (int, error) {
		for n := 0; ; n++ {
			over, err := workflow.Select(ctx, "next",
				workflow.On(add, func(ctx workflow.Ctx, r update.Request[int]) (bool, error) {
					_, err := update.Reply(ctx, r, func(_ context.Context, who int) (int, error) {
						acted[round][who].Add(1)
						return who, nil
					})
					return false, err
				}),
				workflow.On(closing, func(workflow.Ctx, bool) (bool, error) { return true, nil }))
			if err != nil || over {
				return n, err
			}
		}
	}, workflow.Accepts(add, closing))
	w := eng.Worker()
	if err := w.Register(desk); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- w.Start(ctx) }()
	replies, none := 0, 0
	for round := range acted { // the end is sent before the first of them, between two, or after the last
		h, err := desk.Start(ctx, eng, round)
		if err != nil {
			t.Fatal(err)
		}
		end := func() {
			if err := workflow.Send(ctx, eng, h.Ref(), closing, true); err != nil && !errors.Is(err, workflow.ErrRunEnded) {
				t.Error(err)
			}
		}
		var all sync.WaitGroup
		var errs [askers]error
		for who := range askers {
			if who == round {
				end()
			}
			all.Add(1)
			go func() {
				defer all.Done()
				_, errs[who] = update.Ask[int, int](ctx, history.Of(eng), h.Ref(), add, who, update.Poll(time.Millisecond))
			}()
		}
		if round == askers {
			end()
		}
		all.Wait()
		if round > askers { // every one has its reply
			end()
		}
		if _, err := h.Result(ctx); err != nil {
			t.Fatal(err)
		}
		for who, err := range errs {
			switch n := acted[round][who].Load(); {
			case err == nil && n == 1:
				replies++
			case errors.Is(err, update.ErrNoReply) && n == 0:
				none++
			default:
				t.Errorf("round %d, asker %d: %v, and the flow acted %d times", round, who, err, n)
			}
		}
	}
	t.Logf("%d replies, %d times none", replies, none)
	if replies == 0 || none == 0 {
		t.Errorf("setting: %d replies and %d times none, want some of each", replies, none)
	}
	if err := errors.Join(w.Drain(ctx), <-ended); err != nil {
		t.Error(err)
	}
}

// twice is an action that asks one question two times, as a try that runs again does.
type twice struct {
	h       update.Asker
	ref     workflow.RunRef
	between func() error
	second  *error
}

func (twice) Name() string { return "ask.twice" }
func (a twice) Run(ctx context.Context, q int) (int, error) {
	first, err := update.Ask[int, int](ctx, a.h, a.ref, add, q, update.Poll(time.Millisecond))
	if err != nil {
		return 0, err
	}
	if err := a.between(); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, *a.second = update.Ask[int, int](ctx, a.h, a.ref, add, q, update.Poll(time.Millisecond))
	return first, nil
}

// A child answers, in its second generation or in its first before it goes on. Then a reset
// of its parent starts it again from the first one, without the signals. It keeps the id of the
// request and never takes it again, so the next try of the same Ask ends at once.
func TestAskOfAChildThatStartedAgainSaysNoReply(t *testing.T) {
	proceed := workflow.NewSignal[int]("proceed")
	for name, answersIn := range map[string]int{"in its first generation": 1, "in its second generation": 2} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			eng := engine.New(memory.New(), engine.Poll(5*time.Millisecond))
			var kid workflow.Flow[int, int]
			kid = workflow.Define("kid", func(ctx workflow.Ctx, gen int) (int, error) {
				if _, err := workflow.Wait(ctx, "proceed", proceed); err != nil {
					return 0, err
				}
				if gen == answersIn {
					req, err := workflow.Wait(ctx, "add", add)
					if err != nil {
						return 0, err
					}
					if _, err := update.Reply(ctx, req, func(_ context.Context, q int) (int, error) { return q * 10, nil }); err != nil {
						return 0, err
					}
				}
				if gen == 1 {
					return 0, kid.ContinueAsNew(ctx, 2)
				}
				return gen, nil
			}, workflow.Accepts(proceed, add))
			parent := workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "kid", kid, 1) })
			w := eng.Worker()
			if err := w.Register(kid, parent); err != nil {
				t.Fatal(err)
			}
			ended := make(chan error, 1)
			go func() { ended <- w.Start(ctx) }()
			defer func() { cancel(); <-ended }()
			run, err := parent.Start(ctx, eng, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := eng.Idle(ctx); err != nil {
				t.Fatal(err)
			}
			h := history.Of(eng)
			view, err := h.Export(ctx, run.Ref())
			if err != nil || len(view.Children) != 1 {
				t.Fatalf("the parent has the children %v, %v", view.Children, err)
			}
			ref := workflow.RunRef{Flow: "kid", ID: view.Children[0].Run}
			step := func() error {
				return errors.Join(workflow.Send(ctx, eng, ref, proceed, 0), eng.Idle(ctx))
			}
			for range answersIn { // it waits for the request then
				if err := step(); err != nil {
					t.Fatal(err)
				}
			}
			var second error
			ask := twice{h: h, ref: ref, second: &second, between: func() error {
				if answersIn == 1 {
					if err := step(); err != nil {
						return err
					}
				}
				if _, err := run.Result(ctx); err != nil {
					return err
				}
				if err := eng.Reset(ctx, run.Ref(), journal.ResetRequest{From: "kid#0", DropSignals: true}); err != nil {
					return err
				}
				if err := eng.Idle(ctx); err != nil {
					return err
				}
				v, err := h.Export(ctx, ref)
				if err == nil && (v.Generation != 1 || v.Status != journal.RunWaiting || len(v.Past) != 2) {
					err = fmt.Errorf("the child is %s in generation %d with %d stretches; want it waiting in its first, with 2", v.Status, v.Generation, len(v.Past))
				}
				return err
			}}
			asker := workflow.Define("asker", func(ctx workflow.Ctx, q int) (int, error) {
				return workflow.Do(ctx, "ask", ask, q, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
			})
			if first, err := workflow.RunInline(ctx, asker, 5); err != nil || first != 50 {
				t.Fatalf("the first try: %d, %v", first, err)
			}
			if !errors.Is(second, update.ErrNoReply) {
				t.Errorf("the next try: %v, want ErrNoReply", second)
			}
		})
	}
}
