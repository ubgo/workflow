package journaltest

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
)

func onMemory(t *testing.T, fn func(s *suite)) {
	Harness{New: func(*testing.T) journal.InlineStore { return journal.NewMemoryJournal() }}.run(t, []suiteCase{{"memory", fn}})
}

type keysDown struct{}

func (keysDown) Error() string   { return "key service down" }
func (keysDown) Temporary() bool { return true }

func testCodec(t *testing.T, seal ...string) workflow.Codec {
	var k codec.Keys
	for _, id := range seal {
		k.Seal = append(k.Seal, codec.Key{ID: id, Secret: []byte(strings.Repeat(id[:1], 32))})
	}
	k.Hash = []codec.Key{{ID: "h1", Secret: []byte(strings.Repeat("H", 32))}}
	c, err := codec.Encrypted(codec.JSON(), k)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// hookedCodec is an encrypting codec whose sealing can be made to fail or wait.
type hookedCodec struct {
	workflow.Codec
	seal func(i workflow.CodecInfo) error
	name string
}

func (h *hookedCodec) Name() string {
	if h.name != "" {
		return h.name
	}
	return h.Codec.Name()
}

func (h *hookedCodec) Marshal(ctx context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if h.seal != nil {
		if err := h.seal(i); err != nil {
			return nil, err
		}
	}
	return h.Codec.Marshal(ctx, i, v)
}

// A call that has returned is saved before the pass gives its run back, however
// slow the codec is: nobody makes it again.
func TestAFinishedCallIsSavedBeforeAGiveBack(t *testing.T) {
	onMemory(t, func(s *suite) {
		sealing, refused := make(chan struct{}), make(chan struct{})
		out := true
		c := &hookedCodec{Codec: testCodec(t, "k1")}
		c.seal = func(i workflow.CodecInfo) error {
			switch {
			case !out:
			case i.Key == "sms#0" && i.Payload == journal.PayloadOutput:
				close(sealing)
				<-refused
				outlast(grace) // a slow key service, longer than the grace
			case i.Key == "x#0":
				return keysDown{}
			}
			return nil
		}
		s.store = journal.WithCodec(s.store, c)
		fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
			if out {
				defer close(refused)
			}
			b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "sms", s.plain("sms"), "hello") })
			<-sealing
			if _, err := do(ctx, "x", s.keyed("x"), "1"); err != nil {
				return "", err
			}
			return b.Get(ctx)
		})
		if _, err := inline(s, fl, "r", "1"); !errors.Is(err, keysDown{}) {
			t.Fatalf("the first pass: %v", err)
		}
		out, sealing = false, make(chan struct{})
		close(sealing)
		done(s, fl, "r", "1")
		if n := s.world.count("sms hello"); n != 1 {
			t.Errorf("%d messages sent, with no retry policy and no crash", n)
		}
	})
}

// A codec that is down when a flow reports its progress fails nothing.
func TestProgressWithoutItsCodec(t *testing.T) {
	onMemory(t, func(s *suite) {
		blip := true
		c := &hookedCodec{Codec: testCodec(t, "k1")}
		c.seal = func(i workflow.CodecInfo) error {
			if blip && i.Key == "" && i.Payload == journal.PayloadOutput {
				blip = false
				return keysDown{}
			}
			return nil
		}
		s.store = journal.WithCodec(s.store, c)
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			var g saga
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			g.did(ctx, "refund", s.keyed("refund"), in)
			if err := workflow.Progress(ctx, "charged"); err != nil {
				return "", g.back(ctx, err)
			}
			return "shipped", nil
		})
		if out, err := inline(s, fl, "o", "7"); err != nil || out != "shipped" {
			t.Errorf("%q %v", out, err)
		}
		if s.world.count("refund 7") != 0 {
			t.Errorf("a temporary codec failure refunded a good order")
		}
	})
}

// A store with an encrypting codec holds no piece of a payload in its errors.
func TestSavedErrorsQuoteNoPayload(t *testing.T) {
	leaks := func(s *suite, secret string) {
		if d := s.dump("r"); strings.Contains(d, secret) {
			var v journal.View
			_ = json.Unmarshal([]byte(d), &v)
			t.Errorf("%q is in the encrypted store in plain: %v", secret, v.Err)
		}
	}
	t.Run("the keys of a map", func(t *testing.T) {
		onMemory(t, func(s *suite) {
			s.store = journal.WithCodec(s.store, testCodec(t, "k1"))
			fl := func(n int) workflow.Flow[int, int] {
				return workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
					if _, err := workflow.Do(ctx, "pay", payAny{}, any(map[string]int{"alice@example.com": n})); err != nil {
						return 0, err
					}
					return workflow.Wait(ctx, "w", workflow.NewSignal[int]("go"))
				}, workflow.Accepts(workflow.NewSignal[int]("go")))
			}
			_, _ = inline(s, fl(1), "r", 1)
			leaks(s, "alice@example.com")
			if _, err := inline(s, fl(2), "r", 1); !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), "the value changed") {
				t.Errorf("%v", err)
			}
			leaks(s, "alice@example.com")
		})
	})
	t.Run("the fields of a struct are the type's, and named", func(t *testing.T) {
		onMemory(t, func(s *suite) {
			s.store = journal.WithCodec(s.store, testCodec(t, "k1"))
			type card struct{ Holder, City string }
			fl := func(c card) workflow.Flow[int, int] {
				return workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
					if _, err := workflow.Do(ctx, "pay", payCard[card]{}, c); err != nil {
						return 0, err
					}
					return workflow.Wait(ctx, "w", workflow.NewSignal[int]("go"))
				}, workflow.Accepts(workflow.NewSignal[int]("go")))
			}
			_, _ = inline(s, fl(card{"alice", "acme"}), "r", 1)
			if _, err := inline(s, fl(card{"alice", "widgets"}), "r", 1); err == nil || !strings.Contains(err.Error(), "fields City)") {
				t.Errorf("%v", err)
			}
			leaks(s, "widgets")
		})
	})
	t.Run("a value of another type", func(t *testing.T) {
		onMemory(t, func(s *suite) {
			s.store = journal.WithCodec(s.store, testCodec(t, "k1"))
			type was struct{ Born string }
			type now struct{ Born time.Time }
			sig := workflow.NewSignal[int]("go")
			_, _ = inline(s, workflow.Define("f", func(ctx workflow.Ctx, _ was) (int, error) {
				return workflow.Wait(ctx, "w", sig)
			}, workflow.Accepts(sig)), "r", was{"12 May 1980"})
			leaks(s, "12 May 1980")
			b, err := s.store.Begin(context.Background(), journal.BeginRequest{Run: "r", Operator: true})
			if err != nil {
				t.Fatal(err)
			}
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ now) (int, error) { return workflow.Wait(ctx, "w", sig) }, workflow.Accepts(sig))
			res := fl.Pass(context.Background(), journal.PassRequest{Run: "r", Lease: b.Lease, Journal: s.store, Begun: b, Codec: journal.CodecOf(s.store)})
			if res.End != journal.PassChanged || !strings.Contains(res.Err.Error(), "12 May 1980") || strings.Contains(res.Saved.Msg, "12 May 1980") {
				t.Errorf("%s: %v, saved as %s", res.End, res.Err, res.Saved.Msg)
			}
		})
	})
}

// An input sealed by a later host than the one that made the record is saved
// under its name.
func TestInputNamesTheCodecThatSealedIt(t *testing.T) {
	onMemory(t, func(s *suite) {
		mem := s.store
		bad := &hookedCodec{Codec: testCodec(t, "k1"), name: "old", seal: func(i workflow.CodecInfo) error {
			if i.Key == "x#0" {
				return errors.New("refused")
			}
			return nil
		}}
		fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
			return do(ctx, "x", s.keyed("x"), "1", attempts(3))
		})
		ctx := context.Background()
		s.store = journal.WithCodec(mem, bad)
		b, err := s.store.Begin(ctx, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte(`"1"`), InputFP: "", KeyHash: "sha256"})
		if err != nil {
			t.Fatal(err)
		}
		pass := func(b journal.Begun) {
			res := fl.Pass(ctx, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: s.store, Begun: b, Codec: journal.CodecOf(s.store), Now: s.clock.Now()})
			if _, err := s.store.Settle(ctx, b.Lease, res.Settlement("r", s.clock.Now())); err != nil {
				t.Fatal(err)
			}
		}
		pass(b)
		s.clock.Advance(time.Hour)
		good := testCodec(t, "k1")
		s.store = journal.WithCodec(mem, good)
		if b, err = s.store.Begin(ctx, journal.BeginRequest{
			Run:     "r",
			Flow:    "f",
			Version: 1,
			Input:   []byte(`"1"`),
			KeyHash: "sha256",
			Now:     s.clock.Now(),
		}); err != nil {
			t.Fatal(err)
		}
		pass(b)
		r := s.record("r", "x#0")
		if r.Codec != good.Name() {
			t.Errorf("x#0 is %s, its input was sealed by %q and is saved as %q", r.Status, good.Name(), r.Codec)
		}
	})
}

type payAny struct{}

func (payAny) Name() string                          { return "any" }
func (payAny) Run(context.Context, any) (int, error) { return 1, nil }

type payCard[T any] struct{}

func (payCard[T]) Name() string                        { return "card" }
func (payCard[T]) Run(context.Context, T) (int, error) { return 1, nil }

type apiToken string

func (apiToken) WorkflowSecret() {}

type apiError struct{ Token apiToken }

func (*apiError) Error() string { return "api refused" }

// Of a registered error that holds a secret only the code is kept.
func TestSecretInAnErrorType(t *testing.T) {
	onMemory(t, func(s *suite) {
		codes := workflow.NewErrorCodes()
		if err := workflow.RegisterErrorType[*apiError](codes, "api/refused"); err != nil {
			t.Fatal(err)
		}
		s.store = journal.WithCodec(s.store, testCodec(t, "k1"))
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Run(ctx, "x", func(context.Context) (int, error) { return 0, &apiError{"hunter2"} })
		})
		_, _ = inline(s, fl, "r", 1, workflow.WithErrors(codes))
		if e := s.record("r", "x#0").Err; e.Type != nil || e.Code != "api/refused" || strings.Contains(s.dump("r"), "hunter2") {
			t.Errorf("saved as %q %s", e.Code, e.Type)
		}
	})
}

// outlast returns once two passes with the grace d, stopped now, have waited it
// out and given their branch up: a pass stopped before has had that long by
// then too.
func outlast(d time.Duration) {
	never := make(chan struct{})
	defer close(never)
	for range 2 {
		ctx, stop := context.WithCancel(context.Background())
		_, _ = workflow.RunInline(ctx, workflow.Define("reference", func(ctx workflow.Ctx, _ int) (int, error) {
			workflow.Go(ctx, func(workflow.Ctx) (int, error) { <-never; return 0, nil })
			stop()
			return 0, nil
		}), 0, workflow.Grace(d))
	}
}

// slowSMS is a text message that takes longer than the pass's grace.
type slowSMS struct{ s *suite }

func (slowSMS) Name() string { return "sms" }
func (a slowSMS) Run(ctx context.Context, in string) (string, error) {
	out, err := a.s.world.call(ctx, "sms", in, false)
	outlast(grace) // longer than the grace
	return out, err
}

// startsLate is a call whose input is still being sealed when the pass ends.
func startsLate(t *testing.T, stop bool) {
	onMemory(t, func(s *suite) {
		out, reached, ended := true, make(chan struct{}), make(chan struct{})
		c := &hookedCodec{Codec: testCodec(t, "k1")}
		slow := func() {
			close(reached)
			<-ended
			outlast(grace / 10) // by now the pass has looked for calls in flight, found none, and waits out its grace
		}
		c.seal = func(i workflow.CodecInfo) error {
			switch {
			case !out:
			case i.Key == "sms#0" && i.Payload == journal.PayloadInput:
				slow()
			case i.Key == "x#0" && !stop:
				return keysDown{}
			}
			return nil
		}
		s.store = journal.WithCodec(s.store, c)
		ctx, cancel := context.WithCancel(context.Background())
		fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
			if out {
				defer close(ended) // the body has unwound: the pass is over for every new call
			}
			b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, "sms", slowSMS{s}, "hello") })
			<-reached
			if stop && out {
				cancel()
			}
			if _, err := do(ctx, "x", s.keyed("x"), "1"); err != nil {
				return "", err
			}
			return b.Get(ctx)
		})
		if _, err := workflow.RunInline(ctx, fl, "1", s.options("r", nil)...); !errors.Is(err, keysDown{}) && !errors.Is(err, context.Canceled) {
			t.Fatalf("the first pass: %v", err)
		}
		cancel()
		out = false
		done(s, fl, "r", "1")
		if n := s.world.count("sms hello"); n != 1 {
			t.Errorf("%d messages sent, with no retry policy and no crash", n)
		}
	})
}

// TestNoCallStartsAfterThePassEnded: the next pass makes the call, and so this
// one must not.
func TestNoCallStartsAfterThePassEnded(t *testing.T) {
	t.Run("the run is given back", func(t *testing.T) { startsLate(t, false) })
	t.Run("the pass is stopped", func(t *testing.T) { startsLate(t, true) })
}

// TestSecretInAMapNamesNoKey: the key of a map is a payload too.
func TestSecretInAMapNamesNoKey(t *testing.T) {
	onMemory(t, func(s *suite) {
		s.store = journal.WithCodec(s.store, testCodec(t, "k1"))
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			_, err := workflow.Do(ctx, "pay", payCard[map[string]apiToken]{}, map[string]apiToken{"alice@example.com": "x"})
			return 0, err
		})
		_, err := inline(s, fl, "r", 1)
		if err == nil || strings.Contains(s.dump("r"), "alice@example.com") {
			t.Errorf("%v; saved: %+v", err, s.view("r").Err)
		}
	})
}

// TestAPayloadThatDoesNotOpenSaysSo: the code is not at fault, and no type is.
func TestAPayloadThatDoesNotOpenSaysSo(t *testing.T) {
	onMemory(t, func(s *suite) {
		mem := s.store
		s.store = journal.WithCodec(mem, testCodec(t, "k1"))
		sig := workflow.NewSignal[int]("go")
		fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (int, error) { return workflow.Wait(ctx, "w", sig) }, workflow.Accepts(sig))
		_, _ = inline(s, fl, "r", "1")
		b, err := testCodec(t, "k1").Marshal(context.Background(), workflow.CodecInfo{Run: "another"}, 5)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mem.Deliver(context.Background(), "r", journal.Record{ID: "go", Output: b, Codec: testCodec(t, "k1").Name(), At: s.clock.Now()}); err != nil {
			t.Fatal(err)
		}
		_, _ = inline(s, fl, "r", "1")
		if !strings.Contains(s.view("r").Err.Msg, "does not open") {
			t.Errorf("the saved error hides why: %s", s.view("r").Err.Msg)
		}
	})
}
