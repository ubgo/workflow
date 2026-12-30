package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// away is the error of a key service that is down for a while.
type away struct{}

func (away) Error() string   { return "key service away" }
func (away) Temporary() bool { return true }

// awayCodec fails the first two times that hit says so.
type awayCodec struct {
	journal.Codec
	failed atomic.Int32
	hit    func(seal bool, i journal.CodecInfo) bool
}

func (c *awayCodec) Marshal(ctx context.Context, i journal.CodecInfo, v any) ([]byte, error) {
	if c.hit(true, i) && c.failed.Add(1) <= 2 {
		return nil, away{}
	}
	return c.Codec.Marshal(ctx, i, v)
}

func (c *awayCodec) Unmarshal(ctx context.Context, i journal.CodecInfo, b []byte, v any) error {
	if c.hit(false, i) && c.failed.Add(1) <= 2 {
		return away{}
	}
	return c.Codec.Unmarshal(ctx, i, b, v)
}

// settles passes on what the engine settles.
type settles struct {
	*memory.Backend
	sent chan journal.Settlement
}

func (b settles) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	b.sent <- s
	return b.Backend.Settle(ctx, l, s)
}

// A pass that a codec outage ended gives its run back for GiveBackDelay, so the
// outage does not run it in circles.
func TestACodecOutageWaitsTheGiveBackDelay(t *testing.T) {
	const delay = 50 * time.Millisecond
	for name, hit := range map[string]func(bool, journal.CodecInfo) bool{
		"the result is sealed": func(seal bool, i journal.CodecInfo) bool {
			return seal && i.Payload == journal.PayloadOutput && i.Key == ""
		},
		"a saved record is read": func(seal bool, i journal.CodecInfo) bool { return !seal && i.Key == "one#0" },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			be := settles{r.be, make(chan journal.Settlement, 64)}
			eng := engine.New(be, engine.Poll(5*time.Millisecond), engine.Log(r.log), engine.Codec(&awayCodec{Codec: codec.JSON(), hit: hit}), engine.GiveBackDelay(delay))
			fl := workflow.Define("outage", func(ctx workflow.Ctx, _ in) (out, error) {
				o, err := workflow.Run(ctx, "one", func(context.Context) (out, error) { return out{N: 1}, nil })
				if err != nil {
					return out{}, err
				}
				return o, workflow.Sleep(ctx, "nap", time.Millisecond)
			})
			r.worker(eng, defs(fl))
			h, err := fl.Start(r.ctx, eng, in{})
			if err != nil {
				t.Fatal(err)
			}
			if got, err := h.Result(r.ctx); err != nil || got.N != 1 {
				t.Fatalf("%v (%v)", got, err)
			}
			back := 0
			for len(be.sent) > 0 {
				if s := <-be.sent; s.Abandon {
					back++
					if wait := s.DueAt.Sub(s.Now); wait != delay {
						t.Errorf("given back for %s, want %s", wait, delay)
					}
				}
			}
			if back != 2 {
				t.Errorf("given back %d times, want 2", back)
			}
		})
	}
}

// ownKey is a host's codec that seals under the key of that host only, and
// cannot do it for one kind of payload while it is shut.
type ownKey struct {
	journal.Codec
	key  string
	shut func(journal.CodecInfo) bool
	hit  chan struct{}
}

func (c ownKey) Holds(need string) bool { return strings.HasSuffix(need, ":"+c.key) }

func (c ownKey) Marshal(ctx context.Context, i journal.CodecInfo, v any) ([]byte, error) {
	if c.shut != nil && c.shut(i) {
		select {
		case c.hit <- struct{}{}:
		default:
		}
		return nil, &journal.MissingKeyError{Need: "seal:" + c.key}
	}
	return c.Codec.Marshal(ctx, i, v)
}

// counted is an action that counts its tries.
type counted struct{ ran *atomic.Int32 }

func (counted) Name() string { return "counted" }

func (c counted) Run(context.Context, int) (int, error) { return int(c.ran.Add(1)), nil }

// A host whose key for sealing is gone gives the run back, and one that seals
// under another key ends it.
func TestAnotherHostSealsUnderItsOwnKey(t *testing.T) {
	for name, shut := range map[string]func(journal.CodecInfo) bool{
		"the result":     func(i journal.CodecInfo) bool { return i.Payload == journal.PayloadOutput && i.Key == "" },
		"a call's input": func(i journal.CodecInfo) bool { return i.Payload == journal.PayloadInput && i.Key == "one#0" },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			var ran atomic.Int32
			fl := workflow.Define("sealed", func(ctx workflow.Ctx, _ in) (int, error) { return workflow.Do(ctx, "one", counted{&ran}, 1) })
			host := func(c ownKey) *engine.Engine {
				c.Codec = codec.JSON()
				return engine.New(r.be, engine.Poll(5*time.Millisecond), engine.Log(r.log), engine.Codec(c), engine.GiveBackDelay(20*time.Millisecond))
			}
			hit := make(chan struct{}, 1)
			first := host(ownKey{key: "kA", shut: shut, hit: hit})
			h, err := fl.Start(r.ctx, first, in{})
			if err != nil {
				t.Fatal(err)
			}
			w := first.Worker()
			if err := w.Register(fl); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- w.Start(r.ctx) }()
			recv(t, hit, "the first host to fail")
			if err := errors.Join(w.Drain(r.ctx), stopped(t, done)); err != nil {
				t.Fatal(err)
			}
			if v, err := r.be.View(r.ctx, h.Ref().ID); err != nil || v.Status != journal.RunQueued || len(v.NeedsKey) != 0 {
				t.Fatalf("the run is %s and needs %q (%v)", v.Status, v.NeedsKey, err)
			}
			r.worker(host(ownKey{key: "kB"}), defs(fl))
			if got, err := h.Result(r.ctx); err != nil || got != 1 || ran.Load() != 1 {
				t.Errorf("%d (%v), and the action ran %d times", got, err, ran.Load())
			}
		})
	}
}
