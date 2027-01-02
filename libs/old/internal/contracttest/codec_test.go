package contracttest

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

type vault struct{ V string }

func (vault) WorkflowSecret() {}

func TestSecretsNeverReachTheJournal(t *testing.T) {
	ctx := context.Background()
	ran := 0
	store := journal.NewMemoryJournal()
	clean := func(what string, run workflow.RunID) journal.View {
		t.Helper()
		v, _ := store.View(ctx, run) // a start that is refused makes no run
		var open []string
		if inClear(reflect.ValueOf(v), "view", "hunter2", &open); len(open) > 0 {
			t.Errorf("%s is saved in %v", what, open)
		}
		return v
	}
	act := testAction[vault, int]{"use", func(context.Context, vault) (int, error) { ran++; return 0, nil }}
	input := workflow.Define("in", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Do(ctx, "x", act, vault{"hunter2"}) })
	_, err := workflow.RunInline(ctx, input, 0, workflow.Store(store), workflow.RunIDOf("in"))
	if !errors.Is(err, workflow.ErrSecret) || ran != 0 {
		t.Errorf("a secret in an input: %v, ran %d", err, ran)
	}
	clean("a secret in an input", "in")
	output := workflow.Define("out", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "x", func(context.Context) (vault, error) { ran++; return vault{"hunter2"}, nil }, workflow.Retry(workflow.RetryPolicy{Attempts: 5}))
		return 0, err
	})
	_, err = workflow.RunInline(ctx, output, 0, workflow.Store(store), workflow.RunIDOf("r"))
	if !errors.Is(err, workflow.ErrSecret) || ran != 1 {
		t.Errorf("a secret in a result: %v, ran %d", err, ran)
	}
	if v := clean("a secret in a result", "r"); !v.Records[0].Unknown() {
		t.Errorf("the record: %+v", v.Records[0])
	}
	if _, err := workflow.RunInline(ctx, workflow.Define("start", func(workflow.Ctx, vault) (int, error) { return 0, nil }), vault{"hunter2"},
		workflow.Store(store), workflow.RunIDOf("start")); !errors.Is(err, workflow.ErrSecret) {
		t.Errorf("a secret start input: %v", err)
	}
	clean("a secret start input", "start")
	if _, err := workflow.RunInline(ctx, workflow.Define("end", func(workflow.Ctx, int) (vault, error) { return vault{"hunter2"}, nil }), 0,
		workflow.Store(store), workflow.RunIDOf("end")); !errors.Is(err, workflow.ErrSecret) {
		t.Errorf("a secret run output: %v", err)
	}
	clean("a secret run output", "end")
}

type testAction[In, Out any] struct {
	name string
	run  func(context.Context, In) (Out, error)
}

func (a testAction[In, Out]) Name() string { return a.name }

func (a testAction[In, Out]) Run(ctx context.Context, in In) (Out, error) { return a.run(ctx, in) }

// xorCodec stands in for an encrypting codec: it hides every payload, binds it
// to its run, and hashes under a key.
type xorCodec struct {
	key  byte
	hash string // the hash key new runs use
	shut error  // what opening returns
	seen []workflow.CodecInfo
	mu   sync.Mutex
	done []workflow.CodecInfo // what was sealed
	down error                // what sealing returns
	left int                  // how often; 0: until down is cleared
	dumb error                // what hashing returns
}

func (c *xorCodec) Name() string { return "xor" }

func (c *xorCodec) Marshal(_ context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if err := c.down; err != nil {
		if c.left--; c.left == 0 {
			c.down = nil
		}
		return nil, err
	}
	c.mu.Lock()
	c.done = append(c.done, i)
	c.mu.Unlock()
	b, err := json.Marshal(v)
	return c.flip(append([]byte(string(i.Run)+"|"), b...)), err
}

func (c *xorCodec) Unmarshal(_ context.Context, i workflow.CodecInfo, b []byte, v any) error {
	if c.shut != nil {
		return c.shut
	}
	c.seen = append(c.seen, i)
	run, plain, ok := strings.Cut(string(c.flip(b)), "|")
	if !ok || run != string(i.Run) {
		return fmt.Errorf("a payload of run %q read as run %q", run, i.Run)
	}
	return json.Unmarshal([]byte(plain), v)
}

func (c *xorCodec) flip(b []byte) []byte {
	out := make([]byte, len(b))
	for i := range b {
		out[i] = b[i] ^ c.key
	}
	return out
}

func (c *xorCodec) KeyHashID() string { return c.hash }

func (c *xorCodec) KeyHash(_ context.Context, id string, b []byte) ([]byte, error) {
	if c.dumb != nil {
		return nil, c.dumb
	}
	m := hmac.New(sha256.New, []byte("secret "+id))
	m.Write(b)
	return m.Sum(nil), nil
}

// passOnce runs one pass as a host with a codec does.
func passOnce(t *testing.T, st *journal.MemoryJournal, fl workflow.Definition, in any, c workflow.Codec) journal.PassResult {
	t.Helper()
	ctx := context.Background()
	host := c
	if host == nil {
		host = hostkit.JSON
	}
	canon, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := host.Marshal(ctx, workflow.CodecInfo{Run: "r"}, json.RawMessage(canon))
	if err != nil {
		t.Fatal(err)
	}
	b, err := st.Begin(ctx, journal.BeginRequest{
		Run:     "r",
		Flow:    fl.Name(),
		Version: fl.Version(),
		Input:   saved,
		Codec:   host.Name(),
		InputFP: "one input",
		KeyHash: hostkit.KeyHashScheme(host),
		Resume:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	res := fl.Pass(ctx, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Codec: c})
	if _, err := st.Settle(ctx, b.Lease, res.Settlement("r", b.TimeoutFrom)); err != nil {
		t.Fatal(err)
	}
	return res
}

func TestCodecCoversEveryPayload(t *testing.T) {
	ctx, st := context.Background(), journal.NewMemoryJournal()
	sig := workflow.NewSignal[string]("go")
	var keys []string
	act := testAction[string, string]{"act", func(ctx context.Context, in string) (string, error) {
		k, _ := workflow.CallKey(ctx)
		keys = append(keys, k)
		return "topsecret-out", nil
	}}
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		if err := workflow.Event(ctx, "e", "topsecret-event"); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "a", act, in); err != nil {
			return "", err
		}
		v, err := workflow.Wait(ctx, "w", sig)
		if err != nil {
			return "", err
		}
		return v + " topsecret-end", workflow.Progress(ctx, "topsecret-progress")
	}, workflow.Accepts(sig))
	c := &xorCodec{key: 0x55, hash: "k1"}
	if res := passOnce(t, st, fl, "topsecret-in", c); res.End != journal.PassWaiting {
		t.Fatalf("%s: %v", res.End, res.Err)
	}
	pay, _ := c.Marshal(ctx, workflow.CodecInfo{Run: "r"}, "topsecret-signal")
	if _, err := st.Deliver(ctx, "r", journal.Record{ID: "go", Output: pay, Codec: c.Name()}); err != nil {
		t.Fatal(err)
	}
	c.hash = "k2" // the hash key rotates while the run waits: it still matches
	res := passOnce(t, st, fl, "topsecret-in", c)
	if res.End != journal.PassDone {
		t.Fatalf("%s: %v", res.End, res.Err)
	}
	if string(c.flip(res.Output)) != `r|"topsecret-signal topsecret-end"` {
		t.Fatalf("output %q", c.flip(res.Output))
	}
	v, _ := st.View(ctx, "r")
	b, _ := json.Marshal(v)
	for _, r := range v.Records {
		b = append(b, r.Canon...)
		b = append(b, r.Output...)
	}
	var open []string
	if inClear(reflect.ValueOf(v), "view", "topsecret", &open); len(open) > 0 {
		t.Fatalf("a payload is saved in the clear: %v", open)
	}
	plain := sha256.Sum256([]byte(`"topsecret-in"`))
	if strings.Contains(string(b)+keys[0], fmt.Sprintf("%x", plain[:8])) {
		t.Fatal("a key or a fingerprint is a plain hash of the input")
	}
	if len(keys) != 1 {
		t.Fatalf("the action ran %d times", len(keys))
	}
}

// outage is a key service's refusal that passes.
type outage struct{}

func (outage) Error() string { return "the key service is down" }

func (outage) Temporary() bool { return true }

// failingWorld is a flow's codec that fails, and an action that counts.
type failingWorld struct {
	c    *xorCodec
	runs int
	keys []string
}

func (w *failingWorld) breaks(down error, left int) testAction[int, int] {
	return testAction[int, int]{"act", func(ctx context.Context, in int) (int, error) {
		k, _ := workflow.CallKey(ctx)
		w.runs, w.keys = w.runs+1, append(w.keys, k)
		if down != nil {
			w.c.down, w.c.left = down, left
		}
		return in, nil
	}}
}

// What a codec that fails does to a call, by when it fails and how.
func TestCodecFails(t *testing.T) {
	twice := workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Second})
	unsentCall := func(t *testing.T, v journal.View) {
		if r := v.Records[0]; !r.Definite || r.Unknown() || r.Tries != 2 || r.Input != nil || r.Request != "" || r.InputFP != "" {
			t.Errorf("a call that sent nothing: %+v", r)
		}
	}
	nothing := func(t *testing.T, v journal.View) {
		if len(v.Records) != 0 {
			t.Errorf("something was saved: %+v", v.Records)
		}
	}
	notSent := func(ctx workflow.Ctx, w *failingWorld) (int, error) {
		_, err := workflow.Do(ctx, "x", w.breaks(nil, 0), 1, twice)
		w.c.down, w.c.dumb = nil, nil
		if err == nil || !strings.Contains(err.Error(), "nothing was sent") {
			return 0, fmt.Errorf("the call: %w", err)
		}
		return 9, nil
	}
	kid := workflow.Define("kid", func(_ workflow.Ctx, in int) (int, error) { return in, nil })
	for name, x := range map[string]struct {
		body func(ctx workflow.Ctx, w *failingWorld) (int, error)
		back bool // the run is given back, and nothing about the call is counted
		runs int
		does func(t *testing.T, v journal.View)
	}{
		"an input, for now": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			w.c.down = outage{}
			return workflow.Do(ctx, "x", w.breaks(nil, 0), 1, twice)
		}, true, 0, nothing},
		"an input's hash, for now": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			w.c.dumb = outage{}
			return workflow.Do(ctx, "x", w.breaks(nil, 0), 1, twice)
		}, true, 0, nothing},
		"an input, for good": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			w.c.down = errors.New("not a letter")
			return notSent(ctx, w)
		}, false, 0, unsentCall},
		"an input's hash, for good": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			w.c.dumb = errors.New("no such key")
			return notSent(ctx, w)
		}, false, 0, unsentCall},
		"an input, once": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			if w.c.hash != "" { // the first pass only
				w.c.down, w.c.left, w.c.hash = errors.New("not yet"), 1, ""
			}
			return workflow.Do(ctx, "x", w.breaks(nil, 0), 1, twice)
		}, false, 1, func(t *testing.T, v journal.View) {
			if r := v.Records[0]; r.Status != journal.StatusDone || v.Inputs["x#0"] == nil || r.Request == "" || r.Tries != 2 || !r.Definite {
				t.Errorf("the call: %+v", r)
			}
		}},
		"a result, for now": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			down := error(outage{})
			if w.runs > 0 {
				down = nil
			}
			v, err := workflow.Do(ctx, "x", w.breaks(down, 1), 1, twice)
			if len(w.keys) != 2 || w.keys[0] != w.keys[1] {
				return v, fmt.Errorf("the keys %q: %w", w.keys, err)
			}
			return v, err
		}, false, 2, nil},
		"a result, for good": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			_, err := workflow.Do(ctx, "x", w.breaks(workflow.Permanent(errors.New("no")), 1), 1, twice)
			if err == nil {
				return 0, errors.New("the call was done")
			}
			return 9, nil
		}, false, 2, func(t *testing.T, v journal.View) {
			if r := v.Records[0]; !r.Unknown() || r.Definite || r.Tries != 2 {
				t.Errorf("a call nobody knows the answer of: %+v", r)
			}
		}},
		"the output of a flow, for now": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			v, err := workflow.Do(ctx, "x", w.breaks(nil, 0), 1, twice)
			w.c.down = outage{}
			return v, err
		}, true, 1, nil},
		"the output of a job": {func(_ workflow.Ctx, w *failingWorld) (int, error) {
			if w.runs++; w.runs == 1 {
				w.c.down, w.c.left = outage{}, 1
			}
			return 1, nil
		}, false, 2, nil},
		"a child's input, for good": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			w.c.down = errors.New("not a letter")
			_, err := workflow.Call(ctx, "x", kid, 1)
			w.c.down = nil
			if err == nil || !strings.Contains(err.Error(), "nothing was sent") {
				return 0, fmt.Errorf("the call: %w", err)
			}
			return 9, nil
		}, false, 0, func(t *testing.T, v journal.View) {
			if r := v.Records[0]; !r.Definite || r.Unknown() || r.Child != "" {
				t.Errorf("a child nobody started: %+v", r)
			}
		}},
		"a Spawn's hash, for good": {func(ctx workflow.Ctx, w *failingWorld) (int, error) {
			w.c.dumb = errors.New("no such key")
			_, err := workflow.Spawn(ctx, "x", kid, []int{1, 2})
			w.c.dumb = nil
			if err == nil || !strings.Contains(err.Error(), "nothing was sent") {
				return 0, fmt.Errorf("the spawn: %w", err)
			}
			return 9, nil
		}, false, 0, func(t *testing.T, v journal.View) {
			if r := v.Records[0]; !r.Definite || r.Unknown() || r.Status != journal.StatusFailed {
				t.Errorf("children nobody started: %+v", r)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			st, w := journal.NewMemoryJournal(), &failingWorld{c: &xorCodec{key: 3, hash: "k"}}
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { return x.body(ctx, w) }, workflow.JobRetry(workflow.RetryPolicy{Attempts: 2, Initial: time.Second}))
			run := func() error {
				_, err := workflow.RunInline(context.Background(), fl, 0, workflow.Store(journal.WithCodec(st, w.c)), workflow.RunIDOf("r"), workflow.Clock(clock.NewFake(time.Unix(1_800_000_000, 0))))
				return err
			}
			err := run()
			v, verr := st.View(context.Background(), "r")
			if verr != nil {
				t.Fatal(verr)
			}
			want := journal.RunDone
			if x.back {
				want = journal.RunQueued
			}
			if v.Status != want || (err != nil) != x.back || w.runs != x.runs {
				t.Fatalf("the run is %s, %d runs (%v)", v.Status, w.runs, err)
			}
			if x.does != nil {
				x.does(t, v)
			}
		})
	}
}

// cannotSeal is a codec that reads all and cannot write one kind of payload.
type cannotSeal struct {
	workflow.Codec
	what journal.Payload
	key  string
	why  error
}

func (c cannotSeal) Marshal(ctx context.Context, i workflow.CodecInfo, v any) ([]byte, error) {
	if i.Payload == c.what && i.Key == c.key {
		return nil, c.why
	}
	return c.Codec.Marshal(ctx, i, v)
}

// What cannot be sealed gives the run back, and asks for no key: another host
// seals under its own.
func TestCodecCannotSeal(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]cannotSeal{
		"the result, an outage":          {what: journal.PayloadOutput, why: outage{}},
		"the result, a key it lacks":     {what: journal.PayloadOutput, why: &journal.MissingKeyError{Need: "seal:k7"}},
		"a call's input, a key it lacks": {what: journal.PayloadInput, key: "a#0", why: &journal.MissingKeyError{Need: "seal:k7"}},
	} {
		c.Codec = &xorCodec{key: 3, hash: "k"}
		fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
			return workflow.Do(ctx, "a", testAction[int, int]{"act", func(context.Context, int) (int, error) { return 1, nil }}, 1)
		})
		st := journal.NewMemoryJournal()
		_, err := workflow.RunInline(ctx, fl, 0, workflow.Store(journal.WithCodec(st, c)), workflow.RunIDOf("r"))
		v, verr := st.View(ctx, "r")
		if verr != nil {
			t.Fatal(verr)
		}
		if v.Status != journal.RunQueued || !errors.Is(err, c.why) || len(v.NeedsKey) != 0 {
			t.Errorf("%s: the run is %s and needs %q (%v), want queued and nothing", name, v.Status, v.NeedsKey, err)
		}
	}
}

// A hash key is another matter: the run's own keys are made with it, so only a
// host that holds it can go on.
func TestCodecLacksTheHashKeyOfTheRun(t *testing.T) {
	c := &xorCodec{key: 3, hash: "k", dumb: &journal.MissingKeyError{Need: "hash:k"}}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Do(ctx, "a", testAction[int, int]{"act", func(context.Context, int) (int, error) { return 1, nil }}, 1)
	})
	st := journal.NewMemoryJournal()
	res := passOnce(t, st, fl, 0, c)
	if v, err := st.View(context.Background(), "r"); err != nil || v.Status != journal.RunQueued || strings.Join(v.NeedsKey, " ") != "hash:k" {
		t.Fatalf("the run is %s and needs %q (%v, %v), want queued and hash:k", v.Status, v.NeedsKey, res.Err, err)
	}
}

// Saved bytes that do not open, by why.
func TestCodecCannotRead(t *testing.T) {
	ctx := context.Background()
	for name, x := range map[string]struct {
		shut error
		want journal.RunStatus
		need string
	}{
		"an outage":            {outage{}, journal.RunQueued, ""},
		"a deadline":           {fmt.Errorf("vault: %w", context.DeadlineExceeded), journal.RunQueued, ""},
		"a key it lacks":       {&journal.MissingKeyError{Need: "seal:k7"}, journal.RunQueued, "seal:k7"},
		"bytes that were cut":  {errors.New("does not authenticate"), journal.RunChanged, ""},
		"a codec it has not":   {nil, journal.RunQueued, "codec:xor"},
		"a stop while it asks": {context.Canceled, journal.RunQueued, ""},
	} {
		t.Run(name, func(t *testing.T) {
			st, c, on := journal.NewMemoryJournal(), &xorCodec{key: 3, hash: "k"}, true
			sig := workflow.NewSignal[string]("go")
			fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
				if _, err := workflow.Run(ctx, "a", func(context.Context) (int, error) { return 1, nil }); err != nil {
					return 0, err
				}
				_, err := workflow.Wait(ctx, "w", sig)
				return 1, err
			}, workflow.Accepts(sig))
			run := func(ctx context.Context) error {
				s := journal.InlineStore(st)
				if on {
					s = journal.WithCodec(st, c)
				}
				_, err := workflow.RunInline(ctx, fl, 0, workflow.Store(s), workflow.RunIDOf("r"))
				return err
			}
			if err := run(ctx); !errors.Is(err, workflow.ErrWaiting) {
				t.Fatal(err)
			}
			v, _ := st.View(ctx, "r")
			b, _ := c.Marshal(ctx, workflow.CodecInfo{Run: v.Run, RunKey: v.Key, Flow: v.Flow, Payload: journal.PayloadSignal, Labels: v.Labels}, "x")
			if _, err := st.Deliver(ctx, "r", journal.Record{ID: "go", Output: b, Codec: "xor"}); err != nil {
				t.Fatal(err)
			}
			// The pass itself: RunInline of a host with no hash key stops before it.
			host, stop := context.WithCancel(ctx)
			defer stop()
			var codec workflow.Codec = c
			switch c.shut = x.shut; {
			case x.shut == nil:
				codec = nil
			case errors.Is(x.shut, context.Canceled):
				stop()
			}
			b2, err := st.Begin(ctx, journal.BeginRequest{Run: "r", Flow: "f", Version: 1, InputFP: v.StartFP})
			if err != nil {
				t.Fatal(err)
			}
			res := fl.Pass(host, journal.PassRequest{Run: "r", Lease: b2.Lease, Journal: st, Begun: b2, Codec: codec})
			if _, err := st.Settle(ctx, b2.Lease, res.Settlement("r", time.Now())); err != nil {
				t.Fatal(err)
			}
			v, _ = st.View(ctx, "r")
			if v.Status != x.want || strings.Join(v.NeedsKey, " ") != x.need || (v.Status == journal.RunChanged) != errors.Is(res.Err, workflow.ErrDecode) {
				t.Fatalf("the run is %s and needs %q (%v)", v.Status, v.NeedsKey, res.Err)
			}
			c.shut = nil
			if err := run(ctx); err != nil {
				t.Fatalf("once it reads again: %v", err)
			}
			if v, _ = st.View(ctx, "r"); v.NeedsKey != nil || v.Status != journal.RunDone {
				t.Fatalf("done and needing nothing: %s %q", v.Status, v.NeedsKey)
			}
		})
	}
}

// A pass that gives its run back waits for the calls it has in flight.
func TestGiveBackWaitsForCalls(t *testing.T) {
	st, c := journal.NewMemoryJournal(), &xorCodec{key: 3, hash: "k"}
	started, stopped, ended := make(chan struct{}), make(chan struct{}), false
	// Two passes with the same grace, stopped after this one: when they have
	// given their branch up, this one has had its grace too.
	outlast := func() {
		never := make(chan struct{})
		defer close(never)
		for range 2 {
			ctx, stop := context.WithCancel(context.Background())
			_, _ = workflow.RunInline(ctx, workflow.Define("reference", func(ctx workflow.Ctx, _ int) (int, error) {
				workflow.Go(ctx, func(workflow.Ctx) (int, error) { <-never; return 0, nil })
				stop()
				return 0, nil
			}), 0, workflow.Grace(time.Millisecond))
		}
	}
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		defer close(stopped)
		slow := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
			return workflow.Run(ctx, "slow", func(context.Context) (int, error) {
				close(started)
				<-stopped
				outlast() // longer than the grace, and deaf to its ctx
				ended = true
				return 1, nil
			})
		})
		<-started
		c.down = outage{}
		if _, err := workflow.Do(ctx, "x", testAction[int, int]{"act", func(context.Context, int) (int, error) { return 1, nil }}, 1); err != nil {
			return 0, err
		}
		return slow.Get(ctx)
	})
	_, err := workflow.RunInline(context.Background(), fl, 0, workflow.Store(journal.WithCodec(st, c)), workflow.RunIDOf("r"), workflow.Grace(time.Millisecond))
	if !errors.Is(err, outage{}) || !ended {
		t.Fatalf("given back with a call in flight: %v, the call ended: %v", err, ended)
	}
}

// A child is sealed and opened under its own name and key, with its parent's
// labels.
func TestCodecOfAChild(t *testing.T) {
	ctx, st, c := context.Background(), journal.NewMemoryJournal(), &xorCodec{key: 3, hash: "k"}
	kid := workflow.Define("kid", func(_ workflow.Ctx, in int) (int, error) { return in + 1, nil })
	fl := workflow.Define("f", func(ctx workflow.Ctx, in int) (int, error) {
		a, err := workflow.Call(ctx, "one", kid, in)
		if err != nil {
			return 0, err
		}
		g, err := workflow.Spawn(ctx, "more", kid, []int{10, 20}, workflow.ReportEach())
		if err != nil {
			return 0, err
		}
		e, err := workflow.Wait(ctx, "first", g.Ended())
		if err != nil {
			return 0, err
		}
		r, err := workflow.Wait(ctx, "all", g.Done())
		if err != nil {
			return 0, err
		}
		return a + e.Out + r.Children[0].Out + r.Children[1].Out, nil
	})
	labels := map[string]string{"tenant": "acme"}
	in, _ := c.Marshal(ctx, workflow.CodecInfo{Run: "r"}, 1)
	fp, _ := hostkit.Fingerprint(ctx, c, hostkit.KeyHashScheme(c), []byte("1"))
	b, err := st.Begin(ctx, journal.BeginRequest{
		Run:     "r",
		Key:     "order-1",
		Flow:    "f",
		Version: 1,
		Input:   in,
		InputFP: fp,
		Codec:   "xor",
		KeyHash: hostkit.KeyHashScheme(c),
		Labels:  labels,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Settle(ctx, b.Lease, journal.Settlement{Run: "r", Abandon: true}); err != nil {
		t.Fatal(err)
	}
	c.done = nil // the test sealed the first input itself
	out, err := workflow.RunInline(ctx, fl, 1, workflow.Store(journal.WithCodec(st, c)), workflow.RunIDOf("r"))
	if err != nil || out != 2+11+11+21 {
		t.Fatalf("%d %v", out, err)
	}
	kids := map[string]bool{}
	for _, i := range c.seen {
		if i.Labels["tenant"] != "acme" || i.RunKey == "" || i.Run == "r" && i.RunKey != "order-1" {
			t.Errorf("opened with %+v", i)
		}
		if i.Flow == "kid" && i.Payload == journal.PayloadOutput {
			kids[i.RunKey] = true
		}
	}
	if len(kids) != 3 {
		t.Errorf("the ends of %d children were opened under their keys", len(kids))
	}
	sealed := map[string]bool{}
	for _, i := range c.done {
		if i.Run == "r" && i.Payload == journal.PayloadInput && i.Key == "" {
			continue // RunInline seals the input before it knows that the run is there: it is not kept
		}
		if i.Labels["tenant"] != "acme" || i.RunKey == "" || i.Run == "r" && i.RunKey != "order-1" {
			t.Errorf("sealed with %+v", i)
		}
		if i.Flow == "kid" {
			sealed[i.RunKey+" "+string(i.Payload)] = true
		}
	}
	for key := range kids {
		if !sealed[key+" "+string(journal.PayloadInput)] || !sealed[key+" "+string(journal.PayloadOutput)] {
			t.Errorf("the input and the output of child %s are not both sealed as its own: %v", key, sealed)
		}
	}
}

// A child whose later generation was sealed by another codec starts again from
// the input its parent gave it, as that was written.
func TestCodecOfAChildStartedAgain(t *testing.T) {
	ctx, st, c, fails := context.Background(), journal.NewMemoryJournal(), &xorCodec{key: 3}, true
	goOn := workflow.NewSignal[int]("go")
	var kid workflow.Flow[int, int]
	kid = workflow.Define("kid", func(ctx workflow.Ctx, in int) (int, error) {
		if in > 100 {
			if fails {
				return 0, errors.New("boom")
			}
			return in, nil
		}
		if _, err := workflow.Wait(ctx, "go", goOn); err != nil {
			return 0, err
		}
		return 0, kid.ContinueAsNew(ctx, in+100)
	}, workflow.Accepts(goOn))
	fl := workflow.Define("f", func(ctx workflow.Ctx, in int) (int, error) { return workflow.Call(ctx, "one", kid, in) })
	if _, err := workflow.RunInline(ctx, fl, 1, workflow.Store(st), workflow.RunIDOf("r")); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("the first host: %v", err)
	}
	v, err := st.View(ctx, "r")
	if err != nil {
		t.Fatal(err)
	}
	child := v.Children[0].Run
	if _, err := st.Deliver(ctx, child, journal.Record{ID: "go", Output: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	host := workflow.Store(journal.WithCodec(st, c))
	if _, err := workflow.RunInline(ctx, fl, 1, host, workflow.RunIDOf("r")); err == nil {
		t.Fatal("the child did not fail")
	}
	if v, _ = st.View(ctx, child); v.Generation != 2 || v.InputCodec != "xor" {
		t.Fatalf("generation %d saved by %q", v.Generation, v.InputCodec)
	}
	fails = false
	b, err := st.Begin(ctx, journal.BeginRequest{Run: "r", Operator: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Reset(ctx, "r", b.Lease, journal.ResetRequest{From: "one#0"}); err != nil {
		t.Fatal(err)
	}
	if out, err := workflow.RunInline(ctx, fl, 1, host, workflow.RunIDOf("r")); err != nil || out != 101 {
		t.Fatalf("started again: %d %v", out, err)
	}
}

// oneBadHash refuses one hash for good: the bad-th from now.
type oneBadHash struct {
	*xorCodec
	bad int
}

func (c *oneBadHash) KeyHash(ctx context.Context, id string, b []byte) ([]byte, error) {
	if c.bad--; c.bad == 0 {
		return nil, errors.New("this list is refused")
	}
	return c.xorCodec.KeyHash(ctx, id, b)
}

// TestSpawnNamesAfterARefusedHash: whichever hash is refused, of the list or of
// an item, the next Spawn names the same children on every pass.
func TestSpawnNamesAfterARefusedHash(t *testing.T) {
	for n := 1; n <= 4; n++ {
		t.Run(fmt.Sprint(n), func(t *testing.T) { spawnAfterARefusal(t, n) })
	}
}

func spawnAfterARefusal(t *testing.T, bad int) {
	c := &oneBadHash{xorCodec: &xorCodec{key: 3, hash: "k"}}
	kid := workflow.Define("kid", func(_ workflow.Ctx, in int) (int, error) { return in, nil })
	sig := workflow.NewSignal[int]("go")
	var refs []workflow.RunRef
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		c.bad, bad = bad, 0
		_, err := workflow.Spawn(ctx, "x", kid, []int{1, 1})
		if err == nil {
			t.Error("the first Spawn worked")
		}
		g, err := workflow.Spawn(ctx, "x", kid, []int{1})
		if err != nil {
			return 0, err
		}
		refs = append(refs, g.Child(0))
		_, err = workflow.Wait(ctx, "w", sig)
		return 0, err
	}, workflow.Accepts(sig))
	st := journal.WithCodec(journal.NewMemoryJournal(), c)
	for range 2 {
		_, _ = workflow.RunInline(context.Background(), fl, 0, workflow.Store(st), workflow.RunIDOf("r"))
	}
	if len(refs) < 2 || slices.ContainsFunc(refs, func(r workflow.RunRef) bool { return r != refs[0] }) {
		t.Fatalf("the group's child has not one name on two passes or more: %v", refs)
	}
}

// lostHash refuses to seal the input of charge#0, and hashes nothing after that if isGone.
type lostHash struct {
	*xorCodec
	isGone, refused bool
}

func (c *lostHash) Marshal(ctx context.Context, info journal.CodecInfo, v any) ([]byte, error) {
	if info.Key == "charge#0" && info.Payload == journal.PayloadInput {
		c.refused = true
		return nil, errors.New("seal: access denied")
	}
	return c.xorCodec.Marshal(ctx, info, v)
}

func (c *lostHash) KeyHash(ctx context.Context, id string, b []byte) ([]byte, error) {
	if c.isGone && c.refused {
		return nil, errors.New("hash: access denied")
	}
	return c.xorCodec.KeyHash(ctx, id, b)
}

// A call whose first try hashed its input and could not seal it knows which request it
// stands for. A later try that cannot hash does not forget that: a plan would then take the
// call for whatever an older attempt did at its place.
func TestALaterTryKeepsWhatACallMeant(t *testing.T) {
	for second, isGone := range map[string]bool{"seal: access denied": false, "hash: access denied": true} {
		t.Run(second, func(t *testing.T) {
			st := journal.WithCodec(journal.NewMemoryJournal(), &lostHash{xorCodec: &xorCodec{key: 3, hash: "k"}, isGone: isGone})
			fl := workflow.Define("order", func(ctx workflow.Ctx, in int) (int, error) {
				return workflow.Do(ctx, "charge", neverRun{t}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}))
			})
			if _, err := workflow.RunInline(t.Context(), fl, 7, workflow.Store(st), workflow.RunIDOf("r")); err == nil {
				t.Fatal("setting: the run is done")
			}
			v, err := st.View(t.Context(), "r")
			if err != nil || len(v.Records) != 1 || len(v.Records[0].TryErrs) != 2 {
				t.Fatalf("setting: records %+v, %v; want one with two tries that failed", v.Records, err)
			}
			r := v.Records[0]
			if last := r.TryErrs[1].Msg; !strings.Contains(last, second) || r.Request != "" {
				t.Fatalf("setting: the last try failed with %q, request %q; want %q and nothing sent", last, r.Request, second)
			}
			if r.Meant == "" {
				t.Error("the call forgot which request it stands for")
			}
		})
	}
}

type neverRun struct{ t *testing.T }

func (neverRun) Name() string { return "charge" }

func (n neverRun) Run(context.Context, int) (int, error) {
	n.t.Error("the action ran, though its input could not be saved")
	return 0, nil
}
