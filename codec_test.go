package workflow

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow/journal"
)

type vault struct{ v string }

func (vault) WorkflowSecret() {}

type pointerVault struct{ V string }

func (*pointerVault) WorkflowSecret() {}

func TestSecretsAreRefused(t *testing.T) {
	type deep struct {
		M map[string][]any
	}
	type hidden struct{ v vault }
	type skipped struct {
		V vault `json:"-"`
	}
	refused := []any{vault{"x"}, &vault{"x"}, struct{ A struct{ T vault } }{}, []vault{{}}, map[string]vault{"k": {}}, deep{map[string][]any{"a": {1, vault{"x"}}}}, struct{ P *pointerVault }{&pointerVault{}}, struct{ P pointerVault }{}, map[vault]int{{"x"}: 1}, [1]vault{}}
	for _, v := range refused {
		if err := refuseSecret(v); !errors.Is(err, ErrSecret) {
			t.Errorf("%T passed", v)
		} else if strings.Contains(err.Error(), "{x}") {
			t.Errorf("the message shows the value: %v", err)
		}
	}
	for _, v := range []any{nil, 1, "s", hidden{}, skipped{}, struct{ P *vault }{}, []vault{}, deep{}} {
		if err := refuseSecret(v); err != nil {
			t.Errorf("%T: %v", v, err)
		}
	}
}

func TestSecretsNeverReachTheJournal(t *testing.T) {
	ctx := context.Background()
	ran := 0
	act := testAction[vault, int]{"use", func(context.Context, vault) (int, error) { ran++; return 0, nil }}
	input := Define("in", func(ctx Ctx, _ int) (int, error) { return Do(ctx, "x", act, vault{"hunter2"}) })
	_, err := RunInline(ctx, input, 0)
	if !errors.Is(err, ErrSecret) || ran != 0 {
		t.Errorf("a secret in an input: %v, ran %d", err, ran)
	}
	store := journal.NewMemoryJournal()
	output := Define("out", func(ctx Ctx, _ int) (int, error) {
		_, err := Run(ctx, "x", func(context.Context) (vault, error) { ran++; return vault{"hunter2"}, nil }, Retry(RetryPolicy{Attempts: 5}))
		return 0, err
	})
	_, err = RunInline(ctx, output, 0, Store(store), RunIDOf("r"))
	if !errors.Is(err, ErrSecret) || ran != 1 {
		t.Errorf("a secret in a result: %v, ran %d", err, ran)
	}
	v, _ := store.View(ctx, "r")
	if b, _ := json.Marshal(v); strings.Contains(string(b), "hunter2") || !v.Records[0].Unknown() {
		t.Errorf("the record: %s", b)
	}
	if _, err := RunInline(ctx, Define("start", func(Ctx, vault) (int, error) { return 0, nil }), vault{"x"}); !errors.Is(err, ErrSecret) {
		t.Errorf("a secret start input: %v", err)
	}
	if _, err := RunInline(ctx, Define("end", func(Ctx, int) (vault, error) { return vault{"x"}, nil }), 0); !errors.Is(err, ErrSecret) {
		t.Errorf("a secret run output: %v", err)
	}
}

type testAction[In, Out any] struct {
	name string
	run  func(context.Context, In) (Out, error)
}

func (a testAction[In, Out]) Name() string                                { return a.name }
func (a testAction[In, Out]) Run(ctx context.Context, in In) (Out, error) { return a.run(ctx, in) }

// xorCodec stands in for an encrypting codec: it hides every payload, binds it
// to its run, and hashes under a key.
type xorCodec struct {
	key  byte
	hash string // the hash key new runs use
	down error
}

func (c *xorCodec) Name() string { return "xor" }

func (c *xorCodec) Marshal(_ context.Context, i CodecInfo, v any) ([]byte, error) {
	if c.down != nil {
		return nil, c.down
	}
	b, err := json.Marshal(v)
	return c.flip(append([]byte(string(i.Run)+"|"), b...)), err
}

func (c *xorCodec) Unmarshal(_ context.Context, i CodecInfo, b []byte, v any) error {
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
	m := hmac.New(sha256.New, []byte("secret "+id))
	m.Write(b)
	return m.Sum(nil), nil
}

// passOnce runs one pass as a host with a codec does.
func passOnce(t *testing.T, st *journal.MemoryJournal, fl Definition, in any, c Codec) journal.PassResult {
	t.Helper()
	ctx := context.Background()
	canon, err := canonical(in)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := codecOr(c).Marshal(ctx, CodecInfo{Run: "r"}, json.RawMessage(canon))
	if err != nil {
		t.Fatal(err)
	}
	b, err := st.Begin(ctx, journal.BeginRequest{Run: "r", Flow: fl.Name(), Version: fl.Version(), Input: saved, InputFP: "one input", KeyHash: keyHashScheme(codecOr(c)), Resume: true})
	if err != nil {
		t.Fatal(err)
	}
	res := fl.Pass(ctx, journal.PassRequest{Run: "r", Lease: b.Lease, Journal: st, Begun: b, Codec: c})
	if err := st.Settle(ctx, b.Lease, res.Settlement("r", b.TimeoutFrom)); err != nil {
		t.Fatal(err)
	}
	return res
}

func TestCodecCoversEveryPayload(t *testing.T) {
	ctx, st := context.Background(), journal.NewMemoryJournal()
	sig := NewSignal[string]("go")
	var keys []string
	act := testAction[string, string]{"act", func(ctx context.Context, in string) (string, error) {
		k, _ := CallKey(ctx)
		keys = append(keys, k)
		return "topsecret-out", nil
	}}
	fl := Define("f", func(ctx Ctx, in string) (string, error) {
		if err := Event(ctx, "e", "topsecret-event"); err != nil {
			return "", err
		}
		if _, err := Do(ctx, "a", act, in); err != nil {
			return "", err
		}
		v, err := Wait(ctx, "w", sig)
		if err != nil {
			return "", err
		}
		return v + " topsecret-end", Progress(ctx, "topsecret-progress")
	}, Accepts(sig))
	c := &xorCodec{key: 0x55, hash: "k1"}
	if res := passOnce(t, st, fl, "topsecret-in", c); res.End != journal.PassWaiting {
		t.Fatalf("%s: %v", res.End, res.Err)
	}
	pay, _ := c.Marshal(ctx, CodecInfo{Run: "r"}, "topsecret-signal")
	if err := st.Deliver(ctx, "r", journal.Record{ID: "go", Output: pay}); err != nil {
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
	if strings.Contains(string(b), "topsecret") {
		t.Fatal("a payload is saved in the clear")
	}
	plain := sha256.Sum256([]byte(`"topsecret-in"`))
	if strings.Contains(string(b)+keys[0], fmt.Sprintf("%x", plain[:8])) {
		t.Fatal("a key or a fingerprint is a plain hash of the input")
	}
	if len(keys) != 1 {
		t.Fatalf("the action ran %d times", len(keys))
	}
}

func TestCodecAddedToAWaitingRun(t *testing.T) {
	ctx, st := context.Background(), journal.NewMemoryJournal()
	fl := Define("f", func(ctx Ctx, _ int) (int, error) {
		if _, err := Do(ctx, "a", testAction[int, int]{"act", func(context.Context, int) (int, error) { return 7, nil }}, 1); err != nil {
			return 0, err
		}
		return 1, Sleep(ctx, "z", 0)
	})
	passOnce(t, st, fl, 0, nil)
	v, _ := st.View(ctx, "r")
	if v.Records[0].InputFP[:7] != "sha256:" {
		t.Fatal(v.Records[0].InputFP)
	}
	// The scheme is on the record, so the match works under the new codec; what
	// the old codec wrote is the codec's own to read.
	p := &pass{store: ctx, codec: &xorCodec{key: 1, hash: "k"}}
	if err := p.sameCall(match{key: "a#0", rec: v.Records[0]}, call{kind: journal.KindDo, what: "act", canon: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if err := p.sameCall(match{key: "a#0", rec: v.Records[0]}, call{kind: journal.KindDo, what: "act", canon: []byte("2")}); !errors.Is(err, ErrChanged) {
		t.Fatalf("another input under another scheme: %v", err)
	}
}

func TestCodecDownIsTheStoresFailure(t *testing.T) {
	st := journal.NewMemoryJournal()
	c := &xorCodec{key: 3, hash: "k"}
	fl := Define("f", func(ctx Ctx, _ int) (int, error) {
		c.down = errors.New("the key service is down")
		return Run(ctx, "x", func(context.Context) (int, error) { return 1, nil })
	})
	res := passOnce(t, st, fl, 0, c)
	if res.End != journal.PassLost {
		t.Fatalf("the pass ended %s: %v", res.End, res.Err)
	}
}
