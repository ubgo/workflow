package contracttest

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
)

// countAct is the action "a" of newer code, whose result is a number.
type countAct struct{}

func (countAct) Name() string                             { return "a" }
func (countAct) Keyed() bool                              { return true }
func (countAct) Run(context.Context, string) (int, error) { return 1, nil }

// A run that stopped on bytes it cannot read matches ErrDecode, and so does
// every run above it that stopped because of it.
func TestAChildsDecodeErrorIsItsParents(t *testing.T) {
	echo := func(_ context.Context, in string) (string, error) { return in, nil }
	word := workflow.NewSignal[string]("word")
	for name, c := range map[string]struct {
		number bool // the new code reads a number where the old one saved a text
		decode bool
	}{"a saved result": {true, true}, "another call": {false, false}} {
		st := journal.NewMemoryJournal()
		kid := func(old bool) workflow.Flow[string, string] {
			return workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
				switch {
				case old:
					_, _ = workflow.Do(ctx, "a", funcAct{"a", echo}, in)
				case c.number:
					_, _ = workflow.Do(ctx, "a", countAct{}, in)
				default:
					_, _ = workflow.Do(ctx, "b", funcAct{"b", echo}, in)
				}
				return workflow.Wait(ctx, "w", word)
			}, workflow.Accepts(word))
		}
		tree := func(old bool) workflow.Flow[string, string] {
			mid := workflow.Define("mid", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "kid", kid(old), in) })
			return workflow.Define("top", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "mid", mid, in) })
		}
		opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
		if _, err := workflow.RunInline(bg, tree(true), "x", opts...); !errors.Is(err, workflow.ErrWaiting) {
			t.Fatal(name, err)
		}
		_, err := workflow.RunInline(bg, tree(false), "x", opts...)
		if !errors.Is(err, workflow.ErrChanged) || errors.Is(err, workflow.ErrDecode) != c.decode {
			t.Errorf("%s: %v matches ErrDecode %v, want %v", name, err, errors.Is(err, workflow.ErrDecode), c.decode)
		}
	}
}

// diesIn is a store whose process dies while a run of one flow has a pass.
type diesIn struct {
	journal.InlineStore
	flow string
	in   map[string]bool // the tokens of its passes
}

var errDied = errors.New("the process died")

func (d *diesIn) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	b, err := d.InlineStore.Begin(ctx, req)
	if err == nil && req.Flow == d.flow {
		d.in[b.Lease.Token] = true
	}
	return b, err
}

func (d *diesIn) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	if d.in[l.Token] {
		return nil, errDied
	}
	return d.InlineStore.Settle(ctx, l, set)
}

// The process of an inline run dies in a run below its payment, and nobody is
// left to end that run's pass. NextKey asks for a new payment. The reset ends the
// dead run with its payment, so the yes covers what it did. A detached one the
// reset only asks to stop: the call must not wait for it for ever, and asks what
// became of it, once.
func TestANewChildOfADeadProcess(t *testing.T) {
	for _, detached := range []bool{false, true} {
		z := newScripted(t)
		charge := workflow.Define("charge", func(ctx workflow.Ctx, v string) (string, error) { return z.do(ctx, "card", v) })
		pay := workflow.Define("pay", func(ctx workflow.Ctx, v string) (string, error) {
			if detached {
				return workflow.Call(ctx, "charge", charge, v, workflow.Detach())
			}
			return workflow.Call(ctx, "charge", charge, v)
		})
		order := workflow.Define("order", func(ctx workflow.Ctx, v string) (string, error) { return workflow.Call(ctx, "pay", pay, v) })
		dir := t.TempDir()
		d := &diesIn{filestore.Dir(dir), "charge", map[string]bool{}}
		run := func(st journal.InlineStore, o ...workflow.InlineOption) error {
			_, err := workflow.RunInline(bg, order, "1", append(o, workflow.Store(st), workflow.RunIDOf("o"))...)
			return err
		}
		if err := run(d); !errors.Is(err, errDied) {
			t.Fatal(err)
		}
		left := t.TempDir() // the files as the dead process left them, with no lock on them
		if err := os.CopyFS(left, os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
		again := func() error {
			return run(filestore.Dir(left), workflow.ResetFrom("pay#0"), workflow.NextKey("pay#0"))
		}
		err := again()
		if detached {
			if !errors.Is(err, workflow.ErrChanged) || !errors.Is(err, journal.ErrUnsettled) || !strings.Contains(err.Error(), "made card#0 in attempt 1") {
				t.Fatalf("the detached charge is not asked about: %v", err)
			}
			err = again()
		}
		if err != nil {
			t.Fatalf("detached %v: %v", detached, err)
		}
		if n := z.count("card 1"); n != 2 {
			t.Errorf("detached %v: %d charges, want the lost one and the one said yes to", detached, n)
		}
	}
}

// garbled is a store whose child ends do not decode.
type garbled struct{ journal.InlineStore }

func (g garbled) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	s, err := g.InlineStore.Snapshot(ctx, run)
	for i, r := range s.Records {
		if _, own := journal.AddressOf(r.ID); own && r.Kind == journal.KindSignal {
			s.Records[i].Output = []byte(`7`)
		}
	}
	return s, err
}

func TestAGarbledChildEndHasOnePrefix(t *testing.T) {
	kid := workflow.Define("kid", func(workflow.Ctx, string) (string, error) { return "ok", nil })
	fl := workflow.Define("f", func(c workflow.Ctx, _ string) (string, error) { return workflow.Call(c, "k", kid, "x") })
	_, err := workflow.RunInline(bg, fl, "x", workflow.Store(garbled{journal.NewMemoryJournal()}))
	if !errors.Is(err, workflow.ErrChanged) || !errors.Is(err, workflow.ErrDecode) || strings.Count(err.Error(), "workflow: ") != 1 || !strings.Contains(err.Error(), "the end of child") {
		t.Fatal(err)
	}
}

// A reset after the flow of a Spawn was replaced starts the new flow's children.
func TestSpawnOfAnotherFlowAfterAReset(t *testing.T) {
	st := journal.NewMemoryJournal()
	kid := func(name string) workflow.Flow[string, string] {
		return workflow.Define(name, func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Do(ctx, "a", funcAct{"a", func(_ context.Context, in string) (string, error) { return name + in, nil }}, in)
		})
	}
	mk := func(k workflow.Flow[string, string], fail bool) workflow.Flow[string, string] {
		return workflow.Define("parent", func(ctx workflow.Ctx, _ string) (string, error) {
			g, err := workflow.Spawn(ctx, "kids", k, []string{"1"})
			if err != nil {
				return "", err
			}
			r, err := workflow.Wait(ctx, "w", g.Done())
			if err != nil {
				return "", err
			}
			if fail {
				return "", errors.New("bad result")
			}
			return r.Children[0].Out, nil
		})
	}
	_, _ = workflow.RunInline(bg, mk(kid("one"), true), "x", workflow.Store(st), workflow.RunIDOf("r"))
	out, err := workflow.RunInline(bg, mk(kid("two"), false), "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("kids#0"))
	if err != nil || out != "two1" {
		t.Fatalf("reset with the fixed flow: %q %v", out, err)
	}
}

// shortHash is a key service that hashes short messages only.
type shortHash struct {
	workflow.Codec
}

func (c *shortHash) Name() string      { return "h" }
func (c *shortHash) KeyHashID() string { return "k" }
func (c *shortHash) KeyHash(_ context.Context, id string, b []byte) ([]byte, error) {
	if len(b) > 12 {
		return nil, errors.New("the message is too long")
	}
	m := hmac.New(sha256.New, []byte(id))
	m.Write(b)
	return m.Sum(nil), nil
}

// A Spawn that failed before it started anything counts none of its items.
func TestSpawnAfterAFailedSpawn(t *testing.T) {
	c := &shortHash{Codec: codec.JSON()}
	sig := workflow.NewSignal[string]("go")
	charges := map[string]bool{}
	kid := workflow.Define("kid", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", funcAct{"charge", func(c context.Context, _ string) (string, error) {
			k, _ := workflow.CallKey(c)
			charges[k] = true
			return "ok", nil
		}}, in); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "w", sig)
	}, workflow.Accepts(sig))
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Spawn(ctx, "kids", kid, []string{"card 1", "card 2"}); err == nil {
			t.Error("the whole list was taken")
		}
		g, err := workflow.Spawn(ctx, "kids", kid, []string{"card 1"})
		if err != nil {
			return "", err
		}
		_, err = workflow.Wait(ctx, "done", g.Done())
		return "", err
	})
	st := journal.WithCodec(journal.NewMemoryJournal(), c)
	for range 2 {
		_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
	}
	if len(charges) != 1 {
		t.Fatalf("one card was charged %d times: %v", len(charges), charges)
	}
}
