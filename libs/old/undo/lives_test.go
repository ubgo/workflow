package undo_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// provider is a payment provider that knows a charge, and a refund, by its key.
type provider struct {
	r        *rand.Rand
	charged  map[string]bool   // by key
	known    map[string]bool   // the charges whose answer arrived
	unsure   map[string]bool   // whose last answer never came, and no charge is known: made or not
	refunds  map[string]string // the charge each refund gave back, by the refund's key
	returned map[string]int    // how many refunds each charge got
	log      []string
}

func (p *provider) Name() string { return "charge" }
func (*provider) Keyed() bool    { return true }
func (*provider) CanUndo() bool  { return true }

func (p *provider) Run(ctx context.Context, _ string) (string, error) {
	key, _ := workflow.CallKey(ctx)
	x := p.r.IntN(4)
	if !p.charged[key] {
		if x == 0 {
			delete(p.unsure, key)
			p.log = append(p.log, "declined "+key)
			return "", workflow.Permanent(errors.New("declined"))
		}
		p.charged[key] = x != 1
	}
	if x == 1 || x == 2 {
		if !p.known[key] {
			p.unsure[key] = true
		}
		p.log = append(p.log, fmt.Sprintf("no answer for %s, charged %v", key, p.charged[key]))
		return "", errors.New("timed out")
	}
	p.charged[key], p.known[key] = true, true
	delete(p.unsure, key)
	p.log = append(p.log, "charged "+key)
	return key, nil
}

func (p *provider) Undo(ctx context.Context, _, charge string) error {
	key, _ := workflow.CallKey(ctx)
	if p.refunds[key] == "" {
		p.refunds[key] = charge
		p.returned[charge]++
		p.log = append(p.log, "gave back "+charge)
	}
	if p.r.IntN(5) == 0 {
		return errors.New("no answer to the refund")
	}
	return nil
}

// Whatever becomes of a charge, and however an operator resets the order, with a
// new key or without: undo gives back every charge that a call knows of, once, and
// none twice. Each one that may have been made it names, and no other.
func TestUndoGivesBackEachChargeOnce(t *testing.T) {
	refunded, unknown, renewed, refused := 0, 0, 0, 0
	for seed := range uint64(400) {
		p := &provider{r: rand.New(rand.NewPCG(seed, 1)), charged: map[string]bool{}, known: map[string]bool{}, unsure: map[string]bool{},
			refunds: map[string]string{}, returned: map[string]int{}}
		ctx, store := t.Context(), newStore()
		var undoes journal.InlineStore = store
		if seed%2 == 1 {
			undoes = noMark{store}
		}
		fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := workflow.Do(ctx, "charge", p, in); err != nil {
				return "", err
			}
			return "", workflow.Permanent(errors.New("no carrier"))
		})
		charge, _ := undo.Undoable(p)
		give := func() {
			var skip []string
			for try := 0; ; try++ {
				_, err := undo.Run(ctx, undoes, "o", []undo.Action{charge}, undo.Skip(skip...))
				var not *undo.NotCoveredError
				switch {
				case err == nil:
					if len(skip) != len(p.unsure) {
						t.Fatalf("seed %d: it named %q, and %d charges may have been made\n%s", seed, skip, len(p.unsure), strings.Join(p.log, "\n"))
					}
					for key := range p.known {
						if p.returned[key] != 1 {
							t.Fatalf("seed %d: %s was given back %d times\n%s", seed, key, p.returned[key], strings.Join(p.log, "\n"))
						}
					}
					refunded += len(p.known)
					return
				case errors.As(err, &not): // a person looks at those by hand
					unknown++
					skip = not.Keys
					p.log = append(p.log, "by hand: "+strings.Join(skip, ", "))
				case try > 50 || !strings.Contains(err.Error(), "no answer to the refund"):
					t.Fatalf("seed %d: %v\n%s", seed, err, strings.Join(p.log, "\n"))
				}
			}
		}
		for range 2 + p.r.IntN(4) {
			if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
				t.Fatal("the order did not fail")
			}
			if p.r.IntN(3) == 0 {
				give()
			}
			req := journal.ResetRequest{From: "charge#0"}
			if p.r.IntN(2) == 0 {
				req.NextKey = []string{"charge#0"}
				renewed++
			}
			v, err := store.View(ctx, "o")
			if err != nil {
				t.Fatal(err)
			}
			// The old key would bring back the charge that was given back. An undo that left the
			// charge of this attempt to a person (Skip) and gave back older ones holds no call.
			if held, _ := v.UndoHolds(); len(held) > 0 && req.NextKey == nil {
				if _, err := journal.PlanReset(v, req, nil); !errors.As(err, new(*journal.ForwardError)) {
					t.Fatalf("seed %d: a reset under the old key after an undo: %v\n%s", seed, err, strings.Join(p.log, "\n"))
				}
				req.NextKey = []string{"charge#0"}
				refused++
			}
			p.log = append(p.log, fmt.Sprintf("reset, new key %v", req.NextKey))
			operatorReset(t, store, "o", req)
		}
		if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
			t.Fatal("the order did not fail")
		}
		give()
		for key, n := range p.returned {
			if n > 1 || !p.charged[key] {
				t.Fatalf("seed %d: %s, charged %v, was given back %d times\n%s", seed, key, p.charged[key], n, strings.Join(p.log, "\n"))
			}
		}
	}
	if slices.Min([]int{refunded, unknown, renewed}) < 100 || refused < 20 {
		t.Fatalf("too few of a kind: %d charges given back, %d orders with an unknown one, %d resets with a new key, %d refused without one",
			refunded, unknown, renewed, refused)
	}
}
