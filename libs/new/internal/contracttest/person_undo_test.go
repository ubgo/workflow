package contracttest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// tillPayment is a payment as the bank has it.
type tillPayment struct {
	key      string
	gen      int // the generation of the child that made it
	attempts []int
	back     int
}

// till is a bank that makes one payment for each key, and one for each request without a key.
type till struct {
	isKeyed bool
	at      func() (gen, attempt int) // of the child that asks
	says    []string                  // its answers, one after the other: "made", "no", "no answer"
	has     []*tillPayment
	log     []string
}

var errNoCourier = errors.New("no courier")

func (*till) Name() string    { return "charge" }
func (b *till) Keyed() bool   { return b.isKeyed }
func (*till) CanUndo() bool   { return true }
func (b *till) note(s string) { b.log = append(b.log, s) }

func (b *till) Run(ctx context.Context, _ string) (string, error) {
	key := ""
	if b.isKeyed {
		key, _ = workflow.CallKey(ctx)
	}
	gen, attempt := b.at()
	says := "made"
	if len(b.says) > 0 {
		says, b.says = b.says[0], b.says[1:]
	}
	n := slices.IndexFunc(b.has, func(p *tillPayment) bool { return key != "" && p.key == key })
	if says == "no" {
		b.note(fmt.Sprintf("generation %d, attempt %d: declined", gen, attempt))
		return "", workflow.Permanent(errors.New("declined"))
	}
	if n < 0 {
		n, b.has = len(b.has), append(b.has, &tillPayment{key: key, gen: gen})
	}
	b.has[n].attempts = append(b.has[n].attempts, attempt)
	b.note(fmt.Sprintf("generation %d, attempt %d: payment %d, %s", gen, attempt, n, says))
	if says != "made" {
		return "", errors.New("no answer")
	}
	return fmt.Sprint(n), nil
}

func (b *till) Undo(_ context.Context, _, id string) error {
	var n int
	if _, err := fmt.Sscan(id, &n); err != nil {
		return err
	}
	b.has[n].back++
	b.note(fmt.Sprintf("undo gives payment %d back", n))
	return nil
}

// behind are the payments of a name of undo, which ends with the place in the history of the child:
// g1/a1 for a deleted history, and g1/charge#0 or g1/a1/charge#0 for a call.
func (b *till) behind(name string, last map[int]int) (of []*tillPayment) {
	_, place, _ := strings.Cut(name, "pay#0/")
	gen, attempt := 0, 0
	for p := range strings.SplitSeq(place, "/") {
		_, _ = fmt.Sscanf(p, "g%d", &gen)
		_, _ = fmt.Sscanf(p, "a%d", &attempt)
	}
	if attempt == 0 {
		attempt = last[gen]
	}
	for _, p := range b.has {
		if p.gen == gen && slices.Contains(p.attempts, attempt) {
			of = append(of, p)
		}
	}
	return of
}

// A child charges and goes on as a second generation, a prune deletes the first one, and the child
// fails. A reset of the order starts it again from its first generation, with the same keys. Undo
// asks a person about what was deleted. Who does word for word what it says, and calls it again,
// has each payment back once. Undo may say that a payment can be that of a later call, which it knows
// by name: the person leaves that one to undo, or gives it back too and names the call as well.
func TestWhoDoesWhatUndoSaysHasEachPaymentBackOnce(t *testing.T) {
	for _, keyed := range []bool{true, false} {
		for _, goesOn := range []bool{true, false} { // the child again, or it fails in its first generation
			for _, again := range []string{"made", "no answer", "no"} {
				for _, deep := range []bool{false, true} {
					for _, namesMore := range []bool{false, true} {
						name := fmt.Sprintf("keyed %v, goes on %v, the bank says %s, below another child %v, names more %v", keyed, goesOn, again, deep, namesMore)
						t.Run(name, func(t *testing.T) {
							holdPerson(t, &till{isKeyed: keyed, says: []string{"made", again}}, goesOn, deep, namesMore)
						})
					}
				}
			}
		}
	}
}

func holdPerson(t *testing.T, b *till, goesOn, deep, namesMore bool) {
	ctx := t.Context()
	db := memory.New()
	st := db.Inline()
	last := map[int]int{}
	isPruned := false
	wait := workflow.NewSignal[string]("go")
	var pay workflow.Flow[int, string]
	pay = workflow.Define("pay", func(ctx workflow.Ctx, n int) (string, error) {
		v, err := st.View(ctx, workflow.Info(ctx).Ref.ID)
		if err != nil {
			return "", err
		}
		b.at = func() (int, int) { return v.Generation, v.Attempt }
		last[v.Generation] = v.Attempt
		if n > 1 {
			if _, err := workflow.Wait(ctx, "go", wait); err != nil {
				return "", err
			}
			return "", workflow.Permanent(errNoCourier)
		}
		if _, err := workflow.Do(ctx, "charge", b, "42"); err != nil {
			return "", err
		}
		if v.Attempt > 1 && !goesOn {
			return "", workflow.Permanent(errNoCourier)
		}
		return "", pay.ContinueAsNew(ctx, n+1)
	}, workflow.Accepts(wait))
	call := func(ctx workflow.Ctx, _ string) (string, error) { return workflow.Call(ctx, "pay", pay, 1) }
	parcel := workflow.Define("parcel", call)
	order := workflow.Define("order", call)
	from := "pay#0"
	if deep {
		order = workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) { return workflow.Call(ctx, "parcel", parcel, in) })
		from = "parcel#0"
	}
	opts := []workflow.InlineOption{
		workflow.Store(st), workflow.RunIDOf("o"),
		workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
			if !isPruned {
				isPruned = true
				if _, err := db.Prune(ctx, backend.PruneRequest{Before: time.Now().Add(time.Hour), N: 1000}); err != nil {
					return nil, err
				}
				b.note("a prune")
			}
			return []byte(`"yes"`), nil
		}),
	}
	for _, more := range [][]workflow.InlineOption{nil, {workflow.ResetFrom(from)}} {
		_, err := workflow.RunInline(ctx, order, "", slices.Concat(opts, more)...)
		if err == nil {
			t.Fatal("setting: the order did not fail")
		}
		b.note(fmt.Sprintf("the order ends: %v", err))
	}
	act, ok := undo.Undoable[string, string](b)
	if !ok {
		t.Fatal("setting: the charge has no undo")
	}
	var names []string
	isAsked, isThrough := false, false
	for range 5 {
		res, err := undo.Run(ctx, st, "o", []undo.Action{act}, undo.Skip(names...))
		b.note(fmt.Sprintf("undo with Skip(%q): %v, passed %v, %v", names, res.Undone, res.Passed, err))
		var left *undo.NotCoveredError
		if !errors.As(err, &left) {
			if err != nil {
				t.Errorf("undo does not go through: %v", err)
			}
			isThrough = true
			break
		}
		reasons := agree.Reasons(left)
		for _, name := range left.Keys {
			isAsked = isAsked || strings.Contains(reasons[name], "pruned")
			of := b.behind(name, last)
			for _, call := range agree.KnownByName(reasons[name]) {
				known := b.behind(call, last)
				if namesMore {
					of, names = append(of, known...), append(names, call)
				} else {
					of = slices.DeleteFunc(of, func(p *tillPayment) bool { return slices.Contains(known, p) })
				}
			}
			for _, p := range of {
				if agree.SaysByHand(reasons[name]) && p.back == 0 {
					p.back++
					b.note(fmt.Sprintf("a person gives payment %d back for %s", slices.Index(b.has, p), name))
				}
			}
		}
		for _, name := range left.Keys {
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
	}
	if !isThrough {
		t.Errorf("undo still refuses after a person did what it says five times")
	}
	if !isPruned || !isAsked || b.has[0].attempts[0] != 1 {
		t.Errorf("setting: pruned %v, asked %v", isPruned, isAsked)
	}
	for i, p := range b.has {
		if p.back != 1 {
			t.Errorf("payment %d was given back %d times, want once", i, p.back)
		}
	}
	if t.Failed() {
		t.Log(strings.Join(b.log, "\n"))
	}
}
