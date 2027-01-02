//lint:file-ignore SA5008 the odd tags are the test

package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

type EmbeddedMoney struct {
	Amount int `workflow:"required"`
}

type moneyResult struct {
	ID string
	*EmbeddedMoney
}

func TestARequiredFieldOfAnEmbeddedStruct(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		r, err := workflow.Do(ctx, "a", plainAct("z", func(context.Context, string) (moneyResult, error) { return moneyResult{ID: "x"}, nil }), in)
		return r.ID, err
	})
	if _, err := workflow.RunInline(context.Background(), fl, "i"); err != nil {
		t.Fatal(err)
	}
}

type selfNode struct {
	ID        string `workflow:"required"`
	*selfNode        //lint:ignore U1000 a type that embeds itself is the test
}

// A struct embedded in itself has no end to walk to.
func TestAStructEmbeddedInItself(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
		r, err := workflow.Do(ctx, "a", plainAct("n", func(context.Context, string) (selfNode, error) { return selfNode{ID: "x"}, nil }), in)
		return r.ID, err
	})
	if out, err := workflow.RunInline(bg, fl, "i"); err != nil || out != "x" {
		t.Fatal(out, err)
	}
}

type HiddenBase struct {
	ID   string
	Name string `workflow:"required"`
}

type shadowing struct {
	*HiddenBase
	ID string
}

type TwinA struct {
	Name string `workflow:"required"`
}

type TwinB struct {
	Name string `workflow:"required"`
}

type twins struct {
	TwinA
	TwinB
	ID string
}

// A required field is asked for only where encoding/json writes it.
func TestAHiddenRequiredFieldIsNotAskedFor(t *testing.T) {
	for name, err := range map[string]error{
		"a nil embedded struct with a shadowed name": savedValue(shadowing{ID: "x"}),
		"two embedded structs with one name":         savedValue(twins{ID: "x"}),
		"a field left out over an embedded tag":      savedValue(shallow{}),
		"a tag over an embedded field":               savedValue(taggedSecrets{Other: "x"}),
	} {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	old := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "load", func(context.Context) (map[string]string, error) { return map[string]string{"ID": "x"}, nil })
		return 0, errors.Join(err, errors.New("stop"))
	})
	st := journal.NewMemoryJournal()
	_, _ = workflow.RunInline(bg, old, 1, workflow.Store(st), workflow.RunIDOf("r"))
	now := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		_, err := workflow.Run(ctx, "load", func(context.Context) (struct{ HiddenBase }, error) { return struct{ HiddenBase }{}, nil })
		return 0, err
	})
	v, _ := st.View(bg, "r")
	if ds := workflowtest.Replay(bg, []workflow.Definition{now}, []workflowtest.History{v}); len(ds) != 1 {
		t.Errorf("a required field of an embedded struct is missing, and the gate says %v", ds)
	}
}

type FoldedPerson struct {
	Id   string
	Name string `workflow:"required"`
}

type FoldedOrder struct {
	*FoldedPerson
	ID string
}

func TestARequiredFieldWithAFoldedName(t *testing.T) {
	fl := workflow.Define("fold", func(ctx workflow.Ctx, _ int) (string, error) {
		o, err := workflow.Run(ctx, "read", func(context.Context) (FoldedOrder, error) { return FoldedOrder{ID: "x"}, nil })
		return o.ID, err
	})
	if out, err := workflow.RunInline(context.Background(), fl, 1); err != nil || out != "x" {
		t.Fatalf("%q, %v", out, err)
	}
}

type oddCard struct {
	ID    string `json:"it's"`
	Token string `workflow:"required"`
}

// A type whose required fields cannot be checked is refused before any work: at
// Define for a flow's own types, and for a call's before a record is written or
// anything is sent, with no retry.
func TestAnOddTagBesideARequiredField(t *testing.T) {
	sig := workflow.NewSignal[*oddCard]("s")
	for name, err := range map[string]error{
		"input":  workflow.Define("f", func(workflow.Ctx, oddCard) (string, error) { return "", nil }).Err(),
		"output": workflow.Define("f", func(workflow.Ctx, string) ([]oddCard, error) { return nil, nil }).Err(),
		"signal": workflow.Define("f", func(workflow.Ctx, string) (string, error) { return "", nil }, workflow.Accepts(sig)).Err(),
		"ref":    workflow.Ref[map[string]oddCard, string]("f").Err(),
	} {
		if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "oddCard") || !strings.Contains(err.Error(), "Token") {
			t.Errorf("%s: %v", name, err)
		}
	}
	ran := 0
	again := workflow.Retry(workflow.RetryPolicy{Attempts: 3})
	for name, body := range map[string]func(workflow.Ctx) error{
		"do input": func(c workflow.Ctx) error {
			_, err := workflow.Do(c, "d", plainAct("act", func(context.Context, oddCard) (string, error) { ran++; return "", nil }), oddCard{Token: "x"}, again)
			return err
		},
		"do result": func(c workflow.Ctx) error {
			_, err := workflow.Do(c, "d", plainAct("act", func(context.Context, string) (*oddCard, error) { ran++; return nil, nil }), "x", again)
			return err
		},
		"run result": func(c workflow.Ctx) error {
			_, err := workflow.Run(c, "d", func(context.Context) (oddCard, error) { ran++; return oddCard{}, nil }, again)
			return err
		},
		"branch": func(c workflow.Ctx) error {
			_, err := workflow.Go(c, func(c workflow.Ctx) (oddCard, error) {
				return workflow.Run(c, "d", func(context.Context) (oddCard, error) { ran++; return oddCard{}, nil })
			}).Get(c)
			return err
		},
		"call": func(c workflow.Ctx) error {
			kid := workflow.Define("kid", func(workflow.Ctx, string) (oddCard, error) { ran++; return oddCard{}, nil })
			_, err := workflow.Call(c, "d", kid, "x")
			return err
		},
	} {
		passes := 0
		r := runOnce(bodyFlow(func(c workflow.Ctx) (string, error) {
			passes++
			_ = body(c) // the run fails whatever the body makes of it
			return "ok", nil
		}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3})))
		if r.ends(t, journal.RunFailed, workflow.ErrMisuse); len(r.view.Records) != 0 || ran != 0 || passes != 1 {
			t.Errorf("%s: %d records, ran %d times, %d passes", name, len(r.view.Records), ran, passes)
		}
	}
	// With no required field, such a tag is the author's own affair.
	type loose struct {
		ID string `json:"it's"`
	}
	fl := workflow.Define("f", func(c workflow.Ctx, in loose) (loose, error) { return workflow.Do(c, "d", echoAct[loose]("act"), in) })
	if out, err := workflow.RunInline(bg, fl, loose{"x"}); err != nil || out.ID != "x" {
		t.Errorf("%+v %v", out, err)
	}
}

// namedCodec is JSON under another name.
type namedCodec struct{ unsealable }

func (namedCodec) Marshal(_ context.Context, _ workflow.CodecInfo, v any) ([]byte, error) {
	return json.Marshal(v)
}

// Under a codec the message for a changed input names a field with an odd tag,
// under whichever key this Go writes it: the names come from the type.
func TestAChangedInputNamesAnOddField(t *testing.T) {
	type in struct {
		Region string `json:"région’s"`
		B      int
	}
	st := journal.WithCodec(journal.NewMemoryJournal(), namedCodec{})
	region := "eu"
	fl := bodyFlow(func(c workflow.Ctx) (string, error) {
		if _, err := workflow.Do(c, "d", plainAct("act", func(context.Context, in) (string, error) { return "", nil }), in{Region: region}); err != nil {
			return "", err
		}
		return "", workflow.Sleep(c, "s", time.Hour)
	})
	if r := runOn(st, fl); !errors.Is(r.err, workflow.ErrWaiting) {
		t.Fatal(r.err)
	}
	region = "us"
	if r := runOn(st, fl); r.err == nil || !strings.Contains(r.err.Error(), "fields région’s") && !strings.Contains(r.err.Error(), "fields Region") {
		t.Fatalf("%v", r.err)
	}
}

// Who sends null for a payment gave no amount, in a start as in a signal, and hears of it
// before anything is kept.
func TestNullIsNoPayment(t *testing.T) {
	type payment struct {
		Cents int `workflow:"required"`
	}
	paid, maybe := workflow.NewSignal[payment]("paid"), workflow.NewSignal[*payment]("maybe")
	fl := workflow.Define("pay", func(workflow.Ctx, payment) (string, error) { return "", nil }, workflow.Accepts(paid, maybe))
	for _, missing := range []string{`null`, `{}`, `{"Cents":null}`} {
		if fl.CheckInput([]byte(missing)) == nil || fl.CheckSignal("paid", []byte(missing)) == nil {
			t.Errorf("%s is taken for a payment", missing)
		}
	}
	if err := errors.Join(fl.CheckInput([]byte(`{"Cents":0}`)), fl.CheckSignal("maybe", []byte(`null`))); err != nil {
		t.Errorf("a payment of 0 that somebody wrote, and a pointer with none: %v", err)
	}
	// JSON leaves the items that an array lacks zero, and nobody wrote those.
	two := workflow.Define("two", func(workflow.Ctx, [2]payment) (string, error) { return "", nil })
	for in, missing := range map[string]bool{`[{"Cents":1},{"Cents":2}]`: false, `[{"Cents":1}]`: true, `[]`: true} {
		if err := two.CheckInput([]byte(in)); (err != nil) != missing {
			t.Errorf("two payments out of %s: %v", in, err)
		}
	}
}
