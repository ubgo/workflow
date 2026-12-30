//lint:file-ignore SA5008 the odd tags are the test

package workflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

type oddCard struct {
	ID    string `json:"it's"`
	Token string `workflow:"required"`
}

// A type whose required fields cannot be checked is refused before any work:
// at Define for a flow's own types, and for a call's before a record is written
// or anything is sent, with no retry (design 4.9).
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
			_, err := workflow.Do(c, "d", pvAct[oddCard, string]{func(context.Context, oddCard) (string, error) { ran++; return "", nil }}, oddCard{Token: "x"}, again)
			return err
		},
		"do result": func(c workflow.Ctx) error {
			_, err := workflow.Do(c, "d", pvAct[string, *oddCard]{func(context.Context, string) (*oddCard, error) { ran++; return nil, nil }}, "x", again)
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
		r := pvInline(pvBody(func(c workflow.Ctx) (string, error) {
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
	fl := workflow.Define("f", func(c workflow.Ctx, in loose) (loose, error) { return workflow.Do(c, "d", pvEcho[loose](), in) })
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
	fl := pvBody(func(c workflow.Ctx) (string, error) {
		if _, err := workflow.Do(c, "d", pvAct[in, string]{func(context.Context, in) (string, error) { return "", nil }}, in{Region: region}); err != nil {
			return "", err
		}
		return "", workflow.Sleep(c, "s", time.Hour)
	})
	if r := pvAgain(st, fl); !errors.Is(r.err, workflow.ErrWaiting) {
		t.Fatal(r.err)
	}
	region = "us"
	if r := pvAgain(st, fl); r.err == nil || !strings.Contains(r.err.Error(), "fields région’s") && !strings.Contains(r.err.Error(), "fields Region") {
		t.Fatalf("%v", r.err)
	}
}
