package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// bindingCodec is an app's own codec that binds each payload to all that CodecInfo says of
// the run it belongs to.
type bindingCodec struct{}

func (bindingCodec) Name() string { return "binding" }

func (bindingCodec) bound(i journal.CodecInfo) []byte {
	return fmt.Appendf(nil, "%q %q %q %q", i.Run, i.RunKey, i.Flow, i.Labels)
}

func (c bindingCodec) Marshal(_ context.Context, i journal.CodecInfo, v any) ([]byte, error) {
	b, err := json.Marshal(v)
	return bytes.Join([][]byte{c.bound(i), b}, []byte("\n")), err
}

func (c bindingCodec) Unmarshal(_ context.Context, i journal.CodecInfo, b []byte, v any) error {
	who, plain, _ := bytes.Cut(b, []byte("\n"))
	if want := c.bound(i); !bytes.Equal(who, want) {
		return fmt.Errorf("sealed for %s, opened for %s", who, want)
	}
	return json.Unmarshal(plain, v)
}

// A run can open the signal it is given, also when a start with its key brought it, and
// that start has other labels than the run.
func TestASignalIsSealedForTheRunThatKeepsIt(t *testing.T) {
	paid := workflow.NewSignal[int]("paid")
	fl := workflow.Define("bound-order", func(ctx workflow.Ctx, _ in) (int, error) {
		return workflow.Wait(ctx, "payment", paid)
	}, workflow.Accepts(paid))
	key, labels := workflow.Key("o1"), func(who string) workflow.StartOption { return workflow.Labels(map[string]string{"by": who}) }
	for name, c := range map[string]struct {
		first []workflow.StartOption
		give  func(*rig, workflow.RunRef) error // nil: the first start has it
	}{
		"with the first start": {first: []workflow.StartOption{workflow.WithSignal(paid, 7)}},
		"a send": {give: func(r *rig, to workflow.RunRef) error {
			return workflow.Send(r.ctx, r.eng, to, paid, 7)
		}},
		"a start with the same key": {give: func(r *rig, _ workflow.RunRef) error {
			_, err := fl.Start(r.ctx, r.eng, in{}, key, labels("webhook"), workflow.WithSignal(paid, 7))
			if !errors.Is(err, workflow.ErrExists) {
				return fmt.Errorf("the second start: %w, want ErrExists", err)
			}
			return nil
		}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, engine.Codec(bindingCodec{}))
			w := r.worker(r.eng, defs(fl))
			h, err := fl.Start(r.ctx, r.eng, in{}, append(c.first, key, labels("shop"))...)
			if err != nil {
				t.Fatal(err)
			}
			if c.give != nil {
				if err := w.Idle(r.ctx); err != nil {
					t.Fatal(err)
				}
				if s := r.status(h.Ref()); s != workflow.StatusWaiting {
					t.Fatalf("setting: the run is %s, want waiting", s)
				}
				if err := c.give(r, h.Ref()); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Idle(r.ctx); err != nil {
				t.Fatal(err)
			}
			info, err := r.eng.Info(r.ctx, h.Ref())
			if err != nil || info.Status != workflow.StatusDone {
				t.Fatalf("the run is %s, %v, want done: it cannot open what it was given", info.Status, err)
			}
			if got, err := h.Result(r.ctx); got != 7 || err != nil {
				t.Errorf("the result is %d, %v, want 7", got, err)
			}
		})
	}
}
