package agree_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// deadLine is a charge whose refund gets no answer while isDown.
type deadLine struct {
	act
	isDown *bool
}

func (deadLine) CanUndo() bool { return true }

func (d deadLine) Undo(ctx context.Context, _, _ string) error {
	_, _ = workflow.CallKey(ctx)
	if *d.isDown {
		return workflow.Permanent(errors.New("no answer"))
	}
	return nil
}

// boxed saves each payload in a box, which plain JSON does not open.
type boxed struct{}

func (boxed) Name() string { return "boxed" }

func (boxed) Marshal(_ context.Context, _ journal.CodecInfo, v any) ([]byte, error) {
	return json.Marshal(map[string]any{"box": v})
}

func (boxed) Unmarshal(_ context.Context, _ journal.CodecInfo, b []byte, v any) error {
	return json.Unmarshal(b, &struct {
		Box any `json:"box"`
	}{v})
}

// An undo that was cut off leaves its mark and has given nothing back for sure. The next one
// plans the same refund, which contradicts nobody, before it and after it went through.
func TestACutOffUndoContradictsNobody(t *testing.T) {
	t.Run("plain JSON", func(t *testing.T) { holdCutOff(t, journal.NewMemoryJournal()) })
	t.Run("a codec", func(t *testing.T) { holdCutOff(t, journal.WithCodec(journal.NewMemoryJournal(), boxed{})) })
}

func holdCutOff(t *testing.T, store journal.InlineStore) {
	t.Helper()
	ctx, isDown := context.Background(), true
	charge := deadLine{"charge", &isDown}
	refunds, ok := undo.Undoable[string, string](charge)
	if !ok {
		t.Fatal("setting: the charge has no undo")
	}
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, "a"); err != nil {
			return "", err
		}
		return "", errors.New("no courier")
	})
	if _, err := workflow.RunInline(ctx, order, "o1", workflow.Store(store), workflow.RunIDOf("o")); err == nil {
		t.Fatal("setting: the order did not fail")
	}
	hold := func(when string) {
		t.Helper()
		report, err := agree.Readers{Store: store, Run: "o", Actions: []undo.Action{refunds}}.Contradict(ctx)
		if err != nil || len(report.Found) > 0 {
			t.Errorf("%s: %v, %v", when, report.Found, err)
		}
		if !slices.Contains(report.Asked, agree.AskedUndo) || !slices.Contains(report.Asked, agree.AskedReset) {
			t.Errorf("%s: only %v were asked", when, report.Asked)
		}
	}
	hold("before the undo")
	if _, err := undo.Run(ctx, store, "o", []undo.Action{refunds}); err == nil {
		t.Fatal("setting: the undo went through")
	}
	if v, err := store.View(ctx, "o"); err != nil || v.Undone == nil {
		t.Fatalf("setting: the order has no mark: %v", err)
	}
	hold("after an undo that was cut off")
	isDown = false
	if _, err := undo.Run(ctx, store, "o", []undo.Action{refunds}); err != nil {
		t.Fatalf("setting: %v", err)
	}
	hold("after the undo")
}

// Who only asks writes nothing: an order that does not build on what was undone has no mark after
// it was asked about either.
func TestAskingLeavesNoMark(t *testing.T) {
	ctx, store, isDown, pays := context.Background(), journal.NewMemoryJournal(), false, true
	charge := deadLine{"charge", &isDown}
	refunds, ok := undo.Undoable[string, string](charge)
	if !ok {
		t.Fatal("setting: the charge has no undo")
	}
	order := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		if pays {
			if _, err := workflow.Do(ctx, "charge", charge, "a"); err != nil {
				return "", err
			}
		}
		return "", errors.New("no courier")
	})
	play := func(more ...workflow.InlineOption) {
		t.Helper()
		if _, err := workflow.RunInline(ctx, order, "o1", append(more, workflow.Store(store), workflow.RunIDOf("o"))...); err == nil {
			t.Fatal("setting: the order did not fail")
		}
	}
	play()
	if _, err := undo.Run(ctx, store, "o", []undo.Action{refunds}); err != nil {
		t.Fatalf("setting: %v", err)
	}
	pays = false
	play(workflow.ResetFrom("charge#0"), workflow.NextKey("charge#0"))
	marked := func() bool {
		v, err := store.View(ctx, "o")
		if err != nil || v.Attempt != 2 {
			t.Fatalf("setting: attempt %d, %v", v.Attempt, err)
		}
		return v.Undone != nil
	}
	if marked() {
		t.Fatal("setting: the second attempt has a mark already")
	}
	report, err := agree.Readers{Store: store, Run: "o", Actions: []undo.Action{refunds}}.Contradict(ctx)
	if err != nil || len(report.Found) > 0 || !slices.Contains(report.Asked, agree.AskedUndo) {
		t.Errorf("%v, asked %v, %v", report.Found, report.Asked, err)
	}
	if marked() {
		t.Error("the order has a mark of an undo after it was only asked about")
	}
}
