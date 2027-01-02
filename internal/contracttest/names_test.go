package contracttest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A store keeps a name as UTF-8 text, and gives any other back as another text. The next
// pass would then find another action, signal or codec than the one it saved, after the
// money moved. So such a name is refused before anything happens.
func TestANameThatAStoreWouldChangeIsRefusedInTime(t *testing.T) {
	for name, bad := range map[string]bool{"pay": false, "größe": false, "": true, "pay\xff": true, "pay\x00": true, "pay | note": false, "| note": false, "note |": false, "|": false, "a|b": false} {
		for what, run := range map[string]func(acted *int) error{
			"an action": func(acted *int) error {
				_, err := workflow.RunInline(bg, actsAs(name, acted), "x")
				return err
			},
			"a type name": func(acted *int) error {
				if name == "" { // no type name
					return workflow.ErrMisuse
				}
				sig := workflow.NewSignal[string]("ok").TypeName(name)
				fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
					return workflow.Wait(ctx, "ok", sig)
				}, workflow.Accepts(sig))
				_, err := workflow.RunInline(bg, fl, "x", workflow.Answers(func(context.Context, workflow.Waiting) ([]byte, error) {
					*acted++
					return []byte(`"yes"`), nil
				}))
				return err
			},
			"a codec": func(acted *int) error {
				st := journal.WithCodec(journal.NewMemoryJournal(), renamedCodec{&xorCodec{key: 7, hash: "k"}, name})
				_, err := workflow.RunInline(bg, actsAs("card", acted), "x", workflow.Store(st))
				return err
			},
			"a hash key": func(acted *int) error {
				st := journal.WithCodec(journal.NewMemoryJournal(), &xorCodec{key: 7, hash: name})
				_, err := workflow.RunInline(bg, actsAs("card", acted), "x", workflow.Store(st))
				return err
			},
		} {
			acted, bad := 0, bad
			switch {
			case what == "a hash key" && name == "":
				bad = false // a run saves it behind a word of its own, so it comes back as it was
			case what == "a type name" && slices.Contains(strings.Fields(name), "|"):
				bad = true // a reset would take note for a signal that the wait takes
			}
			err := run(&acted)
			switch {
			case !bad && (err != nil || acted != 1):
				t.Errorf("%s named %q: acted %d time(s), %v, want once and no error", what, name, acted, err)
			case bad && (!errors.Is(err, workflow.ErrMisuse) || acted != 0):
				t.Errorf("%s named %q: acted %d time(s), %v, want ErrMisuse and nothing done", what, name, acted, err)
			}
		}
	}
}

func actsAs(name string, acted *int) workflow.Flow[string, string] {
	act := plainAct(name, func(context.Context, string) (string, error) { *acted++; return "ok", nil })
	return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Do(ctx, "pay", act, in)
	})
}

type renamedCodec struct {
	*xorCodec
	name string
}

func (c renamedCodec) Name() string { return c.name }

type namelessUndo struct{ funcAct[string, string] }

func (namelessUndo) CanUndo() bool { return true }
func (namelessUndo) Undo(context.Context, string, string) error {
	return nil
}

// The effect of a Run has no action. An undo action with no name is not the one for it.
func TestAnUndoActionNeedsAName(t *testing.T) {
	st := journal.NewMemoryJournal()
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "pay", func(context.Context) (string, error) { return "ok", nil })
	})
	if _, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	back, ok := undo.Undoable(namelessUndo{echoAct[string]("")})
	if !ok {
		t.Fatal("setting: the action has an undo")
	}
	if _, err := undo.Plan(bg, st, "r", []undo.Action{back}); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("the plan ended with %v, want ErrMisuse", err)
	}
}
