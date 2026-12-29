package workflow_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// deaf loses the end of every pass until a run was given back.
type deaf struct {
	journal.InlineStore
	gave bool
}

func (d *deaf) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if s.Abandon {
		d.gave = true
	} else if !d.gave {
		return nil, errors.New("the disk is full")
	}
	return d.InlineStore.Settle(ctx, l, s)
}

// A plain job's body acts, and its end is lost: the run is given back, and
// nobody knows what the body did. A later no settles it only when the body read
// its key, for then both tries were one request.
func TestJobGivenBackAfterItActed(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		st := journal.NewMemoryJournal()
		d := &deaf{InlineStore: st}
		job := workflow.Define("job", func(ctx workflow.Ctx, _ string) (string, error) {
			if keyed {
				workflow.CallKey(ctx)
			}
			return "", workflow.Permanent(errors.New("no"))
		})
		run := func() error {
			_, err := workflow.RunInline(bg, job, "x", workflow.Store(d), workflow.RunIDOf("j"))
			return err
		}
		if err := run(); err == nil || !d.gave {
			t.Fatalf("the pass was not given back: %v", err)
		}
		var re *workflow.RunError
		if err := run(); !errors.As(err, &re) || re.Status != workflow.StatusFailed {
			t.Fatalf("the second pass: %v, want failed", err)
		}
		v, err := st.View(bg, "j")
		if err != nil {
			t.Fatal(err)
		}
		if s := v.Stands(); (len(s) == 0) != keyed {
			t.Errorf("reads its key %v: %+v may stand", keyed, s)
		}
	}
}
