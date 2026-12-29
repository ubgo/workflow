package workflow_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
)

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
