package history

import (
	"context"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/journal"
)

// Read returns the whole history of a run: its input, every saved call and
// signal, its status and its result. Use it to show a run, or to save its
// history as a file for workflowtest.Replay. Of a run that continued as new it
// has the current generation; All has the others.
//
// Its Records hold rows of the library too. To print the calls, pass over the records of
// journal.KindSignal, and do not show an Action or a signal's name that has a "~" in it.
// Show the call all the same, by its Key and Kind: it is a Select with an OnTimeout, or a
// wait for children.
//
// It returns ErrNotFound when there is no such run, ErrMisuse for a ref with
// neither an id nor a flow and key, and ErrUnsupported when the backend cannot
// show histories (backend.CapView).
func Read(ctx context.Context, be backend.Backend, ref workflow.RunRef) (journal.View, error) {
	vw, err := backend.As[backend.Viewer](be, backend.CapView)
	if err != nil {
		return journal.View{}, err
	}
	row, err := lookup.Run(ctx, be, ref)
	if err != nil {
		return journal.View{}, err
	}
	v, err := vw.View(ctx, row.ID)
	v.Tick = row.Tick.UTC() // Info(ctx).Tick must read the same in a replay
	return v, err
}

// ResetPoints says at which calls a reset of a failed run may begin, the one to take by
// default first, each with its reason; [journal.View.ResetPoints] has the rules. Show the
// PlanReset of a point, an Engine's, to the person who decides.
//
// There is none for a run that is not failed, and for one in which no call and no child
// failed: then the flow's own code did, and Resume of an Engine goes on once that is corrected.
// Its errors are those of Read.
func ResetPoints(ctx context.Context, be backend.Backend, ref workflow.RunRef) ([]journal.ResetPoint, error) {
	v, err := Read(ctx, be, ref)
	if err != nil {
		return nil, err
	}
	return v.ResetPoints(func(id workflow.RunID) (journal.View, error) { // it asks for the status alone, and a Spawn may have thousands
		row, err := be.Get(ctx, workflow.RunRef{ID: id})
		return journal.View{Run: id, Status: row.Status}, err
	})
}

// All returns every generation of a run that is still kept, the newest first;
// the first one is what Read returns. Use it to find something that was saved
// before ContinueAsNew. The input of an older generation is not kept, so only
// the first one can be replayed: workflowtest.Replay refuses the others. The version
// that ran a generation (Pin) is kept for the current one and the one before it; an older
// one has 0. Its errors are those of Read.
func All(ctx context.Context, be backend.Backend, ref workflow.RunRef) ([]journal.View, error) {
	cur, err := Read(ctx, be, ref)
	if err != nil {
		return nil, err
	}
	return generations(cur), nil
}

// generations splits a run's View into one View per kept generation, newest
// first. Of a pruned generation the View has a line that says so, and no calls:
// it is left out, or it would look like one that did nothing. Only generations
// before the current one are split out: stretches of the current generation are its
// reset attempts, and stretches of a later generation were left by a run that
// started again from its first.
func generations(cur journal.View) []journal.View {
	out := []journal.View{cur}
	for g := cur.Generation - 1; g >= 1; g-- {
		var mine []journal.Stretch
		for _, s := range cur.Past {
			if s.Generation == g && s.Pruned == nil {
				mine = append(mine, s)
			}
		}
		if len(mine) == 0 {
			continue
		}
		out = append(out, ended(cur, g, mine))
	}
	return out
}

// ended is generation g as its own View: its last stretch (the attempt that
// continued as new) is the current one, its earlier stretches are its Past.
// Values of the current generation alone (input, output, waits) are left out.
func ended(cur journal.View, g int, mine []journal.Stretch) journal.View {
	k := len(mine) - 1
	for i, s := range mine {
		if s.Continued {
			k = i
		}
	}
	last, pin := mine[k], 0
	if g == cur.Generation-1 {
		pin = cur.PrevPin
	}
	past := slices.Delete(slices.Clone(mine), k, k+1)
	return journal.View{
		Run: cur.Run, Flow: cur.Flow, Key: cur.Key, Label: cur.Label, Labels: cur.Labels, Dry: cur.Dry,
		Status: journal.RunContinued, Pin: pin, FirstInstance: cur.FirstInstance, KeyHash: cur.KeyHash,
		StartInput: cur.StartInput, StartCodec: cur.StartCodec, StartFP: cur.StartFP, Created: cur.Created, Tick: cur.Tick, Parent: cur.Parent,
		Instance: last.Instance, Generation: g, Attempt: last.Attempt,
		Records: slices.Clone(last.Records), Children: slices.Clone(last.Children), Past: past,
	}
}
