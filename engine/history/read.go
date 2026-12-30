package history

import (
	"context"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/journal"
)

// Read reads a run's whole history (its current generation), the form
// workflowtest.Replay replays. It needs backend.CapView.
func Read(ctx context.Context, be backend.Backend, ref workflow.RunRef) (journal.View, error) {
	vw, ok := be.(backend.Viewer)
	if !ok || !backend.Has(be, backend.CapView) {
		return journal.View{}, backend.Unsupported(backend.CapView)
	}
	row, err := lookup.Run(ctx, be, ref)
	if err != nil {
		return journal.View{}, err
	}
	v, err := vw.View(ctx, row.ID)
	v.Tick = row.Tick.UTC() // Info(ctx).Tick must read the same in a replay
	return v, err
}

// All reads every kept generation of a run, newest first: the first View is
// what Read returns; each generation a ContinueAsNew ended follows as its own
// View, with that generation's final attempt in Records and its older
// attempts in Past, so a reply saved before ContinueAsNew is found. The input
// of an ended generation is not kept, so workflowtest.Replay takes the first
// View alone and refuses the others.
func All(ctx context.Context, be backend.Backend, ref workflow.RunRef) ([]journal.View, error) {
	cur, err := Read(ctx, be, ref)
	if err != nil {
		return nil, err
	}
	return generations(cur), nil
}

// generations splits a run's View into one View per kept generation, newest
// first. Only generations before the current one are split out: stretches of
// the current generation are its reset attempts, and stretches of a later
// generation were left by a run that started again from its first.
func generations(cur journal.View) []journal.View {
	out := []journal.View{cur}
	for g := cur.Generation - 1; g >= 1; g-- {
		var mine []journal.Stretch
		for _, s := range cur.Past {
			if s.Generation == g {
				mine = append(mine, s)
			}
		}
		if len(mine) == 0 {
			continue // pruned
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
	last := mine[k]
	past := slices.Delete(slices.Clone(mine), k, k+1)
	return journal.View{
		Run: cur.Run, Flow: cur.Flow, Key: cur.Key, Label: cur.Label, Labels: cur.Labels, Dry: cur.Dry,
		Status: journal.RunContinued, Pin: cur.Pin, FirstInstance: cur.FirstInstance, KeyHash: cur.KeyHash,
		StartInput: cur.StartInput, StartFP: cur.StartFP, Created: cur.Created, Tick: cur.Tick, Parent: cur.Parent,
		Instance: last.Instance, Generation: g, Attempt: last.Attempt,
		Records: slices.Clone(last.Records), Children: slices.Clone(last.Children), Past: past,
	}
}
