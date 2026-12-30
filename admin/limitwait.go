package admin

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// LimitWait is the full limit a queued run waits for, and who holds it.
type LimitWait struct {
	Key     string        `json:"key"`
	Max     int           `json:"max"`
	Held    int           `json:"held"`              // how many runs hold a slot
	Holders []LimitHolder `json:"holders,omitempty"` // ten at most, and on the API only those the caller may see
	Hidden  int           `json:"hidden,omitempty"`  // how many of the ten the caller may not see
	// Forever: only runs that wait for this very run hold the limit, so the
	// wait does not end by itself (engine.LimitWait.Forever). Summary says in
	// words how it goes on.
	Forever bool   `json:"forever,omitempty"`
	Summary string `json:"summary"`
}

// LimitHolder is a run that holds a slot.
type LimitHolder struct {
	Run    workflow.RunID     `json:"run"`
	Flow   string             `json:"flow"`
	Status workflow.RunStatus `json:"status"`
	Child  string             `json:"child,omitempty"` // the key of the child, or of the Spawn, it waits for
	Above  bool               `json:"above,omitempty"` // a run above this one, which waits for it
}

// limitWait says what a run refused at a full limit waits for; nil when it
// waits for none, or no longer.
func (a *Admin) limitWait(ctx context.Context, row engine.RunRow) (*LimitWait, error) {
	if row.FullKey == "" {
		return nil, nil
	}
	w, err := a.eng.LimitWait(ctx, workflow.RunRef{ID: row.ID})
	if err != nil {
		return nil, err
	}
	n, capped := w.Max.N()
	if w.Key == "" || !capped {
		return nil, nil // it got its slot, or the limit was lifted, since the row was read
	}
	out := &LimitWait{Key: w.Key, Max: n, Held: w.Held, Forever: w.Forever()}
	child := false
	for _, h := range w.Holders {
		out.Holders = append(out.Holders, LimitHolder{Run: h.Ref.ID, Flow: h.Ref.Flow, Status: h.Status, Child: h.Child, Above: h.Ancestor})
		child = child || h.Child != ""
	}
	out.Summary = fmt.Sprintf("Slots held: %d of %d. ", w.Held, n)
	switch {
	case out.Forever:
		out.Summary += "This wait does not end by itself: every slot is held by a run above this one, and that run waits for this one. Raise the limit, or cancel one of them. To keep it from happening again, put ReleaseWhileWaiting on the limit."
	case n == 0:
		out.Summary += "The limit is 0, so no run gets in until somebody raises it."
	case w.Held < n:
		out.Summary += "The rest is in use outside these runs (HeldOutside), and is asked for again."
	case child:
		out.Summary += "The run goes on when a slot is free. A holder waits for a child of its own: if that child needs something this run holds, neither goes on."
	default:
		out.Summary += "The run goes on when a slot is free."
	}
	return out, nil
}

// limit leaves out the holders the caller may not see and counts them.
func (l *runLinks) limit(w *LimitWait) {
	if w == nil {
		return
	}
	kept := make([]LimitHolder, 0, len(w.Holders))
	for _, h := range w.Holders {
		if l.shown(h.Run) {
			kept = append(kept, h)
		}
	}
	w.Holders, w.Hidden = kept, len(w.Holders)-len(kept)
}
