package admin

import (
	"context"
	"fmt"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/limits"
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
func (a *Admin) limitWait(ctx context.Context, row backend.RunRow) (*LimitWait, error) {
	if row.FullKey == "" {
		return nil, nil
	}
	w, err := limits.WaitOf(ctx, a.eng.Backend(), workflow.RunRef{ID: row.ID})
	if err != nil {
		return nil, err
	}
	n, capped := w.Max.N()
	if w.Key == "" || !capped {
		return nil, nil // it got its slot, or the limit was lifted, since the row was read
	}
	out := &LimitWait{Key: w.Key, Max: n, Held: w.Held, Forever: w.Forever()}
	for _, h := range w.Holders {
		out.Holders = append(out.Holders, LimitHolder{Run: h.Ref.ID, Flow: h.Ref.Flow, Status: h.Status, Child: h.Child, Above: h.Ancestor})
	}
	out.Summary = out.summary()
	return out, nil
}

// summary says how the wait goes on, from the holders that are listed.
func (w *LimitWait) summary() string {
	s := fmt.Sprintf("Slots held: %d of %d. ", w.Held, w.Max)
	switch {
	case w.Forever:
		s += "This wait does not end by itself: every slot is held by a run above this one, and that run waits for this one. Raise the limit, or cancel one of them. To keep it from happening again, put ReleaseWhileWaiting on the limit."
	case w.Max == 0:
		s += "The limit is 0, so no run gets in until somebody raises it."
	case w.Held < w.Max:
		s += "The rest is in use outside these runs (HeldOutside), and is asked for again."
	case slices.ContainsFunc(w.Holders, func(h LimitHolder) bool { return h.Child != "" }):
		s += "The run goes on when a slot is free. A holder waits for a child of its own: if that child needs something this run holds, neither goes on."
	default:
		s += "The run goes on when a slot is free."
	}
	return s
}

// limit leaves out the holders the caller may not see and counts them. The
// summary then says nothing of what they do.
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
	w.Summary = w.summary()
}
