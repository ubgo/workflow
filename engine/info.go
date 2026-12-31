package engine

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/journal"
)

// Get reads the row of a run: its status, version, limits, timing and result,
// but not its history (engine/history reads that). A ref with an id names the
// run; one with a flow and a key names the run that holds the key now. It
// returns ErrNotFound when there is none, and ErrMisuse for a ref with neither.
func (e *Engine) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	return lookup.Run(ctx, e.be, ref)
}

// Info reads what the app may want to show of a run: its status, what it waits
// for and until when, its progress and its times. It returns ErrNotFound when
// there is no such run. limits.WaitOf says who holds a limit that the run waits
// for.
func (e *Engine) Info(ctx context.Context, ref workflow.RunRef) (workflow.RunInfo, error) {
	row, err := lookup.Run(ctx, e.be, ref)
	if err != nil {
		return workflow.RunInfo{}, err
	}
	return infoOf(row), nil // who holds a full limit is limits.WaitOf's answer
}

// infoOf describes a run from its row.
func infoOf(row backend.RunRow) workflow.RunInfo {
	return workflow.RunInfo{
		Ref:        workflow.RunRef{Flow: row.Flow, ID: row.ID},
		Flow:       row.Flow,
		Version:    row.Version,
		Tick:       row.Tick.UTC(),
		Labels:     row.Labels,
		Generation: row.Generation,
		PrevPin:    row.PrevPin,
		Instance:   row.Instance,
		Attempt:    row.Attempt,
		Pin:        row.Pin,
		Status:     row.Status,
		WaitingFor: waitsFor(row),
		NextAt:     row.DueAt,
		Records:    row.Records,
		Progress:   row.Progress,
		Created:    row.Created,
		Ended:      row.Ended,
	}
}

// waitsFor says what a run waits for, a full limit first.
func waitsFor(row backend.RunRow) string {
	if row.FullKey != "" {
		return "a slot of limit " + row.FullKey
	}
	return waitingFor(row.Waits)
}

// waitingFor says what a parked run waits for, in words.
func waitingFor(ws []journal.Waiting) string {
	var out []string
	for _, w := range ws {
		switch {
		case w.Signal != "":
			out = append(out, "signal "+w.Signal)
		case w.Child != "":
			out = append(out, "child "+w.Child)
		case w.Try > 0:
			out = append(out, fmt.Sprintf("retry %d of %d at %s", w.Try, w.Tries, w.Until.Format(time.RFC3339)))
		case !w.Until.IsZero():
			out = append(out, "sleep until "+w.Until.Format(time.RFC3339))
		default:
			out = append(out, string(w.Kind)+" "+w.Key)
		}
	}
	return strings.Join(out, ", ")
}
