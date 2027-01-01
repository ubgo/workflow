package undo_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow/internal/agree"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// row is a story of the table that is told word for word, since a pick at random hardly ever
// comes by it, or since it needs something that the big tables do not have.
type row struct {
	name    string
	payer   string
	by      string
	resets  int
	says    []string // the picks, one after the other
	from    string   // the call that each reset begins from, "" for the charge
	forgets []int    // the attempts whose code forgot workflow.Compensating
	undoes  bool     // the order is undone before the reset, and its next attempt charges at another provider
	cancels bool     // the order is undone, and then somebody cancels the undo run

	said   int
	wrong  string // the first pick that has no such word
	undone map[agree.TryID]bool
}

func (r *row) next(what string, options []string) int {
	if options[0] == "the money is not back" { // a look of the child, which may be saved
		return 0
	}
	if r.said == len(r.says) {
		r.wrong = cmp.Or(r.wrong, what+": the row has no word for it")
		return 0
	}
	n := slices.Index(options, r.says[r.said])
	if n < 0 {
		r.wrong = cmp.Or(r.wrong, fmt.Sprintf("%s: the row says %q, and there is %q", what, r.says[r.said], options))
		n = 0
	}
	r.said++
	return n
}

func (st *story) readers(store journal.InlineStore) agree.Readers {
	return agree.Readers{Store: store, Run: "o", Actions: st.acts(), Undone: st.row.undone, Open: st.isOpen}
}

// undoFirst undoes the order, and notes which calls that gave back.
func (st *story) undoFirst(ctx context.Context, store journal.InlineStore) string {
	res, err := undo.Run(ctx, store, "o", st.acts())
	if err != nil || len(res.Undone) != 1 || len(res.Runs) != 1 {
		return fmt.Sprintf("setting: undone %v, %v", res.Undone, err)
	}
	tries, err := st.readers(store).Tries(ctx, res.Undone)
	if err != nil {
		return "setting: " + err.Error()
	}
	st.row.undone = map[agree.TryID]bool{}
	for _, id := range tries {
		st.row.undone[id] = true
	}
	st.log = append(st.log, fmt.Sprintf("undone %v", res.Undone))
	if !st.row.cancels {
		return ""
	}
	id := res.Runs[0].ID
	if err := cancelRun(ctx, st.base, id); err != nil {
		return "setting: " + err.Error()
	}
	if v, err := st.base.View(ctx, id); err != nil || v.Status != journal.RunCancelled {
		return fmt.Sprintf("setting: the undo run is %s, %v", v.Status, err)
	}
	st.log = append(st.log, "somebody cancels the undo run")
	return ""
}

// holdRow holds that no two who read the history contradict one another at the end of the row.
func (st *story) holdRow(ctx context.Context, store journal.InlineStore) string {
	if st.row.cancels {
		if w := st.undoFirst(ctx, journal.WithCodec(store, noEnd{})); w != "" { // the result of the undo run cannot be sealed, so it does not end
			return w
		}
	}
	if st.row.wrong != "" || st.row.said != len(st.row.says) {
		return fmt.Sprintf("setting: %d of %d words were used; %s", st.row.said, len(st.row.says), st.row.wrong)
	}
	w := st.contradicts(ctx, st.readers(store))
	// Nobody passes over anything here, so undo gives back what is clear, and asks about the rest.
	res, err := undo.Run(ctx, store, "o", st.acts())
	st.log = append(st.log, fmt.Sprintf("undone %v, passed %v, %v", res.Undone, res.Passed, err))
	if left := new(*undo.NotCoveredError); err != nil && !errors.As(err, left) {
		w = cmp.Or(w, "undo does not go through: "+err.Error())
	}
	for i, p := range st.payments {
		if p.back > 1 {
			w = strings.TrimPrefix(fmt.Sprintf("%s; payment %d was given back %d times, and nobody was asked", w, i, p.back), "; ")
		}
	}
	return w
}

// thriceRefunded is a refund that is sent three times: the no settles the first one too, and the
// last one is another request.
var thriceRefunded = []string{
	"made", "gives back", "lost and not made", "failed", "resets",
	"in stock", "gives back", "no", "failed", "resets",
	"in stock", "gives back", "made", "failed",
}

// linkedTooLate is a refund that is made without its link. It is sent twice more under the same
// key, with the link: the no at the end settles the try before it, and not the one that was made.
var linkedTooLate = []string{
	"made", "gives back", "made", "failed", "resets",
	"in stock", "gives back", "lost and not made", "failed", "resets",
	"in stock", "gives back", "no", "failed",
}

// The orders of events in which two who read one history said two things of one charge or refund.
func TestAllWhoReadAHistoryAgree(t *testing.T) {
	for _, r := range []row{
		{
			name: "a child gives the charge back after a no, and its link is forgotten then", payer: "order", by: "child", resets: 1, forgets: []int{2},
			says: []string{
				"made", "gives back", "no", "failed", "resets",
				"in stock", "asks", "made", "gives back", "made", "failed",
			},
		},
		{
			name: "an undo run is cancelled after it gave the charge back", payer: "order", by: "itself", cancels: true,
			says: []string{"made", "ends"},
		},
		{
			name: "a child is given back after its own refund was refused and its charge heard nothing", payer: "parcel", by: "itself", resets: 1,
			says: []string{
				"made", "gives back", "no", "failed", "leaves it", "resets",
				"in stock", "asks", "lost", "ends", "gives all back", "made",
			},
		},
		{
			name: "another action sends the key of a charge that undo gave back", payer: "order", by: "itself", resets: 1, undoes: true,
			says: []string{"made", "ends", "resets", "in stock", "asks", "made", "ends"},
		},
		{
			name: "a child gives the charge back after no answer and a no, and its link is forgotten then", payer: "order", by: "child", resets: 2,
			from: "own-refund#0", forgets: []int{3}, says: thriceRefunded,
		},
		{
			name: "a Do gives the charge back after no answer and a no, and its link is forgotten then", payer: "order", by: "itself", resets: 2,
			from: "own-refund#0", forgets: []int{3}, says: thriceRefunded,
		},
		{
			name: "a child gives the charge back without its link, and then hears nothing and a no with it", payer: "order", by: "child", resets: 2,
			from: "own-refund#0", forgets: []int{1}, says: linkedTooLate,
		},
		{
			name: "a Do gives the charge back without its link, and then hears nothing and a no with it", payer: "order", by: "itself", resets: 2,
			from: "own-refund#0", forgets: []int{1}, says: linkedTooLate,
		},
	} {
		t.Run(r.name, func(t *testing.T) {
			st := &story{row: &r, payer: r.payer, how: "keyed", by: r.by, moves: r.undoes, resets: r.resets, refunds: map[string][]*payment{}}
			if w := st.play(); w != "" {
				t.Errorf("%s:\n  %s", w, strings.Join(st.log, "\n  "))
			}
		})
	}
}
