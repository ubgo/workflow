package agree

import (
	"cmp"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// The notes of a plan that say of a charge that it stands, without the words that noteOf knows.
var (
	// olderNote is of what older attempts did with no key: its second part names them.
	olderNote = regexp.MustCompile(`^(\S+#\d+|the body) was done in attempts? (.+) too, with no key: `)
	// besideNote is of what the body did after a call that failed: its part names the calls.
	besideNote = regexp.MustCompile(` failed, and made (.+): if a call that failed works this time `)
)

// undoWords are what the error of a run says behind the name of a charge that an undo may have
// given back.
var undoWords = regexp.MustCompile(` \(an undo [^()]*\)`)

// speaksOfUndo reports whether a text says that an undo began.
func speaksOfUndo(text string) bool { return strings.Contains(text, "undo") }

// holdUndoWords holds every text that names a charge of the run as standing, or as not given back,
// to what Standings knows: where an undo of it began, the text has to say so, or a person who reads
// it gives the charge back by hand once more. The same holds of a refund that nobody knows the end of
// (doubtwords.go).
func (q Readers) holdUndoWords(h *history, s *said, read journal.ReadRun) (found []Contradiction) {
	v := h.views[q.Run]
	say := func(kind, name, text string) {
		found = append(found, Contradiction{kind, name + ": " + text})
	}
	const inNote = "a note of a reset's plan names a charge without the undo of it that began"
	holdQuestions(v, s, read, say)
	for _, plan := range plansOf(v, read) {
		holdNoteDoubt(v, s, plan, say)
		for _, note := range plan.Notes {
			if m := olderNote.FindStringSubmatch(note); m != nil {
				for part := range strings.SplitSeq(m[2], " and ") {
					number, _, _ := strings.Cut(part, " ")
					attempt, _ := strconv.Atoi(number)
					if key := strings.TrimPrefix(m[1], "the body"); hasBegun(v, s.all, key, attempt) && !speaksOfUndo(part) {
						say(inNote, m[1], note)
					}
				}
			}
			if m := besideNote.FindStringSubmatch(note); m != nil {
				for part := range strings.SplitSeq(m[1], ", ") {
					if key, _, _ := strings.Cut(part, " "); hasBegun(v, s.all, key, 0) && !speaksOfUndo(part) {
						say(inNote, key, note)
					}
				}
			}
		}
	}
	if v.Status != journal.RunFailed || v.Err == nil {
		return found
	}
	before := v // as the run knew itself when it failed: an undo of its last attempt began later
	before.Undone = nil
	var all []journal.Standing
	err := journal.Standings(func(id journal.RunID) (journal.View, error) {
		if id == v.Run {
			return before, nil
		}
		return read(id)
	}, v.Run, func(x journal.Standing) error {
		all = append(all, x)
		return nil
	})
	if err != nil {
		return found
	}
	text, knew := h.textOf(v), &said{all: all}
	h.holdSince(text, knew, say, v.Err.Msg)
	h.holdQuoted(v, text, knew, say)
	if !text.isList {
		return found
	}
	h.holdErrorDoubt(v, text.list, knew, say)
	for name := range strings.SplitSeq(text.list, ", ") {
		key, _, _ := strings.Cut(name, " ")
		attempt := v.Attempt
		if of := ofAttempt.FindStringSubmatch(name); of != nil {
			attempt, _ = strconv.Atoi(of[1])
		}
		if hasBegun(v, all, key, attempt) && !speaksOfUndo(name) {
			say("the error of the run names a charge as not given back without the undo of it that began", name, v.Err.Msg)
		}
	}
	return found
}

// plansOf are the plan of a reset from the start, and where that is refused for an undo the plans of
// the ways that the refusal offers.
func plansOf(v journal.View, read journal.ReadRun) (out []journal.ResetPlan) {
	plan, err := journal.PlanReset(v, journal.ResetRequest{From: journal.FromStart}, read)
	if err == nil {
		return append(out, plan)
	}
	var refused *journal.ForwardError
	if !errors.As(err, &refused) {
		return nil
	}
	for _, way := range refused.Ways {
		if way.Reset == nil {
			continue
		}
		if plan, err := journal.PlanReset(v, *way.Reset, read); err == nil {
			out = append(out, plan)
		}
	}
	return out
}

// hasBegun reports whether an undo began of each try of the run's own call that is open, in the
// attempt, or in any when that is 0.
func hasBegun(v journal.View, all []journal.Standing, key string, attempt int) bool {
	isOf := func(x journal.Standing) bool {
		return x.Path == "" && x.Generation == v.Generation && x.Record.Key == key && isOpen(x) && cmp.Or(attempt, x.Attempt) == x.Attempt
	}
	return slices.ContainsFunc(all, isOf) &&
		!slices.ContainsFunc(all, func(x journal.Standing) bool { return isOf(x) && !x.UndoBegan })
}
