package undo

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// Seen makes Run undo only what somebody saw: mark is the Mark of the Preview they looked
// at. When one of the runs went on since, as after a reset, or when Run would undo other
// effects, it returns journal.ErrPlanChanged and undoes nothing: call Plan again. What an
// earlier Run undid is no change, so after a crash the same mark goes on. Nor is a cancel of a
// run that had failed or changed, so you can plan, show the plan, cancel the run, and undo
// with that mark. "" is not checked.
func Seen(mark string) Option { return seenOption(mark) }

type seenOption string

func (m seenOption) undoOpt(c *settings) { c.seen = string(m) }

// mark is a digest of the runs the plan read and of the effects it would undo.
func (p plan) mark() string {
	h := sha256.New()
	for _, run := range slices.Sorted(maps.Keys(p.digests)) {
		fmt.Fprintf(h, "%q %s\n", run, p.digests[run])
	}
	for _, e := range p.effects {
		fmt.Fprintf(h, "%q %q %q\n", e.Path, e.Action, undoRunID(e))
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// checkSeen refuses a plan that is not the one with the mark seen.
func (p plan) checkSeen(target journal.RunID, seen string) error {
	if seen == "" || seen == p.mark() {
		return nil
	}
	return fmt.Errorf("%w: run %s: call Plan again, look at it, and undo with the new mark; nothing was undone", journal.ErrPlanChanged, target)
}
