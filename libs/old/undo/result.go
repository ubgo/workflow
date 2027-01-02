package undo

import (
	"github.com/ubgo/workflow"
)

// Result lists the effects that stand undone, in the order Run reached them:
// those this call undid and those an earlier call had undone already.
type Result struct {
	// Undone names each effect by its call, as Skip takes it: "charge#0", or
	// "pay#0/charge#0" in a child.
	Undone []string `json:"undone"`

	// Runs is the undo run of each effect in Undone, in the same order.
	Runs []workflow.RunRef `json:"runs,omitempty"`

	// Passed names every Run whose work stands or may stand, in the target and
	// its children: a Run has no undo, so undo passes over it. Those marked
	// ReadOnly or NoEffect, those a done compensation undid and those Skip
	// names are not in it. One of which a refund may have worked, or not, is not covered
	// ([NotCovered]).
	Passed []string `json:"passed,omitempty"`

	// GivenBack is what the flow gave back itself, in the target and its children: Run
	// takes all of it for given back. A flow that linked a refund of a part has the rest
	// of the charge here too, and nothing else tells you: see workflow.Compensating. An
	// error of Run lists what it refuses, and this only when it began to undo.
	GivenBack []GivenBack `json:"givenBack,omitempty"`

	// Skipped is what Skip named. This undo did not look at it and leaves no mark. That does not
	// say that it stands: an earlier undo, the flow or a person may have given it back, so refund
	// nothing by this list alone. Read it to see that you named what you meant: after a reset
	// "pay#0" is the newest payment, and "a1/pay#0" that of attempt 1.
	Skipped []Skipped `json:"skipped,omitempty"`
}
