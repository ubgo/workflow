package gates

import "testing"

// endReaders are the functions that read when a call or a run ended, or when a run was last
// at work, each with why it may. For a call that nobody waits for any more, a Call or a try
// whose Timeout passed, Ended is when the wait was over: its child or its action may work on.
// Whoever takes it for "nothing happens after this" may give a charge back twice.
var endReaders = map[string]string{
	"journal/compensation.go lastAtWork": "isKnownToBeOver says beside it whether that is the end",
	"journal/compensation.go forEffect":  "the last pass of a run, and only a doubt more",
	"journal/compensation.go isShortOf":  "the last pass of the run that did the work; one that runs is asked about",
	"journal/left.go untold":             "the run itself at its own end",
	"journal/plannotes.go plannedCalls":  "for a person to read, beside Unknown",
	"journal/prune.go OldestGeneration":  "the end of a generation, whose pass is over",
	"journal/prune.go PruneOld":          "the end of a generation, whose pass is over; its children are asked",
	"journal/prune.go isOld":             "the end of a generation, whose pass is over",
	"journal/prune.go leaveLines":        "copies it",
	"journal/undone.go AgesFrom":         "the end of the run itself, for the age that a prune counts",
	"journal/reset.go moveFrom":          "writes it",
	"journal/runstate.go close":          "writes it",
	"journal/seen.go markOf":             "another end is another mark",
	"journal/settle.go Settle":           "writes it",
	"journal/settle.go giveBack":         "writes it",
	"journal/trace.go noteDeadPass":      "writes it: when the worker was found dead",
	"journal/store.go stamp":             "writes it: the store's time for the end of a refund",
	"journal/store.go hasSameEnd":        "only whether there is one: the same end saved a second time",
	"journal/store.go view":              "copies it",
	"undo/digests.go digestOf":           "another last pass is another digest",
}

// TestEveryReaderOfAnEndWasLookedAt: a new reader of the end of a call or a run needs a
// look at what goes on after it, and a line in the table.
func TestEveryReaderOfAnEndWasLookedAt(t *testing.T) {
	checkReaders(t, endReaders, []string{"Ended", "LastPass"}, "when a call or a run ended", "what may go on after it")
}

// undoingReaders are the functions that ask by one mark alone whether a run gives something
// back, each with why. A run under a compensation has Parent.Undoing, and an undo run has
// UndoOf: whoever asks for one of the two lets the other give money back twice.
var undoingReaders = map[string]string{
	"journal/lease.go givesBack":          "asks for both",
	"journal/lease.go GivesBack":          "asks for both",
	"journal/lease.go isUndoing":          "one of the two",
	"journal/childstart.go startChild":    "writes it",
	"journal/forward.go checkForwardOnly": "the mark of a child, which the start of it has just set by GivesBack",
	"journal/forward.go undoneAgain":      "only an undo run: ownBlockers has the others",
	"journal/store.go newRun":             "writes it",
	"journal/store.go view":               "copies it",
	"journal/ways.go effects":             "runs below another one, and an undo run is below none",
	"undo/parents.go checkNoUndo":         "only an undo run: checkParentLink has the others",
	"undo/steprun.go Begin":               "writes it",
}

// TestWhatGivesSomethingBackIsAskedOnce: a new reader of one of the marks needs a line in
// the table, or asks GivesBack.
func TestWhatGivesSomethingBackIsAskedOnce(t *testing.T) {
	checkReaders(t, undoingReaders, []string{"Undoing", "isUndoing()", "UndoOf"}, "one mark of a run that gives something back", "why that one is enough: ask GivesBack")
}
