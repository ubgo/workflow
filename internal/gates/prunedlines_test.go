package gates

import (
	"go/ast"
	"go/token"
	"slices"
	"strings"
	"testing"
)

// historyReaders are the functions that read the attempts and generations of a run, each
// with what it makes of one that was pruned. All that is left of that is a line with no
// calls and no instance, so a reader that looks for calls finds none. Whoever takes that for
// "it did nothing" may charge or refund twice.
var historyReaders = map[string]string{
	// These ask the line.
	"journal/childstart.go prunedSignals":      "looks for the line whose signals are gone",
	"journal/compensation.go childrenBegan":    "a line that had children says that nobody knows",
	"journal/compensation.go triesBefore":      "a line of which something stood counts as a try",
	"journal/forward.go effectBelowWithoutKey": "a line of which something stood may have no key",
	"journal/forward.go findGivenBack":         "asks the line whether it gave something back",
	"journal/forward.go mayHaveStoodPruned":    "asks the line",
	"journal/plannotes.go notesOnOlder":        "has a note of its own for a line",
	"journal/plannotes.go unknownBefore":       "names the line",
	"journal/prune.go GaveBack":                "asks the line",
	"journal/questions.go visit":               "asks the line for its signals; notesOnNoKey and the questions tell of the rest",
	"journal/reset.go heldIn":                  "a line of which something stands or may holds every refused key",
	"journal/stands.go Stands":                 "a line of which something stood is listed",
	"journal/stands.go own":                    "a line has a word of its own",
	"journal/stands.go AskedAgain":             "is asked about a line, and passes over the others: each has a refusal of its own",
	"undo/givenback.go noteGivenBackByName":    "a line is noted where it is planned (refuseMissingGenerations)",
	"undo/parents.go checkParentLink":          "a line that had children may have started this one",
	"undo/plan.go refuseMissingGenerations":    "refuses what a line cannot tell",
	"undo/skipnames.go noteNames":              "a line has a name",
	"undo/digests.go digestOf":                 "a prune changes the digest",
	"undo/names.go highestGeneration":          "a line has its number",
	"undo/names.go namerFor":                   "a line has its numbers",
	"journal/plan.go highestGeneration":        "a line has its number",
	"journal/left.go sayWhatIsLeft":            "reads Stands, which lists a line",
	"journal/left.go attemptBefore":            "counts attempts, and a line keeps the number of its own",
	"journal/children.go childEnd":             "reads Stands, which lists a line",
	"undo/compensations.go namesOfStanding":    "a line is neither a body nor a Run: refuseMissingGenerations tells of it",
	"journal/forward.go stood":                 "names calls, and Begun.StoodPruned tells of a line",
	"journal/plannotes.go notesOnDone":         "names calls, and notesOnOlder tells of a line",
	"journal/plannotes.go notesOnEarlier":      "names calls, and notesOnOlder tells of a line",
	"journal/plannotes.go doneUnder":           "names calls, and notesOnOlder tells of a line",
	"journal/plannotes.go secondOne":           "names calls, and notesOnOlder tells of a line",
	"journal/plannotes.go notesOnReplaced":     "names children, and notesOnOlder tells of a line",
	"journal/plannotes.go notesOnLeft":         "names children, and notesOnOlder tells of a line",
	"journal/plannotes.go childrenLeftBehind":  "names children, and notesOnOlder tells of a line",
	"journal/plan_beside.go besideFailed":      "names calls, and notesOnOlder tells of a line",
	"journal/plan_beside.go notesOnBeside":     "the current attempt",
	"journal/plannotes.go noteOnBody":          "the current attempt",
	"journal/plan.go run":                      "has the notes of a line from notesOnOlder",
	"journal/judge.go hasEarlierAttempt":       "for a line on a page that names the children left behind: those of a pruned one are gone",
	"journal/left.go emptiedCalls":             "the word of a child that is lost empties no call",
	"journal/left.go leftByGroup":              "a word that is not found counts as something left",
	"journal/questions.go runsFor":             "the parent's own line stands for the runs it lost",
	"journal/questions.go childCalls":          "looks into children, and a line stands for those it lost",
	"journal/questions.go isAskedAbout":        "looks into children, and a line stands for those it lost",
	"journal/plan.go lookIntoChildren":         "looks into children, and a line stands for those it lost",
	"journal/stands.go startedRuns":            "yields children, and a line stands for those it lost",
	"journal/plan.go childrenOf":               "links of children, and a line stands for those it lost",
	"undo/children.go checkGivenBack":          "asks whether children stopped, and those of a line had all ended",
	"undo/children.go childRuns":               "refuseMissingGenerations refuses a line that had children",
	"undo/effects.go resetMarks":               "links of children at calls of now, and a line names no call",
	"undo/steprun.go readUndoRun":              "asked about an undo run, which has one generation: nothing of it is pruned before it is deleted",
	"undo/plan.go records":                     "refuseMissingGenerations refuses a line that did something",
	"journal/plan.go hasFamily":                "asks for a way to read children, and those of a line are not read",
	"journal/plan.go callsByKey":               "what NextKey can name: a call that is gone cannot be named, and that is refused",
	"journal/plan.go standIn":                  "what NextKey can name: a call that is gone cannot be named, and that is refused",
	"journal/plan.go setResetPoint":            "a call that is gone is no point to go back to, and that is refused",
	"journal/plannotes.go stretchWith":         "looks for a call it already has",
	"journal/plan.go generations":              "a line has no calls that run again",
	"journal/children.go startAgain":           "the children of a line are all final",
	"journal/children.go offerPast":            "childstart refuses a line that took signals before",
	"journal/forward.go family":                "goes into children, and the line above says what they came to",
	"journal/ways.go callAbove":                "the current attempt of the run above",
	"journal/lease.go Above":                   "a line has the instance of its generation (instanceOf)",
	"journal/table.go declinesOf":              "the counts of calls it has, and a pruned attempt asks of none",
	"journal/table.go instances":               "a line has the instance of its generation (instanceOf)",
	"journal/childstart.go missing":            "the current attempt",
	"journal/judge.go judge":                   "the current attempt",
	"journal/judge.go replacementAdvice":       "the current attempt",
	"journal/forward.go checkForwardOnly":      "the current attempt; findGivenBack asks a line",
	"journal/reset.go refusedKeys":             "the current attempt; heldIn asks a line",
	"journal/stands.go stretches":              "gives every line to its caller",
	"journal/store.go view":                    "copies every line",
	"journal/view.go calls":                    "the current attempt",
	"journal/wenton.go noteWentOn":             "a line of the generation says from then on that something may stand",
	"journal/wenton.go asTold":                 "copies every line: it has no child and no mark",
	"journal/table.go stretchFor":              "its caller asks whether it is a line",
	"journal/store.go generationOf":            "a late end for a generation that is gone is kept by its number alone",
	"journal/delivered.go hasDelivery":         "a prune forgets the ids of deliveries, and its doc says so",
	"journal/view.go withUndone":               "an index of compensations; a run that gave something back never starts again, so no later attempt asks for those of a line",

	// A child that gave something back is never started again (findGivenBack asks the line),
	// so there is no later attempt that a compensation in a line could speak for. And one
	// that is part of a compensation is not either, when its line did anything
	// (effectBelowWithoutKey). The attempts of one generation are pruned together.
	"journal/compensation.go compensations": "no attempt comes after a line that gave something back",
	"journal/compensation.go sameWork":      "a later attempt is never pruned before an older one that shares its work (isNeededByOlder)",
	"journal/stands.go hasTriedToUndo":      "a later attempt is never pruned before an older one that shares its work (isNeededByOlder)",
	"journal/forward.go owed":               "no attempt comes after a line that gave something back",
	"journal/childstart.go hasLink":         "no attempt comes after a line that gave something back",
	"journal/stands.go linkedChildren":      "no attempt comes after a line that gave something back",
	"journal/stands.go callsOf":             "no attempt comes after a line that gave something back",
	"journal/stands.go CompensatingCalls":   "no attempt comes after a line that gave something back",
	"journal/stands.go MayHaveUndone":       "a pruned line has no calls: nobody can name one of it, and none is of the current attempt",
	"journal/forward.go hasOlderAttempt":    "for owed and stood: see there",
	"journal/plan.go newKeys":               "no attempt comes after a line that gave something back",
	"journal/forward.go whyNotRepeatable":   "no attempt comes after a line that gave something back",
	"journal/forward.go childBlockers":      "no attempt comes after a line that gave something back, itself or below it",
	"journal/forward.go movedItems":         "as childBlockers: no attempt comes after a line that gave something back",
	"journal/forward.go couldUndoTwice":     "no attempt of a run that gives something back comes after a line that did anything",
	"journal/forward.go blockersAbove":      "a child of a line is let go, and never starts again",
	"journal/plannotes.go laterAction":      "a later attempt is never pruned before an older one that shares its work (isNeededByOlder)",

	// The prune itself.
	"journal/prune.go OldestGeneration":      "passes over lines",
	"journal/prune.go PruneOld":              "passes over lines",
	"journal/prune.go isNeededByOlder":       "a line needs nothing any more",
	"journal/prune.go leaveLines":            "writes the lines",
	"journal/prune.go stretchesOfGeneration": "passes over lines, but for the attempt that began a generation",
	"journal/prune.go whatStood":             "reads what the lines are to say",
}

// TestEveryReaderOfHistoryKnowsWhatAPruneLeaves: a new reader of a run's attempts needs a
// look at what it makes of one that was pruned, and a line in the table.
func TestEveryReaderOfHistoryKnowsWhatAPruneLeaves(t *testing.T) {
	checkReaders(t, historyReaders, []string{"Past", "stretches()", "Stands()"}, "the attempts of a run", "what it makes of a pruned one")
}

// standReaders are the functions that ask what a run did that stands, each with what it
// makes of a call whose child told that nothing of it is left: the child gave all of it back
// itself. The call is among the Stands all the same. Whoever says that it stands sends a
// person to look for money that is back, or keeps a flow from its other way.
var standReaders = map[string]string{
	"journal/forward.go stood":              "asks notEmptied",
	"journal/plannotes.go unknownBefore":    "asks notEmptied",
	"journal/plannotes.go notesOnOlder":     "asks notEmptied",
	"journal/left.go sayWhatIsLeft":         "asks left, which asks notEmptied",
	"journal/children.go childEnd":          "asks left; NoEffect says that nothing was done at all",
	"journal/prune.go whatStood":            "asks left; Stood of a line says that something was done",
	"journal/plannotes.go notesOnDone":      "passes over calls of children: the notes on the children look into them",
	"journal/plannotes.go doneUnder":        "asked about a Do alone",
	"journal/plannotes.go secondOne":        "asked about a Do alone",
	"journal/plan_beside.go besideFailed":   "asks its caller, who looks into the child",
	"journal/plan.go newKeys":               "a run that gives something back, where a new key is refused for whatever was done",
	"journal/stands.go own":                 "passes over calls of children: the walk looks into them",
	"journal/stands.go AskedAgain":          "names the call: what the child gave back may be what the line speaks for too",
	"undo/givenback.go noteGivenBackByName": "bodies and Runs alone",
	"undo/compensations.go namesOfStanding": "bodies and Runs alone",
	"undo/steprun.go readUndoRun":           "asked about an undo run, whose one call is a Do",
	"undo/plan.go records":                  "asked about a Do alone: planChildren looks into the children",
}

// TestEveryReaderOfWhatStandsKnowsAnEmptiedChild: a new reader needs a look at it, and a
// line in the table.
func TestEveryReaderOfWhatStandsKnowsAnEmptiedChild(t *testing.T) {
	checkReaders(t, standReaders, []string{"Stands()"}, "what of a run stands", "what it makes of a child that left nothing")
}

// checkReaders holds a table of the functions of packages journal and undo that read a
// field or call a method with one of the names against the code. A method has "()" after its
// name.
func checkReaders(t *testing.T, table map[string]string, names []string, reads, unknown string) {
	t.Helper()
	found := map[string]bool{}
	source(t, func(name string, fset *token.FileSet, f *ast.File) {
		in := strings.HasPrefix(name, "journal/") && strings.Count(name, "/") == 1 || strings.HasPrefix(name, "undo/")
		if !in || strings.HasSuffix(name, "_test.go") {
			return
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			called := map[ast.Expr]bool{}
			ast.Inspect(fn, func(n ast.Node) bool {
				if c, ok := n.(*ast.CallExpr); ok {
					called[c.Fun] = true
				}
				s, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				what := s.Sel.Name
				if called[s] {
					what += "()"
				}
				if !slices.Contains(names, what) {
					return true
				}
				at := name + " " + fn.Name.Name
				if !found[at] && table[at] == "" {
					t.Errorf("%s: %s reads %s, and the table of this test does not know %s", fset.Position(n.Pos()), fn.Name.Name, reads, unknown)
				}
				found[at] = true
				return true
			})
		}
	})
	for at := range table {
		if !found[at] {
			t.Errorf("%s does not read %s any more: take it out of the table", at, reads)
		}
	}
}
