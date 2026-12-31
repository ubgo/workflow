package journal

import (
	"reflect"
	"testing"
)

// notInView names each field of a RunState that a View does not show under the
// same name, and why.
var notInView = map[string]string{
	"Schema":       "of the store's own format",
	"StartWriter":  "Writer shows who wrote the current input",
	"StartCodec":   "InputCodec shows the codec of the current input",
	"OutputWriter": "a parent gets it with the child's end",
	"LookAgain":    "a note of the prune to itself",
	"Token":        "a secret of the holder of the lease",
	"Operator":     "of the lease",
	"Wake":         "of the pass that runs now",
	"Held":         "DueAt shows until when",
	"ChangedBy":    "Err names the child",
	"ChangedAt":    "only moves the clocks when the run goes on",
	"BodySnoozes":  "only the retry policy counts them",
	"BodyReclaims": "only the pass that begins next reads it",
	"SlowWrites":   "only the pass that begins next reads it",
	"BodyStarted":  "BodyEnd shows whether a body began",
	"BodyNew":      "of the pass that runs now",
	"BodyUnsure":   "part of BodyKeyed and BodyEnd",
	"BodyCut":      "only the pass that begins next reads it",
	"Refused":      "Err says so",
	"KeepDone":     "a choice of the reset, for the starts of children",
	"DropSignals":  "a choice of the reset, for the starts of children",
	"Seq":          "a counter of the store",
	"Rev":          "a counter of the store",
	"SignalCount":  "a counter of the store",
	"Delivered":    "what the store dedupes deliveries by",
	"Groups":       "the ends reach Records as signals",
	"AskedBy":      "who the store wakes when the attempt ends",
	"stub":         "set only on what is no run",
	"Calls":        "in Records and Inputs",
	"Signals":      "in Records",
}

// TestViewShowsEveryField wants each field of a RunState in the View, or in the
// list of those left out with the reason, so that a new field is never forgotten.
func TestViewShowsEveryField(t *testing.T) {
	view, state := reflect.TypeFor[View](), reflect.TypeFor[RunState]()
	names := map[string]bool{}
	for _, f := range reflect.VisibleFields(state) {
		if f.Anonymous { // its own fields are listed too
			continue
		}
		names[f.Name] = true
		_, shown := view.FieldByName(f.Name)
		switch why, left := notInView[f.Name]; {
		case !shown && !left:
			t.Errorf("RunState.%s is not in View: add it there, or say in notInView why not", f.Name)
		case shown && left:
			t.Errorf("RunState.%s is in View, and notInView leaves it out: %s", f.Name, why)
		}
	}
	for name := range notInView {
		if !names[name] {
			t.Errorf("notInView names %s, which RunState has not", name)
		}
	}
}
