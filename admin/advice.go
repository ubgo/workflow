package admin

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// Advice is what an operator can do about a changed or failed run, in the
// order to try.
type Advice struct {
	Summary string `json:"summary"`
	Steps   []Step `json:"steps"`
}

// Step is one way out. Op is the admin operation that does it ("" when the
// step is outside the admin: a deploy); Supported is false when this backend
// cannot do Op.
type Step struct {
	Op        Operation      `json:"op,omitempty"`
	Run       workflow.RunID `json:"run,omitempty"` // the run the step is about, when it is another run
	Title     string         `json:"title"`
	Detail    string         `json:"detail"`
	Supported bool           `json:"supported"`
}

// adviceFor is the advice for a changed or failed run.
func adviceFor(d RunDetail, vs []engine.VersionCount, f Features) *Advice {
	can := func(op Operation) bool {
		for _, o := range f.Operations {
			if o.Operation == op {
				return o.Supported
			}
		}
		return false
	}
	step := func(op Operation, title, detail string) Step {
		return Step{Op: op, Title: title, Detail: detail, Supported: op == "" || can(op)}
	}
	var served []string
	pinServed := false
	for _, v := range vs {
		if v.Flow != d.Flow || !v.Served {
			continue
		}
		if v.Pin == d.Pin {
			pinServed = true
			continue
		}
		served = append(served, strconv.Itoa(v.Pin))
	}
	slices.Sort(served)
	from := "the call that differs, or from the start"
	if d.Status == workflow.StatusFailed {
		from = "the call that failed"
	}
	reset := step(OpReset, "Reset it from "+from,
		"Preview the reset first: it lists the calls that run again and the effects that have no key. Calls before the point stay; calls at or after it run again under the code deployed now, each under the key it had.")
	cancel := step(OpCancel, "Cancel it",
		"End the run here. If the work still has to happen, start a new run.")
	a := &Advice{}
	switch d.Status {
	case workflow.StatusChanged:
		a.Summary = fmt.Sprintf("The code deployed for flow %s version %d no longer makes the calls this run saved, so the run stopped at the first difference. Nothing after it ran, and nothing ran twice. A change to the calls a flow makes needs a new Version, with the old body kept for the runs that started on it.", d.Flow, d.Pin)
		a.Steps = append(a.Steps, step("", "Deploy the old body again",
			fmt.Sprintf("Put the body that started this run back as version %d of %s, beside the new code under a higher Version. Then resume this run: the old body finishes it.", d.Pin, d.Flow)))
		a.Steps = append(a.Steps, step(OpResume, "Resume it", "After the old body is deployed again, resume the run: its next pass runs on that body."))
		moveDetail := "No other version of this flow is served now. Once one is, move the run to a version whose body makes the same calls as its history, then resume it."
		if len(served) > 0 {
			moveDetail = fmt.Sprintf("Versions served now: %s. Move the run to one whose body makes the same calls as its history, then resume it. A move that does not fit stops it as changed again, with nothing repeated.", strings.Join(served, ", "))
		}
		a.Steps = append(a.Steps, step(OpMove, "Move it to a version that fits", moveDetail))
		a.Steps = append(a.Steps, reset, cancel)
	case workflow.StatusFailed:
		a.Summary = "The run's code returned an error it did not handle. The run has not ended: it waits for an operator."
		a.Steps = append(a.Steps, step(OpResume, "Fix the cause, then resume it",
			"Fix what made it fail (a service that was down, a wrong setting), then resume: the run goes on as it stands, and no finished call runs again. A plain job that failed cannot be resumed: start it again."))
		a.Steps = append(a.Steps, reset, cancel)
	}
	if !pinServed {
		a.Summary += fmt.Sprintf(" No worker serves version %d of %s now, so a resumed run waits until one does.", d.Pin, d.Flow)
	}
	return a
}

// childAdvice is the first step for a run stopped because a child stopped as
// changed: the child is what needs fixing.
func childAdvice(child workflow.RunID) Step {
	return Step{Op: "", Run: child, Supported: true, Title: "Fix the child run " + string(child),
		Detail: "A child this run waits on stopped as changed. Fix the child (open it): this run needs nothing and wakes by itself when the child is resumed, reset or cancelled."}
}
