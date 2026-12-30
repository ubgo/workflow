package admin

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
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
		"Preview the reset first: it lists the calls that run again and the effects that have no key. Calls before the point stay; calls at or after it run again under the code deployed now, each under the key it had. A run that gave something back goes only forward: such a reset is refused, the refusal lists what was done, given back and still stands, and the work goes on in a new run.")
	cancel := step(OpCancel, "Cancel it",
		"End the run here. If the work still has to happen, start a new run.")
	a := &Advice{}
	if d.Job {
		a.job(d, served, step, cancel)
		if !pinServed {
			a.Summary += fmt.Sprintf(" No worker serves version %d of %s now, so a reset run waits until one does.", d.Pin, d.Flow)
		}
		return a
	}
	switch {
	case d.unsettled():
		a.Summary = "This run has to make a child again, and what the child did before stands, or may: doing it again could charge someone twice. The code is not at fault, and nothing was made again. An operator has to say what became of it."
		a.Steps = append(a.Steps, step(OpReset, "Check what the error names, then reset with the answer it writes out",
			"The run's error names each effect in question, and the reset to make: from which call, and which calls take a new key (NextKey). A plain resume or reset stops at the same question while nothing about that child changed."), cancel)
	case d.Status == workflow.StatusChanged:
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
	case d.Status == workflow.StatusFailed:
		a.Summary = "The run's code returned an error it did not handle. The run has not ended: it waits for an operator."
		a.Steps = append(a.Steps, step(OpResume, "Fix the cause, then resume it",
			"Fix what made it fail (a service that was down, a wrong setting), then resume: the run goes on as it stands, and no finished call runs again."))
		a.Steps = append(a.Steps, reset, cancel)
	}
	if !pinServed {
		a.Summary += fmt.Sprintf(" No worker serves version %d of %s now, so a resumed run waits until one does.", d.Pin, d.Flow)
	}
	return a
}

// unsettled reports whether the run stopped with a question about a child it
// has to make again, or because a child of it did.
func (d RunDetail) unsettled() bool {
	return d.Status == workflow.StatusChanged && d.Error != nil && slices.Contains(strings.Split(d.Error.Code, "+"), journal.CodeUnsettled)
}

// job is the advice for a plain job: it saved no call to go on over, so it is
// never resumed, and a reset from its body runs it again.
func (a *Advice) job(d RunDetail, served []string, step func(op Operation, title, detail string) Step, cancel Step) {
	again := "It runs again from its beginning, under the key it had."
	if d.Status == workflow.StatusChanged {
		a.Summary = fmt.Sprintf("Version %d of flow %s, as deployed, cannot run this plain job.", d.Pin, d.Flow)
		a.Steps = append(a.Steps, step("", "Deploy a body that can run it", fmt.Sprintf("Put a body that reads this job's input back as version %d of %s. Then reset the job.", d.Pin, d.Flow)))
		if len(served) > 0 {
			a.Steps = append(a.Steps, step(OpMove, "Or move it to a version that fits", fmt.Sprintf("Versions served now: %s. Move the job to one that reads its input, then reset it.", strings.Join(served, ", "))))
		}
	} else {
		a.Summary = "This plain job's code returned an error. The run has not ended: it waits for an operator."
	}
	title := "Fix the cause, then reset it from ~body"
	if d.BodyUnknown {
		a.Summary += " Its work may have happened all the same: nobody knows how far a try of it came."
		title = "Check whether it did its work, then reset it from ~body"
		again += " Work that a try did already is done twice, unless it is deduplicated by that key."
	}
	a.Steps = append(a.Steps, step(OpReset, title, again+" A plain job saved no call to go on over, so it cannot be resumed."), cancel)
}

// childAdvice is the first step for a run stopped because a child stopped as
// changed: the child is what needs fixing.
func childAdvice(child workflow.RunID, unsettled bool) Step {
	if unsettled {
		return Step{Op: "", Run: child, Supported: true, Title: "Answer it on the child run " + string(child),
			Detail: "The question is about a child of that run. Open it and answer it there: this run then needs nothing and wakes by itself. Or answer it here, for everything in that child at once."}
	}
	return Step{Op: "", Run: child, Supported: true, Title: "Fix the child run " + string(child),
		Detail: "A child this run waits on stopped as changed. Fix the child (open it): this run needs nothing and wakes by itself when the child is resumed, reset or cancelled."}
}
