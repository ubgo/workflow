package admin

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Advice is what an operator can do about a changed or failed run, in the
// order to try.
type Advice struct {
	Summary string `json:"summary"` // what happened to the run
	Steps   []Step `json:"steps"`   // the ways out, the first to try first
}

// Step is one way out. Op is the admin operation that does it ("" when the
// step is outside the admin: a deploy); Supported is false when this backend
// cannot do Op.
type Step struct {
	Op        Operation      `json:"op,omitempty"`  // "" when the admin has no button for it
	Run       workflow.RunID `json:"run,omitempty"` // the run the step is about, when it is another run
	Title     string         `json:"title"`         // what to do, in a few words
	Detail    string         `json:"detail"`        // how, and what follows from it
	Supported bool           `json:"supported"`     // false: this backend cannot do Op
}

// adviser is what the advice for one run is made from.
type adviser struct {
	d         RunDetail
	f         Features
	served    []string // the other versions of the flow a worker serves now, as text
	pinServed bool     // a worker serves the run's own version
}

// adviceFor is the advice for a changed or failed run.
func adviceFor(d RunDetail, vs []backend.VersionCount, f Features) *Advice {
	ad := adviser{d: d, f: f}
	for _, v := range vs {
		if v.Flow != d.Flow || !v.Served {
			continue
		}
		if v.Pin == d.Pin {
			ad.pinServed = true
			continue
		}
		ad.served = append(ad.served, strconv.Itoa(v.Pin))
	}
	slices.Sort(ad.served)
	a, again := &Advice{}, "resumed"
	switch {
	case d.undone:
		again = "reset"
		a.Summary = "An undo of this run began, and may have given back what its calls did. So it is not resumed, and a reset makes each such call anew."
		a.Steps = append(a.Steps, ad.step("", "Finish the undo", "See that undo.Run ended well, or call it again. Then start a new run in the place of this one, if the work is to be done after all."), ad.cancel())
	case d.Job:
		again = "reset"
		ad.job(a)
	case d.unsettled():
		ad.unsettled(a)
	case d.Status == workflow.StatusChanged:
		ad.changed(a)
	case d.Status == workflow.StatusFailed && d.failed != "":
		ad.failedCall(a)
	case d.Status == workflow.StatusFailed:
		a.Summary = "The run's code returned an error it did not handle. The run has not ended: it waits for an operator."
		a.Steps = append(a.Steps, ad.step(OpResume, "Fix the cause, then resume it",
			"Fix what made it fail (a service that was down, a wrong setting), then resume: the run goes on as it stands, and no finished call runs again. A call or a child that failed for good returns the same error again: to make it again, reset from its call. The form for a reset lists the failed ones, and so does workflow reset with the id of the run alone."),
			ad.reset(resetIt, orNewRun), ad.cancel())
	}
	a.Summary += ad.below()
	if !ad.pinServed {
		a.Summary += fmt.Sprintf(" No worker serves version %d of %s now, so a %s run waits until one does.", d.Pin, d.Flow, again)
	}
	return a
}

// step is a step by op, supported when the backend can do it.
func (ad adviser) step(op Operation, title, detail string) Step {
	can := op == "" || slices.ContainsFunc(ad.f.Operations, func(o OperationInfo) bool { return o.Operation == op && o.Supported })
	return Step{Op: op, Title: title, Detail: detail, Supported: can}
}

func (ad adviser) cancel() Step {
	return ad.step(OpCancel, "Cancel it", "End the run here. If the work still has to happen, start a new run. It sends again what still stands of this one: ask undo.Plan first.")
}

// The titles of the step that reset makes, when it is not the first one.
const (
	resetIt  = "Reset it from " // and then the call
	orNewRun = "Or start a new run"
)

// reset is the step that goes over a part of the run again, or what stands in
// its place once the run gave something back. from is the title of a reset, up
// to the call it starts at; fresh is the title when only a new run is left.
func (ad adviser) reset(from, fresh string) Step {
	d := ad.d
	if len(d.undos) > 0 && !d.failedLater && d.fromStart != nil {
		return ad.forward(from, fresh)
	}
	call := "the call that differs, or from the start"
	if d.Status == workflow.StatusFailed {
		call = "the call that failed"
		if d.failed != "" {
			call = d.failed + ", the call that failed"
		}
	}
	return ad.step(OpReset, from+call,
		"Preview the reset first: it lists the calls that run again and the effects that have no key. Calls before the point stay; calls at or after it run again under the code deployed now, each under the key it had. It is refused when a child it would start again gave something back: the preview lists what stands then.")
}

// unsettled is the advice for a run with a question about a child it has to
// make again.
func (ad adviser) unsettled(a *Advice) {
	a.Summary = "This run has to make a child again, and what was done before stands, may stand or was given back: going over it again could charge someone twice. The code is not at fault, and nothing was made again. An operator decides how it goes on."
	a.Steps = append(a.Steps, ad.step(OpReset, "Read the error, then go on the way it names",
		"The run's error names each effect in question and the ways on: a reset, from which call and with which calls under a new key (NextKey), or a new run. A plain resume or reset stops at the same question while nothing about it changed."), ad.cancel())
}

// changed is the advice for a run whose code no longer makes its calls.
func (ad adviser) changed(a *Advice) {
	d := ad.d
	a.Summary = fmt.Sprintf("The code deployed for flow %s version %d no longer makes the calls this run saved, so the run stopped at the first difference. Nothing after it ran, and nothing ran twice. A change to the calls a flow makes needs a new Version, with the old body kept for the runs that started on it.", d.Flow, d.Pin)
	move := "No other version of this flow is served now. Once one is, move the run to a version whose body makes the same calls as its history, then resume it."
	if len(ad.served) > 0 {
		move = fmt.Sprintf("Versions served now: %s. Move the run to one whose body makes the same calls as its history, then resume it. A move that does not fit stops it as changed again, with nothing repeated.", strings.Join(ad.served, ", "))
	}
	a.Steps = append(a.Steps,
		ad.step("", "Deploy the old body again",
			fmt.Sprintf("Put the body that started this run back as version %d of %s, beside the new code under a higher Version. Then resume this run: the old body finishes it.", d.Pin, d.Flow)),
		ad.step(OpResume, "Resume it", "After the old body is deployed again, resume the run: its next pass runs on that body."),
		ad.step(OpMove, "Move it to a version that fits", move),
		ad.reset(resetIt, orNewRun), ad.cancel())
}

// failedCall is the advice for a run that failed by the error of a call that
// failed. That call is final: a resume gives the body the same error again
// so what helps first is a reset.
func (ad adviser) failedCall(a *Advice) {
	failed, reset := ad.d.failed, ad.reset("Fix the cause, then reset it from ", "Start a new run")
	a.Summary = "The call " + failed + " failed for good and the run's code did not handle its error. The run has not ended: it waits for an operator."
	a.Steps = append(a.Steps, reset, ad.step(OpResume, "Or deploy code that handles the error, then resume it",
		"A resume makes no failed call again: "+failed+" returns the error it saved, so on the code that failed the run fails again at once. It helps only after a deploy that changes what the code does after that error."), ad.cancel())
}

// forward is the way on for a run that gave something back, or may have: after
// that it only goes forward, so it is never reset to a call before it. What
// became of it, and where a reset may begin, the library says. The titles are
// those of reset.
func (ad adviser) forward(from, fresh string) Step {
	d := ad.d
	after := "To do the work after all, cancel this run and start a new one. A new run sends again what still stands of this one: "
	var refused *journal.ForwardError
	if errors.As(d.fromStart, &refused) {
		after += "preview a reset first, its refusal lists that."
	} else {
		after += "undo.Plan lists that."
	}
	var gave, may, half []string
	var open []journal.Record // the refunds that nobody knows of, in the order they were made
	for _, r := range d.undos {
		switch {
		case r.Status != journal.StatusDone:
			open = append(open, r)
			may = append(may, r.Key+" gave back "+r.Compensates)
			if more := d.notBack[r.Compensates]; more == stillRuns || more == someStands {
				half = append(half, "Whatever came of "+r.Key+", "+strings.TrimPrefix(fmt.Sprintf(more, r.Compensates), "but ")+". ")
			}
		case d.notBack[r.Compensates] == "":
			gave = append(gave, r.Key+" gave back "+r.Compensates)
		default:
			half = append(half, r.Key+" is done, "+fmt.Sprintf(d.notBack[r.Compensates], r.Compensates)+". ")
		}
	}
	halfKnown := strings.Join(half, "")
	if len(open) == 0 && len(half) == 0 {
		return ad.step("", fresh, "This run gave something back ("+strings.Join(gave, ", ")+"), so it is not reset to a call before that. "+after)
	}
	if len(open) == 0 {
		first := "Look at the provider, and finish it by hand. "
		if slices.Contains(slices.Collect(maps.Values(d.notBack)), stillRuns) {
			first = "Let what still runs end, or cancel it, and then call undo.Run, which gives back what stands. "
		}
		return ad.step("", "Check what was given back", halfKnown+first+after)
	}
	unknown := "Nobody knows whether " + strings.Join(may, ", or whether ") + ". " + halfKnown
	if key := again(refused, open); key != "" {
		return ad.step(OpReset, from+key, unknown+"A reset from "+key+" sends it again under the same key, and nothing before it. An earlier point is refused. "+after)
	}
	u, why := open[0], "No reset that sends it again is allowed"
	switch {
	case u.Kind == journal.KindDo && !u.Keyed || u.Kind == journal.KindRun:
		why = "It sends no key, so it is not sent again by itself"
	case slices.ContainsFunc(d.undos, func(r journal.Record) bool { return r.Status == journal.StatusDone && r.Seq > u.Seq }):
		why = "What was given back after it is never given back again, so the run is not reset from it"
	}
	return ad.step("", "Check whether "+u.Key+" happened", unknown+why+": look at the provider, and finish it by hand. "+after)
}

// again is the refund among these that the refusal offers a reset from, "" when
// there is none.
func again(refused *journal.ForwardError, open []journal.Record) string {
	if refused == nil {
		return ""
	}
	for _, w := range refused.Ways {
		if w.Reset != nil && slices.ContainsFunc(open, func(r journal.Record) bool { return r.Key == w.Reset.From }) {
			return w.Reset.From
		}
	}
	return ""
}

// below says when a child is held where it is by the runs above it:
// what it would go on with may count for nothing any more. The admin does not
// read those runs for the advice, so it says when, not whether.
func (ad adviser) below() string {
	if ad.d.Parent == "" {
		return ""
	}
	return " It is a child: a resume or a reset of it is refused when a run above it gave something back since it made the call that leads here, unless this child is itself part of giving something back. The refusal lists what was given back." +
		" It is also refused once the run above took the end of this one, as it does when its call returns: reset that run instead, from that call."
}

// unsettled reports whether the run stopped with a question about a child it
// has to make again, or because a child of it did.
func (d RunDetail) unsettled() bool {
	return d.Status == workflow.StatusChanged && d.Error != nil && slices.Contains(strings.Split(d.Error.Code, "+"), journal.CodeUnsettled)
}

// job is the advice for a plain job: it saved no call to go on over, so it is
// never resumed, and a reset from its body runs it again.
func (ad adviser) job(a *Advice) {
	d := ad.d
	again := "It runs again from its beginning, under the key it had."
	if d.Status == workflow.StatusChanged {
		a.Summary = fmt.Sprintf("Version %d of flow %s, as deployed, cannot run this plain job.", d.Pin, d.Flow)
		a.Steps = append(a.Steps, ad.step("", "Deploy a body that can run it", fmt.Sprintf("Put a body that reads this job's input back as version %d of %s. Then reset the job.", d.Pin, d.Flow)))
		if len(ad.served) > 0 {
			a.Steps = append(a.Steps, ad.step(OpMove, "Or move it to a version that fits", fmt.Sprintf("Versions served now: %s. Move the job to one that reads its input, then reset it.", strings.Join(ad.served, ", "))))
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
	a.Steps = append(a.Steps, ad.step(OpReset, title, again+" A plain job saved no call to go on over, so it cannot be resumed."), ad.cancel())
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
